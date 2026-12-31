import { spawn } from "node:child_process";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  ArchiveError,
  JsonCodec,
  NativeAdapter,
  QueueClient,
  RequestTimeoutError,
  WorkflowClient,
  complete,
  type ClaimedItem,
  type FerricStoreClient,
  type FlowPushSubscription,
  type FlowRecord
} from "../../src/index.js";
import { eventually, httpIntegration, integrationClient, suffix, url } from "./live-support.js";

let client: FerricStoreClient;

async function createInStates(
  entries: readonly { readonly id: string; readonly state: string; readonly partitionKey?: string }[],
  apartMs = 100
): Promise<{ readonly ids: Record<string, string>; readonly type: string }> {
  const tag = suffix();
  const type = `ts-sdk-v0218-${tag}`;
  const now = Date.now();
  const ids: Record<string, string> = {};
  for (const [index, entry] of entries.entries()) {
    const fullId = `${entry.id}-${tag}`;
    ids[entry.id] = fullId;
    await client.create(fullId, {
      ...(entry.partitionKey == null ? {} : { partitionKey: entry.partitionKey }),
      runAtMs: now - apartMs * (entries.length - index),
      state: entry.state,
      type
    });
  }
  return { ids, type };
}

describe("ferricstore2 v0.2.18 live features (ADR-066, ADR-067, ADR-068)", () => {
  beforeAll(async () => {
    client = await integrationClient({ codec: new JsonCodec() });
  });
  afterAll(async () => {
    await client.close();
  });

  describe("ADR-066 preferred states", () => {
    it("claims preferred states first and falls back to oldest remaining", async () => {
      const { ids, type } = await createInStates([
        { id: "s-a", state: "alpha" },
        { id: "s-b", state: "beta" },
        { id: "s-c", state: "gamma" },
        { id: "s-d", state: "delta" }
      ]);

      const order: string[] = [];
      for (let i = 0; i < 4; i += 1) {
        const claimed = await client.claimJobs(type, {
          limit: 1,
          partitionKey: "ANY",
          preferStates: ["delta", "gamma"],
          worker: "w-state"
        });
        order.push(...claimed.map((j) => j.id));
      }
      expect(order).toEqual([ids["s-d"], ids["s-c"], ids["s-a"], ids["s-b"]]);
    });

    it("respects preferWindowMs and partition-before-state ordering", async () => {
      // Window boundary test on RETURN RECORDS (claimDue)
      for (const [preferWindowMs, expectedKey] of [[5_000, "old-alpha"], [5_001, "warm-beta"]] as const) {
        const { ids, type } = await createInStates([
          { id: "old-alpha", state: "alpha" },
          { id: "warm-beta", state: "beta" }
        ], 5_000);
        const records = await client.claimDue(type, {
          limit: 1,
          partitionKey: "ANY",
          preferStates: ["beta"],
          preferWindowMs,
          states: ["alpha", "beta"],
          worker: "w-win"
        });
        expect(records.map((r) => r.id)).toEqual([ids[expectedKey]]);
      }

      // Partition decides before state when both preferPartitions and preferStates are given.
      const prefix = suffix();
      const p1 = `part-${prefix}-1`;
      const p2 = `part-${prefix}-2`;
      const { ids, type } = await createInStates([
        { id: "p2-warm-state", partitionKey: p2, state: "render" },
        { id: "p1-cold-state", partitionKey: p1, state: "letter" },
        { id: "p1-warm-state", partitionKey: p1, state: "render" }
      ]);
      const order: string[] = [];
      for (let i = 0; i < 3; i += 1) {
        const claimed = await client.claimJobs(type, {
          limit: 1,
          partitionKeys: [p1, p2],
          preferPartitions: [p1],
          preferStates: ["render"],
          worker: "w-both"
        });
        order.push(...claimed.map((j) => j.id));
      }
      expect(order).toEqual([ids["p1-warm-state"], ids["p1-cold-state"], ids["p2-warm-state"]]);
    });

    it("supports preferStates on completeJobsAndClaimJobs", async () => {
      const { ids, type } = await createInStates([
        { id: "f-hold", state: "hold" },
        { id: "f-cold", state: "cold" },
        { id: "f-warm", state: "warm" }
      ]);
      const held = await client.claimJobs(type, {
        limit: 1,
        partitionKey: "ANY",
        state: "hold",
        worker: "w-cc"
      });
      const next = await client.completeJobsAndClaimJobs(held, type, {
        jobOnly: true,
        limit: 1,
        partitionKey: "ANY",
        preferStates: ["warm"],
        worker: "w-cc"
      });
      expect(next.completionError ?? next.claimError).toBeUndefined();
      expect(next.claimed.map((j) => j.id)).toEqual([ids["f-warm"]]);
    });

    it.skipIf(httpIntegration())("pushes preferred state first on openFlowPushSubscription", async () => {
      const { ids, type } = await createInStates([
        { id: "push-cold", state: "cold" },
        { id: "push-warm", state: "warm" }
      ]);
      const adapter = await NativeAdapter.fromUrl(url());
      try {
        const sub = await adapter.openFlowPushSubscription({
          claimCommand: [
            "FLOW.CLAIM_DUE", type, "WORKER", "w-push", "LEASE_MS", 30_000, "LIMIT", 1,
            "PARTITION", "ANY", "RETURN", "JOBS_COMPACT_STATE"
          ],
          initialCredits: 1,
          maxBatch: 1,
          preferStates: ["warm"]
        });
        const [pushed] = (await sub.next(5_000)) ?? [];
        expect(String((pushed as unknown[])[0])).toBe(ids["push-warm"]);
        await sub.close();
      } finally {
        await adapter.close();
      }
    });

    it("drives WorkflowWorker with dynamic preferStates", async () => {
      const { ids, type } = await createInStates([
        { id: "wf-a", state: "alpha" },
        { id: "wf-b", state: "beta" },
        { id: "wf-c", state: "gamma" }
      ]);
      const seen: string[] = [];
      let preferred = ["gamma"];
      const wf = new WorkflowClient(client)
        .workflow({ initialState: "alpha", type })
        .state("alpha", (ctx) => { seen.push(ctx.id); return complete(); })
        .state("beta", (ctx) => { seen.push(ctx.id); preferred = ["alpha"]; return complete(); })
        .state("gamma", (ctx) => { seen.push(ctx.id); preferred = ["beta"]; return complete(); });

      const worker = wf.worker({
        batchSize: 1,
        concurrency: 1,
        partitionKey: "ANY",
        preferStates: () => preferred
      });
      for (let i = 0; i < 3; i += 1) await worker.runOnce();
      expect(seen).toEqual([ids["wf-c"], ids["wf-b"], ids["wf-a"]]);
    });
  });

  describe("ADR-067 worker heartbeat and workerPool", () => {
    it("heartbeats, lists live workers, and rebalances partitions immediately on leave", async () => {
      const pool = `ts-sdk-pool-${suffix()}`;
      const partitions = Array.from({ length: 16 }, (_, i) => `${pool}-p${i}`);

      const hb1 = await client.workerHeartbeat({
        partitionKeys: partitions,
        pool,
        ttlMs: 15_000,
        worker: "worker-a"
      });
      expect(hb1.workers).toBe(1);
      expect(hb1.assignedPartitions).toEqual(partitions);

      const hb2 = await client.workerHeartbeat({
        partitionKeys: partitions,
        pool,
        ttlMs: 15_000,
        worker: "worker-b"
      });
      const hb1After = await client.workerHeartbeat({
        partitionKeys: partitions,
        pool,
        ttlMs: 15_000,
        worker: "worker-a"
      });
      expect(hb2.workers).toBe(2);
      expect(hb1After.workers).toBe(2);

      // Disjoint union equals all 16 partitions.
      const combined = [...hb1After.assignedPartitions, ...hb2.assignedPartitions];
      expect(new Set(combined).size).toBe(16);
      expect(combined.length).toBe(16);

      const listed = await client.listWorkers({ limit: 10, pool });
      expect(listed.count).toBe(2);
      expect(listed.workers.map((w) => w.worker).sort()).toEqual(["worker-a", "worker-b"]);
      expect(listed.workers.reduce((sum, w) => sum + w.assigned, 0)).toBe(16);

      await client.workerLeave({ pool, worker: "worker-b" });
      const listedAfterLeave = await client.listWorkers({ pool });
      expect(listedAfterLeave.count).toBe(1);
      expect(listedAfterLeave.workers[0]?.worker).toBe("worker-a");
      expect(listedAfterLeave.workers[0]?.assigned).toBe(16);

      await client.workerLeave({ pool, worker: "worker-a" });
    });

    it("runs QueueWorker and WorkflowWorker with opt-in workerPool and leaves cleanly on drain", async () => {
      const pool = `ts-sdk-qpool-${suffix()}`;
      const partitions = [`${pool}-p1`, `${pool}-p2`];
      const queueType = `ts-sdk-qtype-${suffix()}`;

      await client.enqueue("q-job-1", { partitionKey: partitions[0], payload: { n: 1 }, type: queueType });
      const processed: string[] = [];
      const workerName = `qw-${suffix()}`;
      const worker = new QueueClient(client).queue(queueType).worker({
        maxIdleSleepMs: 50,
        partitionKeys: partitions,
        workerPool: { partitionKeys: partitions, pool, ttlMs: 10_000, worker: workerName }
      });

      const runPromise = worker.run((job: ClaimedItem) => {
        processed.push(job.id);
      });
      await eventually(
        async () => await client.listWorkers({ pool }),
        (res) => res.workers.some((w) => w.worker === workerName) && processed.length === 1,
        "QueueWorker did not register in worker pool and process job"
      );
      await worker.drain({ timeoutMs: 5_000 });
      await runPromise;

      const afterDrain = await client.listWorkers({ pool });
      expect(afterDrain.workers.some((w) => w.worker === workerName)).toBe(false);
    });

    it.skipIf(httpIntegration())("swaps push subscription cleanly via workerPool and updatePreferences without dropping delivered Flows", async () => {
      const pool = `ts-sdk-ppool-${suffix()}`;
      const type = `ts-sdk-ptype-${suffix()}`;
      const p1 = `${pool}-p1`;
      const p2 = `${pool}-p2`;
      const workerName = `pw-${suffix()}`;

      await client.create("push-swap-1", { partitionKey: p1, state: "alpha", type });
      const adapter = await NativeAdapter.fromUrl(url());
      try {
        const sub = await adapter.openFlowPushSubscription({
          claimCommand: [
            "FLOW.CLAIM_DUE", type, "WORKER", workerName, "LEASE_MS", 30_000, "LIMIT", 2,
            "PARTITION", "ANY", "RETURN", "JOBS_COMPACT_STATE"
          ],
          initialCredits: 2,
          maxBatch: 2,
          preferStates: ["alpha"],
          workerPool: { partitionKeys: [p1, p2], pool, ttlMs: 10_000, worker: workerName }
        });

        const firstBatch = await sub.next(5_000);
        expect(firstBatch).toHaveLength(1);
        expect(String((firstBatch?.[0] as unknown[])[0])).toBe("push-swap-1");

        const prevId = sub.subscriptionId;
        await sub.updatePreferences({ preferStates: ["beta"] });
        expect(sub.subscriptionId).not.toBe(prevId);

        await client.create("push-swap-2", { partitionKey: p2, state: "beta", type });
        const secondBatch = await sub.next(5_000);
        expect(secondBatch).toHaveLength(1);
        expect(String((secondBatch?.[0] as unknown[])[0])).toBe("push-swap-2");

        await sub.close();
        const afterClose = await client.listWorkers({ pool });
        expect(afterClose.workers.some((w) => w.worker === workerName)).toBe(false);
      } finally {
        await adapter.close();
      }
    });

    it.skipIf(httpIntegration())("conserves credits and leaks zero leased Flows during rapid push updatePreferences switches", async () => {
      const type = `ts-sdk-push-switch-${suffix()}`;
      const partitions = ["p-0", "p-1", "p-2", "p-3"];
      const totalFlows = 1_500;
      const initialCredits = 1;

      for (let start = 0; start < totalFlows; start += 500) {
        const batchSize = Math.min(500, totalFlows - start);
        const args: (string | number)[] = ["FLOW.CREATE_MANY", "MIXED", "TYPE", type, "STATE", "queued", "ITEMS"];
        for (let k = start; k < start + batchSize; k += 1) {
          const partition = partitions[k % partitions.length] ?? "p-0";
          args.push(`${type}-${k}`, partition, "");
        }
        await client.commandArgs(args);
      }

      const infoRunning = async (): Promise<number> => {
        let sum = 0;
        for (const p of partitions) {
          const info = await client.command("FLOW.INFO", type, "PARTITION", p);
          const running = info instanceof Map
            ? Number(info.get("running") ?? info.get(Buffer.from("running")) ?? 0)
            : Number((info as Record<string, unknown>)?.running ?? 0);
          sum += running;
        }
        return sum;
      };

      const adapter = await NativeAdapter.fromUrl(url());
      const switchControl = new AbortController();
      const watchControl = new AbortController();
      let switches = 0;
      let switchErrors = 0;
      let maxRunning = 0;
      let completed = 0;
      let stalled = false;
      try {
        const sub = await adapter.openFlowPushSubscription({
          claimCommand: [
            "FLOW.CLAIM_DUE", type, "STATE", "queued", "WORKER", "w-push-switch",
            "LEASE_MS", 60_000, "LIMIT", 1, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
          ],
          initialCredits,
          maxBatch: 1
        });

        const switcher = (async () => {
          for (let i = 0; !switchControl.signal.aborted; i += 1) {
            const partition = partitions[i % partitions.length] ?? "p-0";
            try {
              await sub.updatePreferences({ preferPartitions: [partition] });
              switches += 1;
            } catch {
              if (!switchControl.signal.aborted) switchErrors += 1;
            }
            await new Promise((r) => setTimeout(r, 5));
          }
        })();

        const watcher = (async () => {
          while (!watchControl.signal.aborted) {
            const running = await infoRunning();
            if (running > maxRunning) maxRunning = running;
            await new Promise((r) => setTimeout(r, 20));
          }
        })();

        const deadline = Date.now() + 3_000;
        while (Date.now() < deadline && completed < totalFlows) {
          const batch = await sub.next(2_000);
          if (batch == null) {
            stalled = true;
            break;
          }
          for (const raw of batch) {
            const [id, partitionKey, leaseToken, fencingToken] = raw as [Buffer, Buffer, Buffer, number | bigint];
            await client.complete(String(id), {
              fencingToken: Number(fencingToken),
              leaseToken,
              partitionKey: String(partitionKey)
            });
            completed += 1;
          }
          await sub.grantCredits(batch.length);
        }

        switchControl.abort();
        await switcher;
        // Drain any remaining delivered batches (at most initialCredits) and complete them.
        for (;;) {
          const batch = await sub.next(300);
          if (batch == null) break;
          for (const raw of batch) {
            const [id, partitionKey, leaseToken, fencingToken] = raw as [Buffer, Buffer, Buffer, number | bigint];
            await client.complete(String(id), {
              fencingToken: Number(fencingToken),
              leaseToken,
              partitionKey: String(partitionKey)
            });
            completed += 1;
          }
        }
        await sub.close();
        watchControl.abort();
        await watcher;

        const endRunning = await infoRunning();
        expect({ completed, endRunning, maxRunning, stalled, switchErrors, switches }).toMatchObject({
          endRunning: 0,
          stalled: false,
          switchErrors: 0
        });
        expect(completed).toBeGreaterThan(10);
        expect(switches).toBeGreaterThan(10);
        expect(maxRunning).toBeLessThanOrEqual(initialCredits + 2);
      } finally {
        switchControl.abort();
        watchControl.abort();
        await adapter.close();
      }
    }, 30_000);

    it.skipIf(httpIntegration())("conserves credits and leaks zero leased Flows on a pool push worker during rebalances", async () => {
      const pool = `ts-sdk-pool-push-${suffix()}`;
      const type = `ts-sdk-pool-push-type-${suffix()}`;
      const partitions = ["p-0", "p-1", "p-2", "p-3"];
      const totalFlows = 1_500;
      const initialCredits = 2;

      for (let start = 0; start < totalFlows; start += 500) {
        const batchSize = Math.min(500, totalFlows - start);
        const args: (string | number)[] = ["FLOW.CREATE_MANY", "MIXED", "TYPE", type, "STATE", "queued", "ITEMS"];
        for (let k = start; k < start + batchSize; k += 1) {
          const partition = partitions[k % partitions.length] ?? "p-0";
          args.push(`${type}-${k}`, partition, "");
        }
        await client.commandArgs(args);
      }

      const infoRunning = async (): Promise<number> => {
        let sum = 0;
        for (const p of partitions) {
          const info = await client.command("FLOW.INFO", type, "PARTITION", p);
          const running = info instanceof Map
            ? Number(info.get("running") ?? info.get(Buffer.from("running")) ?? 0)
            : Number((info as Record<string, unknown>)?.running ?? 0);
          sum += running;
        }
        return sum;
      };

      const adapter = await NativeAdapter.fromUrl(url());
      const churnControl = new AbortController();
      const watchControl = new AbortController();
      let maxRunning = 0;
      let completed = 0;
      let stalled = false;
      try {
        const sub = await adapter.openFlowPushSubscription({
          claimCommand: [
            "FLOW.CLAIM_DUE", type, "STATE", "queued", "WORKER", "pool-push-w",
            "LEASE_MS", 60_000, "LIMIT", 2, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
          ],
          initialCredits,
          maxBatch: 2,
          workerPool: { partitionKeys: partitions, pool, ttlMs: 1_000 }
        });

        const firstSubId = sub.subscriptionId;
        const churner = (async () => {
          const activePeers: string[] = [];
          try {
            for (let round = 0; !churnControl.signal.aborted; round += 1) {
              if (round % 2 === 0) {
                for (let p = 0; p < 4 && !churnControl.signal.aborted; p += 1) {
                  const peer = `churn-peer-${round}-${p}`;
                  activePeers.push(peer);
                  await client.workerHeartbeat({ partitionKeys: partitions, pool, ttlMs: 2_000, worker: peer });
                }
              } else {
                while (activePeers.length > 0) {
                  const leaving = activePeers.shift();
                  if (leaving != null) await client.workerLeave({ pool, worker: leaving });
                }
              }
              await new Promise((r) => setTimeout(r, 400));
            }
          } finally {
            for (const peer of activePeers) {
              await client.workerLeave({ pool, worker: peer }).catch(() => undefined);
            }
          }
        })();

        const watcher = (async () => {
          while (!watchControl.signal.aborted) {
            const running = await infoRunning();
            if (running > maxRunning) maxRunning = running;
            await new Promise((r) => setTimeout(r, 20));
          }
        })();

        const deadline = Date.now() + 3_000;
        while (Date.now() < deadline && completed < totalFlows) {
          const batch = await sub.next(2_000);
          if (batch == null) {
            stalled = true;
            break;
          }
          for (const raw of batch) {
            const [id, partitionKey, leaseToken, fencingToken] = raw as [Buffer, Buffer, Buffer, number | bigint];
            await client.complete(String(id), {
              fencingToken: Number(fencingToken),
              leaseToken,
              partitionKey: String(partitionKey)
            });
            completed += 1;
          }
          await sub.grantCredits(batch.length);
        }

        churnControl.abort();
        await churner;
        for (;;) {
          const batch = await sub.next(300);
          if (batch == null) break;
          for (const raw of batch) {
            const [id, partitionKey, leaseToken, fencingToken] = raw as [Buffer, Buffer, Buffer, number | bigint];
            await client.complete(String(id), {
              fencingToken: Number(fencingToken),
              leaseToken,
              partitionKey: String(partitionKey)
            });
            completed += 1;
          }
        }
        const finalSubId = sub.subscriptionId;
        await sub.close();
        watchControl.abort();
        await watcher;

        const endRunning = await infoRunning();
        expect({ completed, endRunning, finalSubId, firstSubId, maxRunning, stalled }).toMatchObject({
          endRunning: 0,
          stalled: false
        });
        expect(completed).toBeGreaterThan(10);
        expect(finalSubId).toBeGreaterThan(firstSubId);
        expect(maxRunning).toBeLessThanOrEqual(initialCredits + 2);
      } finally {
        churnControl.abort();
        watchControl.abort();
        await adapter.close();
      }
    }, 30_000);

    it("registers 3 workers sharing worker: 'render' as 3 distinct pool members sharing partitions", async () => {
      const pool = `ts-sdk-names-${suffix()}`;
      const partitions = Array.from({ length: 48 }, (_, i) => `p-${i}`);
      const clients: FerricStoreClient[] = [];
      const workers: ReturnType<ReturnType<QueueClient["queue"]>["worker"]>[] = [];
      const runs: Promise<void>[] = [];

      try {
        for (let i = 0; i < 3; i += 1) {
          const workerClient = await integrationClient({ codec: new JsonCodec() });
          clients.push(workerClient);
          const w = new QueueClient(workerClient).queue(pool).worker({
            maxIdleSleepMs: 50,
            partitionKey: "ANY",
            worker: "render",
            workerPool: { partitionKeys: partitions, pool, ttlMs: 3_000 }
          });
          workers.push(w);
          runs.push(w.run(async () => undefined));
        }

        const listed = await eventually(
          async () => await client.listWorkers({ pool }),
          (res) => res.count === 3 && res.workers.reduce((sum, item) => sum + item.assigned, 0) === 48
            && res.workers.every((item) => item.assigned >= 1),
          "expected 3 distinct workers sharing all 48 partitions in the pool",
          { intervalMs: 100, timeoutMs: 5_000 }
        );

        expect(listed.count).toBe(3);
        expect(new Set(listed.workers.map((w) => w.worker)).size).toBe(3);
        expect(listed.workers.every((w) => w.worker.startsWith("render-"))).toBe(true);
        expect(listed.workers.reduce((sum, w) => sum + w.assigned, 0)).toBe(48);
      } finally {
        await Promise.allSettled(workers.map((w) => w.drain({ timeoutMs: 2_000 })));
        await Promise.allSettled(runs);
        await Promise.allSettled(clients.map((c) => c.close()));
      }

      // Verify the same distinct pool membership for 3 WorkflowWorkers sharing worker: "render".
      const wfPool = `ts-sdk-wf-names-${suffix()}`;
      const wfClients: FerricStoreClient[] = [];
      const wfWorkers: ReturnType<ReturnType<WorkflowClient["workflow"]>["worker"]>[] = [];
      const wfRuns: Promise<void>[] = [];
      try {
        for (let i = 0; i < 3; i += 1) {
          const workerClient = await integrationClient({ codec: new JsonCodec() });
          wfClients.push(workerClient);
          const wf = new WorkflowClient(workerClient)
            .workflow({ initialState: "queued", type: wfPool })
            .state("queued", () => complete());
          const w = wf.worker({
            maxIdleSleepMs: 50,
            partitionKey: "ANY",
            worker: "render",
            workerPool: { partitionKeys: partitions, pool: wfPool, ttlMs: 3_000 }
          });
          wfWorkers.push(w);
          wfRuns.push(w.run());
        }

        const listedWf = await eventually(
          async () => await client.listWorkers({ pool: wfPool }),
          (res) => res.count === 3 && res.workers.reduce((sum, item) => sum + item.assigned, 0) === 48
            && res.workers.every((item) => item.assigned >= 1),
          "expected 3 distinct workflow workers sharing all 48 partitions in the pool",
          { intervalMs: 100, timeoutMs: 5_000 }
        );

        expect(listedWf.count).toBe(3);
        expect(new Set(listedWf.workers.map((w) => w.worker)).size).toBe(3);
        expect(listedWf.workers.every((w) => w.worker.startsWith("render-"))).toBe(true);
      } finally {
        await Promise.allSettled(wfWorkers.map((w) => w.drain({ timeoutMs: 2_000 })));
        await Promise.allSettled(wfRuns);
        await Promise.allSettled(wfClients.map((c) => c.close()));
      }
    }, 20_000);

    it.skipIf(httpIntegration())("does not spin when a workerPool push switch is refused at the 64-subscription limit, logs once, and switches once a slot frees", async () => {
      const pool = `ts-sdk-refused-${suffix()}`;
      const type = `ts-sdk-refused-type-${suffix()}`;
      // Use 24 partitions so rendezvous hashing deterministically reassigns partitions to other-peer.
      const partitions = Array.from({ length: 24 }, (_, i) => `p-${i}`);
      const claimCommand = [
        "FLOW.CLAIM_DUE", type, "STATE", "queued", "WORKER", "w-refused",
        "LEASE_MS", 60_000, "LIMIT", 1, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
      ];
      const warnings: string[] = [];
      const adapter = await NativeAdapter.fromUrl(url());
      const fillers: FlowPushSubscription[] = [];
      let sub: FlowPushSubscription | undefined;
      try {
        sub = await adapter.openFlowPushSubscription({
          claimCommand,
          initialCredits: 1,
          maxBatch: 1,
          onWarning: (message) => { warnings.push(message); },
          workerPool: { partitionKeys: partitions, pool, ttlMs: 1_000 }
        });
        const activeSub = sub;
        const initialId = activeSub.subscriptionId;

        // Fill the remaining 63 slots so all 64 subscriptions on this connection are occupied.
        for (let i = 0; i < 63; i += 1) {
          fillers.push(await adapter.openFlowPushSubscription({
            claimCommand,
            initialCredits: 0,
            maxBatch: 1
          }));
        }
        const highestFillerId = fillers[fillers.length - 1]?.subscriptionId ?? initialId;

        // Another worker joins the pool with ttlMs=1000 (kept alive) so the pool settles in ~1s
        // and shrinks our worker's assignment while all 64 connection subscriptions are occupied.
        const peerControl = new AbortController();
        await client.workerHeartbeat({
          partitionKeys: partitions,
          pool,
          ttlMs: 1_000,
          worker: "other-peer"
        });
        const peerKeeper = (async () => {
          while (!peerControl.signal.aborted) {
            await new Promise((r) => setTimeout(r, 300));
            if (peerControl.signal.aborted) break;
            await client.workerHeartbeat({
              partitionKeys: partitions,
              pool,
              ttlMs: 1_000,
              worker: "other-peer"
            }).catch(() => undefined);
          }
        })();

        try {
          // Wait for the server's startup settling window to clear so the pool adopts the reduced
          // partition share while all 64 connection subscriptions are occupied.
          await eventually(
            async () => (await client.listWorkers({ pool })).settling,
            (settling) => !settling,
            "pool did not exit settling window",
            { intervalMs: 100, timeoutMs: 10_000 }
          );

          // Hold all 64 slots full for ~2s (~6 heartbeats at 333ms cadence). Must NOT spin and must warn only ONCE.
          await new Promise((r) => setTimeout(r, 2_000));

          expect(activeSub.subscriptionId).toBe(initialId);
          expect(warnings).toHaveLength(1);

          // Free 1 slot on the connection -> next adopted heartbeat switches cleanly within ~2s!
          const firstFiller = fillers.shift();
          if (firstFiller != null) await firstFiller.close();

          await eventually(
            async () => activeSub.subscriptionId,
            (id) => id !== initialId,
            "pool push subscription did not switch after a subscription slot freed",
            { intervalMs: 50, timeoutMs: 2_000 }
          );

          // Strictly monotonic IDs reveal the exact total switch attempts (refused + final success).
          const totalSwitchTries = Number(activeSub.subscriptionId - highestFillerId);
          expect(totalSwitchTries).toBeGreaterThanOrEqual(2);
          expect(totalSwitchTries).toBeLessThanOrEqual(16);
          expect(warnings).toHaveLength(1);
        } finally {
          peerControl.abort();
          await peerKeeper;
        }
      } finally {
        await client.workerLeave({ pool, worker: "other-peer" }).catch(() => undefined);
        await Promise.allSettled(fillers.map((item) => item.close()));
        await sub?.close().catch(() => undefined);
        await adapter.close();
      }
    }, 30_000);

    it.skipIf(
      httpIntegration() || process.platform === "win32" || process.env.FERRICSTORE_BINARY == null || process.env.FERRICSTORE_BINARY === ""
    )("cleans up ghost subscription on timed-out switch (SIGSTOP/SIGCONT), keeps connection healthy, and leaves all 63 slots usable", async () => {
      const binaryPath = process.env.FERRICSTORE_BINARY;
      if (binaryPath == null || binaryPath === "") return;

      const isolated = await startIsolatedFerricstore2(binaryPath);
      const childUrl = `ferric://127.0.0.1:${isolated.port}`;
      const type = `ts-sdk-timeout-${suffix()}`;
      const claimCommand = [
        "FLOW.CLAIM_DUE", type, "STATE", "queued", "WORKER", "w-timeout",
        "LEASE_MS", 60_000, "LIMIT", 1, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
      ];
      const adapter = await NativeAdapter.fromUrl(childUrl, { timeoutMs: 300 });
      const auxiliary: FlowPushSubscription[] = [];
      let sub: FlowPushSubscription | undefined;
      try {
        sub = await adapter.openFlowPushSubscription({
          claimCommand,
          initialCredits: 0,
          maxBatch: 1,
          preferPartitions: ["p-0"]
        });
        await sub.updatePreferences({ preferPartitions: ["p-1"] });
        const idBeforeStop = sub.subscriptionId;

        // Pause only our isolated child ferricstore2 process for ~400ms (SIGCONT guaranteed in finally).
        const stopStartedAt = Date.now();
        process.kill(isolated.pid, "SIGSTOP");
        try {
          await waitForProcessStopped(isolated.pid);
          await expect(
            sub.updatePreferences({ preferPartitions: ["p-2"] })
          ).rejects.toBeInstanceOf(RequestTimeoutError);
          const remainingStopMs = Math.max(0, 400 - (Date.now() - stopStartedAt));
          if (remainingStopMs > 0) {
            await new Promise((r) => setTimeout(r, remainingStopMs));
          }
        } finally {
          try {
            process.kill(isolated.pid, "SIGCONT");
          } catch {
            // Child already exited.
          }
        }

        // Wait briefly for server to process the late SUBSCRIBE and best-effort UNSUBSCRIBE.
        await new Promise((r) => setTimeout(r, 300));
        expect(sub.closed).toBe(false);
        expect(sub.subscriptionId).toBe(idBeforeStop);

        // Next 3 switches succeed and NEVER reuse the timed-out subscription ID!
        const timedOutId = idBeforeStop + 1n;
        for (const partition of ["p-2", "p-3", "p-0"]) {
          await sub.updatePreferences({ preferPartitions: [partition] });
          expect(sub.subscriptionId).toBeGreaterThan(timedOutId);
        }

        // All 63 remaining slots of the 64-subscription connection limit MUST be usable (0 leaked slots!).
        for (let i = 0; i < 63; i += 1) {
          auxiliary.push(await adapter.openFlowPushSubscription({
            claimCommand,
            initialCredits: 0,
            maxBatch: 1
          }));
        }
        expect(auxiliary).toHaveLength(63);

        // And the 64th auxiliary subscription (65th total) is refused, proving the limit is 64 and 0 slots leaked.
        await expect(
          adapter.openFlowPushSubscription({ claimCommand, initialCredits: 0, maxBatch: 1 })
        ).rejects.toThrow(/subscription|limit|max/iu);
      } finally {
        await Promise.allSettled(auxiliary.map((item) => item.close()));
        await sub?.close().catch(() => undefined);
        await adapter.close();
        await isolated.stop();
      }
    }, 30_000);
  });

  describe("ADR-068 archive status on unconfigured node", () => {
    it("reports configured: false and refuses policy archive with ArchiveError(not_configured)", async () => {
      const status = await client.archiveStatus();
      if (status.configured) return;
      expect(status.classes).toEqual([]);
      expect(status.lastError).toBeNull();
      expect(status.lastErrorAtMs).toBeNull();

      await expect(
        client.installPolicy(`ts-sdk-no-archive-${suffix()}`, { archive: "audit" })
      ).rejects.toSatisfy((error: unknown) =>
        error instanceof ArchiveError && error.reason === "not_configured"
      );
    });
  });
});

export type { FlowRecord };

const READY_PORT_PATTERN = /^READY port=(\d+)/mu;

async function waitForProcessStopped(pid: number): Promise<void> {
  if (process.platform === "linux") {
    const deadline = Date.now() + 1_000;
    while (Date.now() < deadline) {
      try {
        const stat = await readFile(`/proc/${pid}/stat`, "utf8");
        const closeParen = stat.lastIndexOf(")");
        if (closeParen >= 0 && stat.slice(closeParen + 2).startsWith("T")) {
          return;
        }
      } catch {
        break;
      }
      await new Promise((r) => setTimeout(r, 5));
    }
  }
  await new Promise((r) => setTimeout(r, 50));
}

async function startIsolatedFerricstore2(
  binaryPath: string
): Promise<{ readonly pid: number; readonly port: number; readonly stop: () => Promise<void> }> {
  const workDir = await mkdtemp(join(tmpdir(), "ferricstore-ts-v0218-timeout-"));
  const dataDir = join(workDir, "data");
  const child = spawn(
    binaryPath,
    ["--data-dir", dataDir, "--host", "127.0.0.1", "--port", "0", "--client-clock", "true"],
    {
      env: { ...process.env, FERRICSTORE_STOP_WITH_STDIN: "true" },
      stdio: ["pipe", "pipe", "pipe"]
    }
  );
  child.stdin?.on("error", () => undefined);
  let output = "";
  const remember = (chunk: Buffer): void => {
    output = (output + chunk.toString("utf8")).slice(-16_384);
  };
  child.stdout?.on("data", remember);
  child.stderr?.on("data", remember);

  const exited = new Promise<number | null>((resolve) => {
    child.once("close", (code) => resolve(code));
    child.once("error", () => resolve(null));
  });

  const stop = async (): Promise<void> => {
    try {
      if (child.pid != null) {
        try {
          process.kill(child.pid, "SIGCONT");
        } catch {
          // Process already exited.
        }
      }
      if (child.exitCode == null && child.signalCode == null) {
        child.stdin?.end();
        const stopped = await Promise.race([
          exited.then(() => true),
          new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 2_000))
        ]);
        if (!stopped) {
          child.kill("SIGTERM");
          const terminated = await Promise.race([
            exited.then(() => true),
            new Promise<boolean>((resolve) => setTimeout(() => resolve(false), 3_000))
          ]);
          if (!terminated) {
            child.kill("SIGKILL");
            await exited;
          }
        }
      } else {
        await exited;
      }
    } finally {
      await rm(workDir, { force: true, recursive: true });
    }
  };

  try {
    const port = await new Promise<number>((resolve, reject) => {
      const cleanup = (): void => {
        clearTimeout(timer);
        child.stdout?.off("data", onData);
      };
      const resolveReady = (value: number): void => {
        cleanup();
        resolve(value);
      };
      const rejectReady = (error: Error): void => {
        cleanup();
        reject(error);
      };
      const onData = (): void => {
        const match = READY_PORT_PATTERN.exec(output);
        if (match?.[1] != null) resolveReady(Number(match[1]));
      };
      const timer = setTimeout(() => {
        rejectReady(new Error(`isolated ferricstore2 did not print READY within 20s\n${output}`));
      }, 20_000);
      child.stdout?.on("data", onData);
      onData();
      child.once("error", (error) => rejectReady(error));
      void exited.then((code) => rejectReady(new Error(`isolated ferricstore2 exited early (${String(code)})\n${output}`)));
    });
    if (child.pid == null) throw new Error("isolated ferricstore2 spawned without a PID");
    return { pid: child.pid, port, stop };
  } catch (error) {
    await stop();
    throw error;
  }
}
