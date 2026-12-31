import type { AddressInfo } from "node:net";
import { Buffer } from "node:buffer";
import { describe, expect, it } from "vitest";
import {
  ConnectionClosedError,
  FerricStoreClient,
  FerricStoreError,
  NativeAdapter,
  QueueClient,
  TopologyNativeAdapterPool,
  WorkflowClient,
  complete,
  type ClaimedItem
} from "../src/index.js";
import type { CommandArgument } from "../src/internal.js";
import {
  COMPACT_FLOW_PUSH_BATCH,
  FLAG_CUSTOM_PAYLOAD,
  OPCODES,
  buildProtocolCommand,
  type ProtocolCommand
} from "../src/protocol.js";
import type { CommandExecutor } from "../src/adapters.js";
import { FlowPushRegistry } from "../src/native-push-registry.js";
import { NativeRequestScheduler } from "../src/native-request-scheduler.js";
import type { NativeWriteQueue } from "../src/native-write-queue.js";
import { WorkerPoolCoordinator, uniqueWorkerInstanceName } from "../src/worker-pool-coordinator.js";
import {
  NO_RESPONSE,
  responseFrame,
  responseFrameFromBody,
  startCountingServer,
  type TestRequest
} from "./adapter-test-support.js";
import { FakeExecutor } from "./fake-executor.js";

function bin(text: string): Buffer {
  const bytes = Buffer.from(text, "utf8");
  const out = Buffer.allocUnsafe(4 + bytes.byteLength);
  out.writeUInt32BE(bytes.byteLength, 0);
  bytes.copy(out, 4);
  return out;
}

function pushJobsFrame(subscriptionId: bigint, jobs: [string, string, string, bigint][]): Buffer {
  const header = Buffer.allocUnsafe(16);
  header.writeUInt16BE(0, 0);
  header.writeUInt8(COMPACT_FLOW_PUSH_BATCH, 2);
  header.writeBigUInt64BE(subscriptionId, 3);
  header.writeUInt8(0, 11);
  header.writeUInt32BE(jobs.length, 12);
  const parts: Buffer[] = [header];
  for (const [id, part, lease, fence] of jobs) {
    const f = Buffer.allocUnsafe(8);
    f.writeBigInt64BE(fence, 0);
    parts.push(bin(id), bin(part), bin(lease), f);
  }
  return Buffer.concat(parts);
}

describe("ADR-067 client methods, validation, wire opcodes, and leader routing", () => {
  it("builds typed opcodes 0x0263, 0x0264, 0x0265 and decodes responses", async () => {
    const executor = new FakeExecutor([
      {
        assigned_partitions: [Buffer.from("p1"), Buffer.from("p3")],
        epoch: 42,
        settling: false,
        workers: 2
      },
      Buffer.from("OK"),
      {
        count: 2,
        epoch: 42,
        settling: true,
        workers: [
          { assigned: 2, expires_in_ms: 28_000, worker: Buffer.from("w1") },
          { assigned: 1, expires_in_ms: 25_000, worker: Buffer.from("w2") }
        ]
      }
    ]);
    const client = new FerricStoreClient(executor);

    const hb = await client.workerHeartbeat({
      partitionKeys: ["p1", "p2", "p3"],
      pool: "gpu-pool",
      ttlMs: 15_000,
      worker: "w1"
    });
    expect(hb).toEqual({
      assignedPartitions: ["p1", "p3"],
      epoch: 42,
      settling: false,
      workers: 2
    });
    expect(executor.calls[0]).toEqual([
      "FLOW.WORKER_HEARTBEAT", "gpu-pool", "w1", "TTL", 15_000, "PARTITIONS", 3, "p1", "p2", "p3"
    ]);

    await client.workerLeave({ pool: "gpu-pool", worker: "w1" });
    expect(executor.calls[1]).toEqual(["FLOW.WORKER_LEAVE", "gpu-pool", "w1"]);

    const list = await client.listWorkers({ limit: 50, pool: "gpu-pool" });
    expect(list).toEqual({
      count: 2,
      epoch: 42,
      settling: true,
      workers: [
        { assigned: 2, expiresInMs: 28_000, worker: "w1" },
        { assigned: 1, expiresInMs: 25_000, worker: "w2" }
      ]
    });
    expect(executor.calls[2]).toEqual(["FLOW.WORKERS", "gpu-pool", "LIMIT", 50]);

    const hbProto = buildProtocolCommand(executor.calls[0] ?? []);
    expect(hbProto).toMatchObject({
      opcode: OPCODES.flowWorkerHeartbeat,
      payload: { partition_keys: ["p1", "p2", "p3"], pool: "gpu-pool", ttl_ms: 15_000, worker: "w1" }
    });
    const leaveProto = buildProtocolCommand(executor.calls[1] ?? []);
    expect(leaveProto).toMatchObject({
      opcode: OPCODES.flowWorkerLeave,
      payload: { pool: "gpu-pool", worker: "w1" }
    });
    const listProto = buildProtocolCommand(executor.calls[2] ?? []);
    expect(listProto).toMatchObject({
      opcode: OPCODES.flowWorkers,
      payload: { limit: 50, pool: "gpu-pool" }
    });
  });

  it("validates pool, worker, partitionKeys, ttlMs, and limit bounds (including UTF-8 byte lengths)", async () => {
    const executor = new FakeExecutor();
    const client = new FerricStoreClient(executor);
    const over256Utf8 = "é".repeat(129); // 258 UTF-8 bytes
    const tooManyPartitions = Array.from({ length: 1_025 }, (_, i) => `p${i}`);

    await expect(client.workerHeartbeat({ partitionKeys: ["p1"], pool: "", worker: "w" })).rejects.toThrow(/pool/u);
    await expect(client.workerHeartbeat({ partitionKeys: ["p1"], pool: over256Utf8, worker: "w" })).rejects.toThrow(/256/u);
    await expect(client.workerHeartbeat({ partitionKeys: ["p1"], pool: "p", worker: over256Utf8 })).rejects.toThrow(/256/u);
    await expect(client.workerHeartbeat({ partitionKeys: [], pool: "p", worker: "w" })).rejects.toThrow(/partitionKeys/u);
    await expect(client.workerHeartbeat({ partitionKeys: tooManyPartitions, pool: "p", worker: "w" })).rejects.toThrow(/1024/u);
    await expect(client.workerHeartbeat({ partitionKeys: [over256Utf8], pool: "p", worker: "w" })).rejects.toThrow(/256/u);
    await expect(client.workerHeartbeat({ partitionKeys: ["p1"], pool: "p", ttlMs: 999, worker: "w" })).rejects.toThrow(/1000/u);
    await expect(client.workerHeartbeat({ partitionKeys: ["p1"], pool: "p", ttlMs: 600_001, worker: "w" })).rejects.toThrow(/600000/u);
    await expect(client.listWorkers({ limit: 0, pool: "p" })).rejects.toThrow(/limit/u);
    await expect(client.listWorkers({ limit: 1_001, pool: "p" })).rejects.toThrow(/1000/u);
    expect(executor.calls).toHaveLength(0);
  });

  it("refuses worker heartbeat commands locally on servers without worker_heartbeat capability", async () => {
    const received: TestRequest[] = [];
    const server = await startCountingServer((request) => {
      received.push(request);
      if (request.opcode === OPCODES.startup) return { capabilities: {} };
      return "OK";
    }, { fragmentResponses: false });
    const { port } = server.address() as AddressInfo;
    const client = await FerricStoreClient.fromUrl(`ferric://127.0.0.1:${port}`, { reconnect: false });

    try {
      await expect(
        client.workerHeartbeat({ partitionKeys: ["p1"], pool: "pool", worker: "w1" })
      ).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);
      await expect(
        client.workerLeave({ pool: "pool", worker: "w1" })
      ).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);
      await expect(
        client.listWorkers({ pool: "pool" })
      ).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);
      expect(received.filter((r) => r.opcode !== OPCODES.startup)).toHaveLength(0);
    } finally {
      await client.close();
    }
  });

  it("routes all three worker heartbeat commands to the shard 0 leader in TopologyNativeAdapterPool", async () => {
    const leaderOps: number[] = [];
    const seedOps: number[] = [];
    const leader = await startCountingServer((request) => {
      if (request.opcode === OPCODES.startup) return { capabilities: { worker_heartbeat: true } };
      leaderOps.push(request.opcode);
      if (request.opcode === OPCODES.flowWorkerHeartbeat) {
        return { assigned_partitions: ["p1"], epoch: 1, settling: false, workers: 1 };
      }
      if (request.opcode === OPCODES.flowWorkers) {
        return { count: 1, epoch: 1, settling: false, workers: [] };
      }
      return "OK";
    }, { fragmentResponses: false });
    const leaderPort = (leader.address() as AddressInfo).port;
    const seed = await startCountingServer((request) => {
      if (request.opcode === OPCODES.startup) return { capabilities: { worker_heartbeat: true } };
      if (request.opcode === OPCODES.shards) {
        return {
          ranges: [
            {
              endpoint: { host: "127.0.0.1", native_port: leaderPort, node: "leader@local" },
              first_slot: 0,
              lane_id: 2,
              last_slot: 1023,
              shard: 0
            }
          ],
          route_epoch: 1,
          shard_count: 1
        };
      }
      seedOps.push(request.opcode);
      return "OK";
    }, { fragmentResponses: false });
    const seedPort = (seed.address() as AddressInfo).port;
    const pool = await TopologyNativeAdapterPool.fromUrls([`ferric://127.0.0.1:${seedPort}`], {
      trustedHosts: ["127.0.0.1"]
    });
    const client = new FerricStoreClient(pool);

    try {
      await client.workerHeartbeat({ partitionKeys: ["p1"], pool: "gpu", worker: "w1" });
      await client.listWorkers({ pool: "gpu" });
      await client.workerLeave({ pool: "gpu", worker: "w1" });

      expect(leaderOps).toEqual([
        OPCODES.flowWorkerHeartbeat,
        OPCODES.flowWorkers,
        OPCODES.flowWorkerLeave
      ]);
      expect(seedOps).toEqual([]);
    } finally {
      await client.close();
    }
  });
});

describe("ADR-067 opt-in workerPool on QueueWorker and WorkflowWorker", () => {
  it("sends zero heartbeat or leave commands when workerPool is omitted (OFF by default)", async () => {
    const executor = new FakeExecutor([[]]);
    const client = new FerricStoreClient(executor);
    const worker = new QueueClient(client).queue("jobs").worker({ partitionKey: "ANY" });
    await worker.runOnce(() => undefined);
    expect(executor.calls.some((c) => typeof c[0] === "string" && c[0].startsWith("FLOW.WORKER_"))).toBe(false);
  });

  it("refuses combining workerPool with explicit preferPartitions", () => {
    const client = new FerricStoreClient(new FakeExecutor());
    expect(() =>
      new QueueClient(client).queue("jobs").worker({
        partitionKey: "ANY",
        preferPartitions: ["p1"],
        workerPool: { partitionKeys: ["p1", "p2"], pool: "gpu" }
      })
    ).toThrow(/mutually exclusive/u);

    const wf = new WorkflowClient(client).workflow({ type: "wf" }).state("a", () => complete());
    expect(() =>
      wf.worker({
        partitionKey: "ANY",
        preferPartitions: ["p1"],
        workerPool: { partitionKeys: ["p1", "p2"], pool: "gpu" }
      })
    ).toThrow(/mutually exclusive/u);
  });

  it("assigns unique pool names even when workers share worker: 'render', preserves explicit workerPool.worker, and truncates UTF-8 safely to <= 256 bytes", async () => {
    const calls: CommandArgument[][] = [];
    const runArgs = async (args: readonly CommandArgument[]): Promise<unknown> => {
      calls.push([...args]);
      if (args[0] === "FLOW.WORKER_HEARTBEAT") {
        return { assigned_partitions: ["p1"], epoch: 1, settling: false, workers: 3 };
      }
      return [];
    };
    const executor: CommandExecutor = {
      close: async () => undefined,
      executeCommand: async (...args) => await runArgs(args),
      executeCommandArgs: runArgs
    };
    const client = new FerricStoreClient(executor);
    const queue = new QueueClient(client).queue("jobs");
    const q1 = queue.worker({ partitionKey: "ANY", worker: "render", workerPool: { partitionKeys: ["p1", "p2"], pool: "gpu" } });
    const q2 = queue.worker({ partitionKey: "ANY", worker: "render", workerPool: { partitionKeys: ["p1", "p2"], pool: "gpu" } });
    const q3 = queue.worker({ partitionKey: "ANY", worker: "render", workerPool: { partitionKeys: ["p1", "p2"], pool: "gpu" } });
    const qExplicit = queue.worker({
      partitionKey: "ANY",
      worker: "render",
      workerPool: { partitionKeys: ["p1", "p2"], pool: "gpu", worker: "gpu-slot-0" }
    });

    const wf = new WorkflowClient(client).workflow({ initialState: "s1", type: "wf" }).state("s1", () => complete());
    const wf1 = wf.worker({ partitionKey: "ANY", worker: "render", workerPool: { partitionKeys: ["p1", "p2"], pool: "gpu" } });
    const wf2 = wf.worker({ partitionKey: "ANY", worker: "render", workerPool: { partitionKeys: ["p1", "p2"], pool: "gpu" } });

    await q1.runOnce(() => undefined);
    await q2.runOnce(() => undefined);
    await q3.runOnce(() => undefined);
    await qExplicit.runOnce(() => undefined);
    await wf1.runOnce();
    await wf2.runOnce();

    const hbWorkers = calls
      .filter((c) => c[0] === "FLOW.WORKER_HEARTBEAT")
      .map((c) => (typeof c[2] === "string" ? c[2] : ""));
    expect(hbWorkers).toHaveLength(6);
    expect(new Set(hbWorkers.slice(0, 3)).size).toBe(3);
    for (const name of hbWorkers.slice(0, 3)) {
      expect(name).toMatch(/^render-[0-9a-f]{16}$/u);
    }
    expect(hbWorkers[3]).toBe("gpu-slot-0");
    expect(new Set(hbWorkers.slice(4, 6)).size).toBe(2);
    for (const name of hbWorkers.slice(4, 6)) {
      expect(name).toMatch(/^render-[0-9a-f]{16}$/u);
    }

    // UTF-8-safe byte truncation for uniqueWorkerInstanceName across ASCII, 2-byte, 4-byte, and empty prefixes.
    for (const prefix of ["", "a".repeat(300), "é".repeat(200), "🚀".repeat(100)]) {
      const generated = uniqueWorkerInstanceName(prefix);
      const byteLen = Buffer.byteLength(generated, "utf8");
      expect(byteLen).toBeGreaterThanOrEqual(1);
      expect(byteLen).toBeLessThanOrEqual(256);
      // Round-tripping through UTF-8 Buffer must match exactly (no split surrogate pairs).
      expect(Buffer.from(generated, "utf8").toString("utf8")).toBe(generated);
    }
  });

  it("adopts settling: true after a prior empty [] assignment and keeps rescheduling ticks after arbitrary errors", async () => {
    const responses: (Record<string, unknown> | { readonly throwValue: unknown })[] = [
      { assigned_partitions: [], epoch: 1, settling: false, workers: 1 },
      { assigned_partitions: ["p1", "p2"], epoch: 2, settling: true, workers: 1 },
      { assigned_partitions: ["ignored-while-settling"], epoch: 3, settling: true, workers: 1 },
      { throwValue: Object.create(null) as unknown },
      { assigned_partitions: [], epoch: 4, settling: false, workers: 2 },
      { assigned_partitions: ["p3"], epoch: 5, settling: true, workers: 2 }
    ];
    let callIndex = 0;
    const observedAssignments: (readonly string[])[] = [];
    const warnings: string[] = [];

    const coordinator = new WorkerPoolCoordinator(
      {
        commandArgs: async (args) => {
          if (args[0] === "FLOW.WORKER_LEAVE") return Buffer.from("OK");
          const item = responses[Math.min(callIndex, responses.length - 1)];
          callIndex += 1;
          if (item != null && "throwValue" in item) throw item.throwValue as Error;
          return item;
        }
      },
      {
        onAssignedChanged: (assigned) => observedAssignments.push(assigned),
        onWarning: (msg) => warnings.push(msg),
        poolOptions: { partitionKeys: ["p1", "p2", "p3"], pool: "settle-pool", ttlMs: 1_000, worker: "w-settle" },
        workerName: "w-settle"
      }
    );

    // Override tick cadence indirectly by using ttlMs=1000 (333ms interval) and verify every transition.
    await coordinator.start();
    expect(coordinator.assignedPartitions).toEqual([]);
    await new Promise((resolve) => setTimeout(resolve, 2_000));
    await coordinator.stopAndLeave();

    expect(callIndex).toBeGreaterThanOrEqual(6);
    expect(warnings.some((w) => w.includes("heartbeat failed"))).toBe(true);
    expect(observedAssignments).toEqual([
      ["p1", "p2"],
      [],
      ["p3"]
    ]);
    expect(coordinator.assignedPartitions).toEqual(["p3"]);
  });

  it("fails fast on start when server lacks worker_heartbeat", async () => {
    const server = await startCountingServer((request) => {
      if (request.opcode === OPCODES.startup) return { capabilities: {} };
      return [];
    }, { fragmentResponses: false });
    const { port } = server.address() as AddressInfo;
    const client = await FerricStoreClient.fromUrl(`ferric://127.0.0.1:${port}`, { reconnect: false });

    try {
      const worker = new QueueClient(client).queue("jobs").worker({
        partitionKey: "ANY",
        workerPool: { partitionKeys: ["p1"], pool: "gpu" }
      });
      await expect(worker.run(() => undefined)).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);
    } finally {
      await client.close();
    }
  });

  it("respects settling rules, unchanged epoch adoption, periodic failure tolerance, partition slicing, and drain-before-leave", async () => {
    const twentyPartitions = Array.from({ length: 20 }, (_, i) => `p${i}`);
    const hbResponses: (Record<string, unknown> | Error)[] = [
      // 1. settling: true with no prior assignment -> adopts answer (20 assigned, sliced to 12 with 5 preferStates)
      { assigned_partitions: twentyPartitions, epoch: 10, settling: true, workers: 1 },
      // 2. settling: true with prior assignment -> keeps prior assignment!
      { assigned_partitions: ["only-settling"], epoch: 11, settling: true, workers: 1 },
      // 3. settling: false with UNCHANGED epoch -> adopts new answer!
      { assigned_partitions: ["p19", "p18"], epoch: 11, settling: false, workers: 2 },
      // 4. periodic heartbeat fails -> warns, keeps ["p19", "p18"], never stops claiming!
      new Error("temporary leader outage")
    ];
    let hbIndex = 0;
    const events: string[] = [];
    const warnings: string[] = [];
    const claimCalls: CommandArgument[][] = [];

    const runWorkflowArgs = async (args: readonly CommandArgument[]): Promise<unknown> => {
      const cmd = typeof args[0] === "string" ? args[0] : "";
      if (cmd === "FLOW.WORKER_HEARTBEAT") {
        events.push("heartbeat");
        const next = hbResponses[Math.min(hbIndex, hbResponses.length - 1)];
        hbIndex += 1;
        if (next instanceof Error) throw next;
        return next;
      }
      if (cmd === "FLOW.WORKER_LEAVE") {
        events.push("leave");
        throw new Error("leave failed transiently"); // must be swallowed!
      }
      if (cmd === "FLOW.CLAIM_DUE") {
        claimCalls.push([...args]);
        events.push("claim");
        if (claimCalls.length === 1) {
          return [{
            fencing_token: 1,
            id: Buffer.from("job-1"),
            lease_token: Buffer.from("lease-1"),
            partition_key: Buffer.from("p0"),
            run_state: Buffer.from("s1"),
            state: Buffer.from("running"),
            type: Buffer.from("wf")
          }];
        }
        return [];
      }
      if (cmd === "FLOW.COMPLETE" || cmd === "FLOW.COMPLETE_MANY") {
        events.push("complete");
        return Buffer.from("OK");
      }
      return Buffer.from("OK");
    };
    const executor: CommandExecutor = {
      close: async () => undefined,
      executeCommand: async (...args) => await runWorkflowArgs(args),
      executeCommandArgs: runWorkflowArgs
    };

    const client = new FerricStoreClient(executor);
    const wf = new WorkflowClient(client)
      .workflow({ initialState: "s1", type: "wf" })
      .state("s1", () => complete())
      .state("s2", () => complete())
      .state("s3", () => complete())
      .state("s4", () => complete())
      .state("s5", () => complete());

    const worker = wf.worker({
      claimPayload: false,
      maxIdleSleepMs: 50,
      onWarning: (msg) => warnings.push(msg),
      partitionKey: "ANY",
      preferStates: ["s1", "s2", "s3", "s4", "s5"], // floor(64 / 5) = 12 max partitions!
      workerPool: { partitionKeys: twentyPartitions, pool: "gpu", ttlMs: 1_000, worker: "w-slice" }
    });

    const running = worker.run();
    // Wait long enough for initial + 3 periodic heartbeats (every 333ms) -> ~1.25s.
    await new Promise((resolve) => setTimeout(resolve, 1_300));
    const drained = await worker.drain({ timeoutMs: 2_000 });
    await running;

    expect(drained.timedOut).toBe(false);
    expect(warnings.some((w) => w.includes("heartbeat failed"))).toBe(true);

    // Check first claim sliced 20 assigned partitions to floor(64 / 5) = 12!
    const firstClaim = claimCalls[0] ?? [];
    const prefIdx = firstClaim.indexOf("PREFER_PARTITIONS");
    expect(prefIdx).toBeGreaterThan(-1);
    expect(firstClaim[prefIdx + 1]).toBe(12);

    // Check settling: true did NOT replace with ["only-settling"].
    expect(claimCalls.some((c) => c.includes("only-settling"))).toBe(false);

    // Check settling: false (even with unchanged epoch 11) adopted ["p19", "p18"] and kept it after failure.
    const adoptedIdx = claimCalls.findIndex((c) => c.includes("p19") && c.includes("p18") && c[c.indexOf("PREFER_PARTITIONS") + 1] === 2);
    expect(adoptedIdx).toBeGreaterThan(0);

    // Check held Flow completed BEFORE FLOW.WORKER_LEAVE was sent, and leave error was swallowed.
    const completePos = events.indexOf("complete");
    const leavePos = events.indexOf("leave");
    expect(completePos).toBeGreaterThan(-1);
    expect(leavePos).toBeGreaterThan(completePos);
  });
});

describe("ADR-067 push subscription preference swap & workerPool", () => {
  const pushCapabilities = {
    claimPreference: true,
    claimStatePreference: true,
    enforceCapabilities: true,
    workerHeartbeat: true
  };

  function mockWriteQueue(writes: Buffer[]): NativeWriteQueue {
    return {
      admitted: () => undefined,
      has: () => false,
      room: () => undefined,
      write: (_id: bigint, frame: Buffer) => {
        writes.push(frame);
        return true;
      }
    } as unknown as NativeWriteQueue;
  }

  async function flushMicrotasks(rounds = 8): Promise<void> {
    for (let i = 0; i < rounds; i += 1) {
      await Promise.resolve();
    }
  }

  it("opens replacement with 0 credits, keeps draining old sub until credits reach 0, and unsubscribes immediately when old already has 0 credits", async () => {
    const registry = new FlowPushRegistry();
    const sentOps: { op: number; subId: bigint; credits?: number }[] = [];

    const execute = async (cmd: ProtocolCommand): Promise<unknown> => {
      const buf = cmd.payload as Buffer;
      const subId = buf.readBigUInt64BE(1);
      if (cmd.opcode === OPCODES.flowPushSubscribe || cmd.opcode === OPCODES.flowPushCredit) {
        sentOps.push({ op: cmd.opcode, subId, credits: buf.readUInt32BE(9) });
        return Buffer.from("OK");
      }
      sentOps.push({ op: cmd.opcode, subId });
      return Buffer.from("OK");
    };

    const writes: Buffer[] = [];
    const subRef = await registry.open(
      execute,
      {
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 4, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 3,
        maxBatch: 4,
        preferPartitions: ["p1"],
        preferStates: ["render"]
      },
      mockWriteQueue(writes),
      new NativeRequestScheduler(),
      5_000,
      1024 * 1024,
      pushCapabilities,
      () => false
    );

    expect(subRef.subscriptionId).toBe(1n);
    // Deliver 1 job on sub 1 (3 -> 2 credits remaining) BEFORE swap.
    registry.handleBatch({
      jobs: [[Buffer.from("job-1"), Buffer.from("p1"), Buffer.from("lease-1"), 1n]],
      kind: "jobs",
      subscriptionId: 1n
    });

    // Switch 1: sub 2 opens with 0 credits; sub 1 still has 2 credits so it MUST NOT unsubscribe yet!
    await subRef.updatePreferences({ preferPartitions: ["p2"], preferStates: ["letter"] });
    expect(subRef.subscriptionId).toBe(2n);
    expect(sentOps).toEqual([
      { credits: 3, op: OPCODES.flowPushSubscribe, subId: 1n },
      { credits: 0, op: OPCODES.flowPushSubscribe, subId: 2n }
    ]);
    expect(writes).toHaveLength(0);

    // Switch 2 while sub 2 has 0 credits and 0 inFlightGrants: sub 2 MUST unsubscribe immediately!
    await subRef.updatePreferences({ preferPartitions: ["p3"], preferStates: ["letter"] });
    expect(subRef.subscriptionId).toBe(3n);
    expect(sentOps).toEqual([
      { credits: 3, op: OPCODES.flowPushSubscribe, subId: 1n },
      { credits: 0, op: OPCODES.flowPushSubscribe, subId: 2n },
      { credits: 0, op: OPCODES.flowPushSubscribe, subId: 3n },
      { op: OPCODES.flowPushUnsubscribe, subId: 2n }
    ]);

    // Grant 1 credit -> MUST target current active sub 3 (not draining sub 1!).
    await subRef.grantCredits(1, false);
    expect(sentOps[sentOps.length - 1]).toEqual({ credits: 1, op: OPCODES.flowPushCredit, subId: 3n });

    // Deliver 1 more job on draining sub 1 (2 -> 1 credit remaining): still MUST NOT unsubscribe sub 1.
    registry.handleBatch({
      jobs: [[Buffer.from("job-2"), Buffer.from("p1"), Buffer.from("lease-2"), 2n]],
      kind: "jobs",
      subscriptionId: 1n
    });
    await flushMicrotasks();
    expect(sentOps.some((op) => op.op === OPCODES.flowPushUnsubscribe && op.subId === 1n)).toBe(false);

    // Deliver final job on draining sub 1 (1 -> 0 credits): now sub 1 unsubscribes asynchronously!
    registry.handleBatch({
      jobs: [[Buffer.from("job-3"), Buffer.from("p1"), Buffer.from("lease-3"), 3n]],
      kind: "jobs",
      subscriptionId: 1n
    });
    await flushMicrotasks();
    expect(sentOps.some((op) => op.op === OPCODES.flowPushUnsubscribe && op.subId === 1n)).toBe(true);

    // All 3 delivered jobs are yielded in order without loss.
    expect(String(((await subRef.next(100))?.[0] as Buffer[])[0])).toBe("job-1");
    expect(String(((await subRef.next(100))?.[0] as Buffer[])[0])).toBe("job-2");
    expect(String(((await subRef.next(100))?.[0] as Buffer[])[0])).toBe("job-3");

    await subRef.close();
    // Active sub 3 was unsubscribed on close.
    expect(sentOps.some((op) => op.op === OPCODES.flowPushUnsubscribe && op.subId === 3n)).toBe(true);
  });

  it("handles early server CLOSED on a draining sub without closing outer sub and transfers remaining credits to active", async () => {
    const registry = new FlowPushRegistry();
    const sentOps: { op: number; subId: bigint; credits?: number }[] = [];

    const execute = async (cmd: ProtocolCommand): Promise<unknown> => {
      const buf = cmd.payload as Buffer;
      const subId = buf.readBigUInt64BE(1);
      if (cmd.opcode === OPCODES.flowPushSubscribe || cmd.opcode === OPCODES.flowPushCredit) {
        sentOps.push({ op: cmd.opcode, subId, credits: buf.readUInt32BE(9) });
        return Buffer.from("OK");
      }
      sentOps.push({ op: cmd.opcode, subId });
      return Buffer.from("OK");
    };

    const subRef = await registry.open(
      execute,
      {
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 4, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 4,
        maxBatch: 4,
        preferPartitions: ["p1"]
      },
      mockWriteQueue([]),
      new NativeRequestScheduler(),
      5_000,
      1024 * 1024,
      pushCapabilities,
      () => false
    );

    // Deliver 1 job on sub 1 (4 -> 3 credits left), then swap to sub 2.
    registry.handleBatch({
      jobs: [[Buffer.from("job-1"), Buffer.from("p1"), Buffer.from("lease-1"), 1n]],
      kind: "jobs",
      subscriptionId: 1n
    });
    await subRef.updatePreferences({ preferPartitions: ["p2"] });
    expect(subRef.subscriptionId).toBe(2n);

    // Server unexpectedly closes draining sub 1 early!
    registry.handleBatch({
      error: new FerricStoreError("REROUTE old subscription ended"),
      kind: "terminated",
      status: 5,
      subscriptionId: 1n
    });
    await flushMicrotasks();

    // Outer subscription stays open, and remaining 3 credits are granted to active sub 2!
    expect(subRef.closed).toBe(false);
    expect(sentOps).toEqual([
      { credits: 4, op: OPCODES.flowPushSubscribe, subId: 1n },
      { credits: 0, op: OPCODES.flowPushSubscribe, subId: 2n },
      { credits: 3, op: OPCODES.flowPushCredit, subId: 2n }
    ]);

    await subRef.close();
  });

  it("preserves exact credit conservation for in-flight grants (delivery before OK, OK after CLOSED, and rejected closed-sub grant retry)", async () => {
    const registry = new FlowPushRegistry();
    const sentOps: { op: number; subId: bigint; credits?: number }[] = [];
    const deferredGrants: {
      readonly subId: bigint;
      readonly credits: number;
      readonly resolve: () => void;
      readonly reject: (err: Error) => void;
    }[] = [];

    let holdNextCredit = false;
    const execute = async (cmd: ProtocolCommand): Promise<unknown> => {
      const buf = cmd.payload as Buffer;
      const subId = buf.readBigUInt64BE(1);
      if (cmd.opcode === OPCODES.flowPushSubscribe) {
        sentOps.push({ op: cmd.opcode, subId, credits: buf.readUInt32BE(9) });
        return Buffer.from("OK");
      }
      if (cmd.opcode === OPCODES.flowPushCredit) {
        const credits = buf.readUInt32BE(9);
        sentOps.push({ op: cmd.opcode, subId, credits });
        if (holdNextCredit) {
          holdNextCredit = false;
          return await new Promise<Buffer>((resolve, reject) => {
            deferredGrants.push({
              credits,
              reject,
              resolve: () => resolve(Buffer.from("OK")),
              subId
            });
          });
        }
        return Buffer.from("OK");
      }
      sentOps.push({ op: cmd.opcode, subId });
      return Buffer.from("OK");
    };

    const subRef = await registry.open(
      execute,
      {
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 4, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 0,
        maxBatch: 4,
        preferPartitions: ["p1"]
      },
      mockWriteQueue([]),
      new NativeRequestScheduler(),
      5_000,
      1024 * 1024,
      pushCapabilities,
      () => false
    );

    // Case A: Delivery arrives BEFORE GRANT OK -> credits temporarily -1, then OK (+1) -> 0 -> unsubscribes!
    holdNextCredit = true;
    const grant1 = subRef.grantCredits(1, false);
    // Swap while grant1 on sub 1 is still in flight: sub 1 must stay in draining (inFlightGrants === 1).
    await subRef.updatePreferences({ preferPartitions: ["p2"] });
    expect(subRef.subscriptionId).toBe(2n);
    expect(sentOps.some((op) => op.op === OPCODES.flowPushUnsubscribe && op.subId === 1n)).toBe(false);

    // Job arrives on sub 1 BEFORE grant1 resolves!
    registry.handleBatch({
      jobs: [[Buffer.from("early-job"), Buffer.from("p1"), Buffer.from("lease-1"), 1n]],
      kind: "jobs",
      subscriptionId: 1n
    });
    await flushMicrotasks();
    // Still inFlightGrants === 1, so sub 1 must NOT unsubscribe yet.
    expect(sentOps.some((op) => op.op === OPCODES.flowPushUnsubscribe && op.subId === 1n)).toBe(false);

    // Now grant1 resolves OK -> credits = -1 + 1 = 0, inFlightGrants = 0 -> sub 1 unsubscribes!
    deferredGrants.shift()?.resolve();
    await grant1;
    await flushMicrotasks();
    expect(sentOps.some((op) => op.op === OPCODES.flowPushUnsubscribe && op.subId === 1n)).toBe(true);

    // Case B: In-flight GRANT(sub2, 3) resolves OK AFTER CLOSED(sub2) with 1 job already delivered -> transfers 2 to sub3!
    holdNextCredit = true;
    const grant2 = subRef.grantCredits(3, false);
    await subRef.updatePreferences({ preferPartitions: ["p3"] });
    expect(subRef.subscriptionId).toBe(3n);
    registry.handleBatch({
      jobs: [[Buffer.from("before-close"), Buffer.from("p2"), Buffer.from("lease-2"), 2n]],
      kind: "jobs",
      subscriptionId: 2n
    });
    registry.handleBatch({
      error: new FerricStoreError("sub 2 closed early"),
      kind: "terminated",
      status: 5,
      subscriptionId: 2n
    });
    await flushMicrotasks();
    // credits on sub 2 is -1, so nothing transferred yet.
    expect(sentOps.filter((op) => op.op === OPCODES.flowPushCredit && op.subId === 3n)).toHaveLength(0);

    // Now grant2 resolves OK -> sub2.credits = -1 + 3 = 2 -> transfers 2 to active sub 3!
    deferredGrants.shift()?.resolve();
    await grant2;
    await flushMicrotasks();
    expect(sentOps.filter((op) => op.op === OPCODES.flowPushCredit && op.subId === 3n)).toEqual([
      { credits: 2, op: OPCODES.flowPushCredit, subId: 3n }
    ]);

    // Case C: In-flight GRANT(sub3, 2) REJECTS with unknown subscription after CLOSED(sub3) -> retries on active sub 4!
    holdNextCredit = true;
    const grant3 = subRef.grantCredits(2, false);
    await subRef.updatePreferences({ preferPartitions: ["p4"] });
    expect(subRef.subscriptionId).toBe(4n);
    registry.handleBatch({
      error: new FerricStoreError("sub 3 closed early"),
      kind: "terminated",
      status: 5,
      subscriptionId: 3n
    });
    deferredGrants.shift()?.reject(new FerricStoreError("ERR unknown flow push subscription_id"));
    await grant3;
    await flushMicrotasks();
    expect(sentOps.filter((op) => op.op === OPCODES.flowPushCredit && op.subId === 4n)).toContainEqual(
      { credits: 2, op: OPCODES.flowPushCredit, subId: 4n }
    );

    // Case D: ConnectionClosedError is NOT retried even on a draining sub!
    holdNextCredit = true;
    const grant4 = subRef.grantCredits(1, false);
    await subRef.updatePreferences({ preferPartitions: ["p5"] });
    expect(subRef.subscriptionId).toBe(5n);
    deferredGrants.shift()?.reject(new ConnectionClosedError("possibly_sent"));
    await expect(grant4).rejects.toBeInstanceOf(ConnectionClosedError);
    expect(sentOps.filter((op) => op.op === OPCODES.flowPushCredit && op.subId === 5n)).toHaveLength(0);

    await subRef.close();
  });

  it("enforces draining subscription cap, wakes when a draining slot frees or active drains, and unsubscribes all draining subs on close", async () => {
    const registry = new FlowPushRegistry();
    const subscribedIds: bigint[] = [];
    const unsubscribedIds: bigint[] = [];

    const execute = async (cmd: ProtocolCommand): Promise<unknown> => {
      const buf = cmd.payload as Buffer;
      const subId = buf.readBigUInt64BE(1);
      if (cmd.opcode === OPCODES.flowPushSubscribe) subscribedIds.push(subId);
      if (cmd.opcode === OPCODES.flowPushUnsubscribe) unsubscribedIds.push(subId);
      return Buffer.from("OK");
    };

    const subRef = await registry.open(
      execute,
      {
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 4, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 1,
        maxBatch: 4,
        preferPartitions: ["p0"]
      },
      mockWriteQueue([]),
      new NativeRequestScheduler(),
      5_000,
      1024 * 1024,
      pushCapabilities,
      () => false
    );
    subRef.configureDrainingLimits({ drainingSlotTimeoutMs: 5_000, maxDrainingSubscriptions: 2 });

    // Fill draining cap = 2: sub 1 (credits=1) -> draining, sub 2 (credits=1) -> draining, sub 3 active (credits=1).
    await subRef.updatePreferences({ preferPartitions: ["p1"] }); // sub 1 -> draining (1/2), active = sub 2
    await subRef.grantCredits(1, false);
    await subRef.updatePreferences({ preferPartitions: ["p2"] }); // sub 2 -> draining (2/2), active = sub 3
    await subRef.grantCredits(1, false);
    expect(subscribedIds).toEqual([1n, 2n, 3n]);

    // Next updatePreferences MUST wait because draining.size === 2 and active sub 3 has credits === 1!
    let swap4Done = false;
    const swap4 = subRef.updatePreferences({ preferPartitions: ["p3"] }).then(() => { swap4Done = true; });
    await new Promise((r) => setTimeout(r, 30));
    expect(swap4Done).toBe(false);
    expect(subscribedIds).toEqual([1n, 2n, 3n]);

    // Delivering the remaining credit on draining sub 1 frees a draining slot and unblocks swap4!
    registry.handleBatch({
      jobs: [[Buffer.from("drain-1"), Buffer.from("p0"), Buffer.from("l1"), 1n]],
      kind: "jobs",
      subscriptionId: 1n
    });
    await swap4;
    expect(swap4Done).toBe(true);
    expect(subscribedIds).toEqual([1n, 2n, 3n, 4n]);
    expect(unsubscribedIds).toContain(1n);

    // Now draining has sub 2 and sub 3 (2/2), active is sub 4 (credits=0).
    // Switching while active has 0 credits does NOT wait even though draining is full!
    await subRef.updatePreferences({ preferPartitions: ["p4"] });
    expect(subRef.subscriptionId).toBe(5n);
    expect(unsubscribedIds).toContain(4n);

    // Grant 1 credit to active sub 5 while draining is still 2/2, then start swap 6 -> waits;
    // draining ACTIVE sub 5 to 0 wakes swap 6 and unsubscribes sub 5 immediately!
    await subRef.grantCredits(1, false);
    let swap6Done = false;
    const swap6 = subRef.updatePreferences({ preferPartitions: ["p5"] }).then(() => { swap6Done = true; });
    await new Promise((r) => setTimeout(r, 30));
    expect(swap6Done).toBe(false);
    registry.handleBatch({
      jobs: [[Buffer.from("drain-active-5"), Buffer.from("p4"), Buffer.from("l5"), 5n]],
      kind: "jobs",
      subscriptionId: 5n
    });
    await swap6;
    expect(swap6Done).toBe(true);
    expect(subRef.subscriptionId).toBe(6n);
    expect(unsubscribedIds).toContain(5n);

    // Grant 1 credit to active sub 6 while draining is 2/2, start swap 7 -> waits;
    // close() wakes swap 7 with a closed error AND unsubscribes active sub 6 AND draining subs 2 and 3!
    await subRef.grantCredits(1, false);
    const swap7 = subRef.updatePreferences({ preferPartitions: ["p6"] });
    await new Promise((r) => setTimeout(r, 20));
    await subRef.close();
    await expect(swap7).rejects.toThrow(/closed/u);
    expect(unsubscribedIds).toEqual(expect.arrayContaining([1n, 2n, 3n, 4n, 5n, 6n]));
  });

  it("swaps live NativeAdapter push subscription on workerPool heartbeat assignment change, drains old credits, and leaves on close", async () => {
    let hbCount = 0;
    const subscribeIds: bigint[] = [];
    const unsubscribeIds: bigint[] = [];
    let leftPool = false;

    const server = await startCountingServer((request, socket) => {
      if (request.opcode === OPCODES.startup) {
        return {
          capabilities: {
            claim_preference: true,
            claim_state_preference: true,
            response_codecs: { compact_response_opcodes: { flow_push_batch_v1: [OPCODES.flowPushBatch] } },
            worker_heartbeat: true
          }
        };
      }
      if (request.opcode === OPCODES.flowWorkerHeartbeat) {
        hbCount += 1;
        return {
          assigned_partitions: hbCount === 1 ? ["p1"] : ["p2"],
          epoch: hbCount,
          settling: false,
          workers: 1
        };
      }
      if (request.opcode === OPCODES.flowWorkerLeave) {
        leftPool = true;
        return "OK";
      }
      if (request.opcode === OPCODES.flowPushSubscribe) {
        const subId = (request.payload as Buffer).readBigUInt64BE(1);
        subscribeIds.push(subId);
        if (subId === 1n) {
          // Immediately push 1 of the 2 initial credits on sub 1 after replying OK.
          socket.write(responseFrame(request.opcode, request.laneId, request.requestId, "OK"));
          const batch = pushJobsFrame(1n, [["from-sub-1-a", "p1", "lease-1", 1n]]);
          socket.write(responseFrameFromBody(OPCODES.flowPushBatch, 0, 0n, batch, FLAG_CUSTOM_PAYLOAD));
          return NO_RESPONSE;
        }
        if (subId === 2n) {
          // Push the 2nd remaining credit on draining sub 1 right after sub 2 opens!
          socket.write(responseFrame(request.opcode, request.laneId, request.requestId, "OK"));
          const batch = pushJobsFrame(1n, [["from-sub-1-b", "p1", "lease-2", 2n]]);
          socket.write(responseFrameFromBody(OPCODES.flowPushBatch, 0, 0n, batch, FLAG_CUSTOM_PAYLOAD));
          return NO_RESPONSE;
        }
        return "OK";
      }
      if (request.opcode === OPCODES.flowPushUnsubscribe) {
        unsubscribeIds.push((request.payload as Buffer).readBigUInt64BE(1));
        return "OK";
      }
      return "OK";
    }, { fragmentResponses: false });

    const { port } = server.address() as AddressInfo;
    const adapter = await NativeAdapter.fromUrl(`ferric://127.0.0.1:${port}`);
    try {
      const sub = await adapter.openFlowPushSubscription({
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 2, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 2,
        maxBatch: 2,
        workerPool: { partitionKeys: ["p1", "p2"], pool: "push-pool", ttlMs: 1_000 }
      });
      // Wait for second heartbeat (333ms) to trigger swap to sub 2 and drain sub 1's second credit.
      await new Promise((resolve) => setTimeout(resolve, 600));
      expect(subscribeIds).toEqual([1n, 2n]);
      expect(unsubscribeIds).toEqual([1n]);
      expect(sub.subscriptionId).toBe(2n);

      // Both jobs delivered on sub 1 (before and after swap) are yielded!
      const delivered1 = await sub.next(500);
      const delivered2 = await sub.next(500);
      expect(String((delivered1?.[0] as Buffer[])[0])).toBe("from-sub-1-a");
      expect(String((delivered2?.[0] as Buffer[])[0])).toBe("from-sub-1-b");

      await sub.close();
      expect(unsubscribeIds).toEqual([1n, 2n]);
      expect(leftPool).toBe(true);
    } finally {
      await adapter.close();
    }
  });

  it("never stalls workerPool heartbeats when draining slots are full and coalesces deferred swap once a slot frees", async () => {
    let hbCount = 0;
    const subscribeIds: bigint[] = [];
    const registry = new FlowPushRegistry();
    const hbPartitions = [["p0"], ["p1"], ["p2"], ["p3"], ["p4"]];

    const execute = async (cmd: ProtocolCommand): Promise<unknown> => {
      const buf = cmd.payload as Buffer;
      if (cmd.opcode === OPCODES.flowPushSubscribe) {
        subscribeIds.push(buf.readBigUInt64BE(1));
      }
      return Buffer.from("OK");
    };

    const keeperTarget = {
      commandArgs: async (args: readonly CommandArgument[]): Promise<unknown> => {
        if (args[0] === "FLOW.WORKER_HEARTBEAT") {
          const idx = Math.min(hbCount, hbPartitions.length - 1);
          hbCount += 1;
          return {
            assigned_partitions: hbPartitions[idx] ?? ["p4"],
            epoch: hbCount,
            settling: false,
            workers: 1
          };
        }
        return Buffer.from("OK");
      }
    };

    const sub = await registry.open(
      execute,
      {
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 2, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 1,
        maxBatch: 2,
        workerPool: { partitionKeys: ["p0", "p1", "p2", "p3", "p4"], pool: "cap-pool", ttlMs: 1_000 }
      },
      mockWriteQueue([]),
      new NativeRequestScheduler(),
      5_000,
      1024 * 1024,
      pushCapabilities,
      () => false,
      keeperTarget
    );
    sub.configureDrainingLimits({ drainingSlotTimeoutMs: 5_000, maxDrainingSubscriptions: 1 });

    // Wait for 2nd heartbeat (~333ms) -> opens sub 2, puts sub 1 (credits=1) in draining (1/1 cap full).
    await new Promise((r) => setTimeout(r, 450));
    expect(subscribeIds).toEqual([1n, 2n]);
    // Give sub 2 one credit so draining cap blocks further swaps.
    await sub.grantCredits(1, false);

    // Wait for heartbeats 3 and 4 (~700ms): heartbeats MUST keep firing without stalling even while cap is full!
    await new Promise((r) => setTimeout(r, 800));
    expect(hbCount).toBeGreaterThanOrEqual(4);
    expect(subscribeIds).toEqual([1n, 2n]);

    // Deliver the credit on draining sub 1 -> frees the slot and triggers the coalesced deferred swap!
    registry.handleBatch({
      jobs: [[Buffer.from("unblock-pool"), Buffer.from("p0"), Buffer.from("l1"), 1n]],
      kind: "jobs",
      subscriptionId: 1n
    });
    await new Promise((r) => setTimeout(r, 50));
    expect(subscribeIds).toEqual([1n, 2n, 3n]);
    expect(sub.subscriptionId).toBe(3n);

    await sub.close();
  });
});

export type { ClaimedItem };
