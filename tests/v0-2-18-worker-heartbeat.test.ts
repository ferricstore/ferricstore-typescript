import type { AddressInfo } from "node:net";
import { Buffer } from "node:buffer";
import { describe, expect, it } from "vitest";
import {
  FerricStoreClient,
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
  HEADER_SIZE,
  OPCODES,
  buildProtocolCommand,
  type ProtocolCommand
} from "../src/protocol.js";
import type { CommandExecutor } from "../src/adapters.js";
import { FlowPushRegistry } from "../src/native-push-subscription.js";
import { NativeRequestScheduler } from "../src/native-request-scheduler.js";
import type { NativeWriteQueue } from "../src/native-write-queue.js";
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

  it("assigns a unique default worker name per worker instance when workerPool.worker is omitted", async () => {
    const calls: CommandArgument[][] = [];
    const runArgs = async (args: readonly CommandArgument[]): Promise<unknown> => {
      calls.push([...args]);
      if (args[0] === "FLOW.WORKER_HEARTBEAT") {
        return { assigned_partitions: ["p1"], epoch: 1, settling: false, workers: 2 };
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
    const w1 = queue.worker({ partitionKey: "ANY", workerPool: { partitionKeys: ["p1", "p2"], pool: "gpu" } });
    const w2 = queue.worker({ partitionKey: "ANY", workerPool: { partitionKeys: ["p1", "p2"], pool: "gpu" } });

    await w1.runOnce(() => undefined);
    await w2.runOnce(() => undefined);

    const hbCalls = calls.filter((c) => c[0] === "FLOW.WORKER_HEARTBEAT");
    expect(hbCalls).toHaveLength(2);
    expect(hbCalls[0]?.[2]).toBeTruthy();
    expect(hbCalls[1]?.[2]).toBeTruthy();
    expect(hbCalls[0]?.[2]).not.toBe(hbCalls[1]?.[2]);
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
  it("subscribes replacement FIRST, unsubscribes old SECOND, keeps delivered Flows, and transfers remaining credits", async () => {
    const registry = new FlowPushRegistry();
    const sentOps: { op: number; subId: bigint; credits?: number }[] = [];
    let unsubStarted = false;

    const execute = async (cmd: ProtocolCommand): Promise<unknown> => {
      const buf = cmd.payload as Buffer;
      const subId = buf.readBigUInt64BE(1);
      if (cmd.opcode === OPCODES.flowPushSubscribe) {
        sentOps.push({ op: cmd.opcode, subId, credits: buf.readUInt32BE(9) });
        return Buffer.from("OK");
      }
      if (cmd.opcode === OPCODES.flowPushUnsubscribe) {
        unsubStarted = true;
        sentOps.push({ op: cmd.opcode, subId });
        // Simulate an in-flight batch arriving on the OLD subscription right before unsubscribe finishes!
        registry.handleBatch({
          jobs: [[Buffer.from("inflight-old"), Buffer.from("p1"), Buffer.from("lease-2"), 2n]],
          kind: "jobs",
          subscriptionId: subId
        });
        return Buffer.from("OK");
      }
      sentOps.push({ op: cmd.opcode, subId });
      return Buffer.from("OK");
    };

    const writes: Buffer[] = [];
    const writeQueue = {
      admitted: () => undefined,
      has: () => false,
      room: () => undefined,
      write: (_id: bigint, frame: Buffer) => {
        writes.push(frame);
        return true;
      }
    } as unknown as NativeWriteQueue;
    const scheduler = new NativeRequestScheduler();
    const capabilities = {
      claimPreference: true,
      claimStatePreference: true,
      enforceCapabilities: true,
      workerHeartbeat: true
    };

    const subRef = await registry.open(
      execute,
      {
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 4, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 4,
        maxBatch: 4,
        preferPartitions: ["p1"],
        preferStates: ["render"]
      },
      writeQueue,
      scheduler,
      5_000,
      1024 * 1024,
      capabilities,
      () => false
    );

    expect(subRef.subscriptionId).toBe(1n);
    // Deliver 1 job on old subscription (4 -> 3 credits remaining) BEFORE swap.
    registry.handleBatch({
      jobs: [[Buffer.from("already-delivered"), Buffer.from("p1"), Buffer.from("lease-1"), 1n]],
      kind: "jobs",
      subscriptionId: 1n
    });

    // Swap preferences: must SUBSCRIBE sub 2 (with 0 credits) FIRST, then UNSUBSCRIBE sub 1 SECOND.
    await subRef.updatePreferences({ preferPartitions: ["p2"], preferStates: ["letter"] });
    expect(unsubStarted).toBe(true);
    expect(subRef.subscriptionId).toBe(2n);
    expect(sentOps).toEqual([
      { credits: 4, op: OPCODES.flowPushSubscribe, subId: 1n },
      { credits: 0, op: OPCODES.flowPushSubscribe, subId: 2n },
      { op: OPCODES.flowPushUnsubscribe, subId: 1n }
    ]);

    // Remaining credits = 4 - 1 (before swap) - 1 (in-flight during unsubscribe) = 2 transferred to sub 2!
    expect(writes).toHaveLength(1);
    const creditPayload = writes[0]?.subarray(HEADER_SIZE);
    expect(creditPayload?.readBigUInt64BE(1)).toBe(2n);
    expect(creditPayload?.readUInt32BE(9)).toBe(2);

    // Superseded old subscription termination MUST be ignored.
    registry.handleBatch({
      error: new Error("old ended"),
      kind: "terminated",
      status: 5,
      subscriptionId: 1n
    });
    expect(subRef.closed).toBe(false);

    // Both jobs delivered on the old subscription MUST still be yielded (never dropped!).
    const batch1 = await subRef.next(100);
    const batch2 = await subRef.next(100);
    expect(String((batch1?.[0] as Buffer[])[0])).toBe("already-delivered");
    expect(String((batch2?.[0] as Buffer[])[0])).toBe("inflight-old");

    await subRef.close();
  });

  it("swaps live NativeAdapter push subscription on workerPool heartbeat assignment change and leaves on close", async () => {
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
          // Immediately push a job on sub 1 after replying OK.
          socket.write(responseFrame(request.opcode, request.laneId, request.requestId, "OK"));
          const batch = pushJobsFrame(1n, [["from-sub-1", "p1", "lease-1", 1n]]);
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
      // Wait for second heartbeat (333ms) to trigger swap to sub 2.
      await new Promise((resolve) => setTimeout(resolve, 600));
      expect(subscribeIds).toEqual([1n, 2n]);
      expect(unsubscribeIds).toEqual([1n]);
      expect(sub.subscriptionId).toBe(2n);

      // The job delivered on sub 1 before swap is still available!
      const delivered = await sub.next(500);
      expect(String((delivered?.[0] as Buffer[])[0])).toBe("from-sub-1");

      await sub.close();
      expect(leftPool).toBe(true);
    } finally {
      await adapter.close();
    }
  });
});

export type { ClaimedItem };
