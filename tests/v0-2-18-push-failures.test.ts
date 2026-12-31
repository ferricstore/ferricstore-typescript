import { Buffer } from "node:buffer";
import { describe, expect, it } from "vitest";
import {
  ConnectionClosedError,
  FerricStoreError,
  RequestTimeoutError
} from "../src/index.js";
import type { CommandArgument } from "../src/internal.js";
import { FlowPushRegistry } from "../src/native-push-registry.js";
import { NativeRequestScheduler } from "../src/native-request-scheduler.js";
import type { NativeWriteQueue } from "../src/native-write-queue.js";
import { OPCODES, type ProtocolCommand } from "../src/protocol.js";

const pushCapabilities = {
  claimPreference: true,
  claimStatePreference: true,
  enforceCapabilities: true,
  workerHeartbeat: true
};

function mockWriteQueue(): NativeWriteQueue {
  return {
    admitted: () => undefined,
    has: () => false,
    room: () => undefined,
    write: () => true
  } as unknown as NativeWriteQueue;
}

async function flushMicrotasks(rounds = 10): Promise<void> {
  for (let i = 0; i < rounds; i += 1) {
    await Promise.resolve();
  }
}

describe("ADR-067 push failure handling (refused pool switch & unknown-outcome timeout)", () => {
  it("retries refused workerPool switch at most once per heartbeat, logs once per failure streak, and switches when room opens", async () => {
    const registry = new FlowPushRegistry();
    const warnings: string[] = [];
    const subscribeAttempts: bigint[] = [];
    const state = {
      assigned: ["p0", "p1", "p2", "p3"] as readonly string[],
      hbCount: 0,
      refuseSubscribes: false
    };

    const execute = async (cmd: ProtocolCommand): Promise<unknown> => {
      const buf = cmd.payload as Buffer;
      const subId = buf.readBigUInt64BE(1);
      if (cmd.opcode === OPCODES.flowPushSubscribe) {
        subscribeAttempts.push(subId);
        if (state.refuseSubscribes) {
          throw new FerricStoreError("ERR max flow push subscriptions per connection reached");
        }
      }
      return Buffer.from("OK");
    };

    const keeperTarget = {
      commandArgs: async (args: readonly CommandArgument[]): Promise<unknown> => {
        if (args[0] === "FLOW.WORKER_HEARTBEAT") {
          state.hbCount += 1;
          return {
            assigned_partitions: state.assigned,
            epoch: 1,
            settling: false,
            workers: 2
          };
        }
        return Buffer.from("OK");
      }
    };

    const sub = await registry.open(
      execute,
      {
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 1,
          "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 1,
        maxBatch: 1,
        onWarning: (message) => { warnings.push(message); },
        workerPool: { partitionKeys: ["p0", "p1", "p2", "p3"], pool: "refuse-pool", ttlMs: 1_000 }
      },
      mockWriteQueue(),
      new NativeRequestScheduler(),
      5_000,
      1024 * 1024,
      pushCapabilities,
      () => false,
      keeperTarget
    );

    try {
      expect(sub.subscriptionId).toBe(1n);
      expect(subscribeAttempts).toEqual([1n]);

      // Server starts refusing swaps and assignment shrinks to ["p0", "p1"].
      state.refuseSubscribes = true;
      state.assigned = ["p0", "p1"];

      // Wait for ~3 periodic heartbeats (ttlMs=1000 -> 333ms cadence).
      await new Promise((r) => setTimeout(r, 1_150));

      const refusedTries = subscribeAttempts.length - 1;
      const periodicHeartbeats = state.hbCount - 1;
      expect(periodicHeartbeats).toBeGreaterThanOrEqual(2);
      // At most 1 try per heartbeat — zero microtask spin!
      expect(refusedTries).toBeGreaterThanOrEqual(2);
      expect(refusedTries).toBeLessThanOrEqual(periodicHeartbeats);
      // Exact 1 warning across consecutive refused heartbeats!
      expect(warnings).toHaveLength(1);
      // Old subscription stays active untouched.
      expect(sub.subscriptionId).toBe(1n);

      // Server stops refusing while assigned stays ["p0", "p1"] (unchanged since last heartbeat).
      state.refuseSubscribes = false;
      await new Promise((r) => setTimeout(r, 500));

      expect(sub.subscriptionId).toBeGreaterThan(1n);
      expect(warnings).toHaveLength(1);
      const swappedId = sub.subscriptionId;

      // A subsequent NEW refusal streak warns once again (flag was reset by clean switch).
      state.refuseSubscribes = true;
      state.assigned = ["p2", "p3"];
      await new Promise((r) => setTimeout(r, 850));

      expect(sub.subscriptionId).toBe(swappedId);
      expect(warnings).toHaveLength(2);
    } finally {
      await sub.close();
    }
  });

  it("resets the failure-warning flag when adopted partitions match applied partitions again", async () => {
    const registry = new FlowPushRegistry();
    const warnings: string[] = [];
    const subscribeAttempts: bigint[] = [];
    const state = {
      assigned: ["p0", "p1"] as readonly string[],
      refuseSubscribes: false
    };

    const execute = async (cmd: ProtocolCommand): Promise<unknown> => {
      const buf = cmd.payload as Buffer;
      if (cmd.opcode === OPCODES.flowPushSubscribe) {
        subscribeAttempts.push(buf.readBigUInt64BE(1));
        if (state.refuseSubscribes) throw new FerricStoreError("ERR max subscriptions");
      }
      return Buffer.from("OK");
    };

    const keeperTarget = {
      commandArgs: async (args: readonly CommandArgument[]): Promise<unknown> => {
        if (args[0] === "FLOW.WORKER_HEARTBEAT") {
          return { assigned_partitions: state.assigned, epoch: 1, settling: false, workers: 1 };
        }
        return Buffer.from("OK");
      }
    };

    const sub = await registry.open(
      execute,
      {
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 1,
          "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 1,
        maxBatch: 1,
        onWarning: (message) => { warnings.push(message); },
        workerPool: { partitionKeys: ["p0", "p1"], pool: "noop-reset-pool", ttlMs: 1_000 }
      },
      mockWriteQueue(),
      new NativeRequestScheduler(),
      5_000,
      1024 * 1024,
      pushCapabilities,
      () => false,
      keeperTarget
    );

    try {
      // Streak 1: assignment changes to ["p0"], server refuses -> 1 warning.
      state.refuseSubscribes = true;
      state.assigned = ["p0"];
      await new Promise((r) => setTimeout(r, 450));
      expect(warnings).toHaveLength(1);

      // Assignment reverts to already-applied ["p0", "p1"] -> noop resets failure-logged flag!
      state.assigned = ["p0", "p1"];
      const triesBeforeNoop = subscribeAttempts.length;
      await new Promise((r) => setTimeout(r, 450));
      expect(subscribeAttempts.length).toBe(triesBeforeNoop);
      expect(warnings).toHaveLength(1);

      // Streak 2: assignment changes to ["p0"] again while refused -> logs 1 new warning!
      state.assigned = ["p0"];
      await new Promise((r) => setTimeout(r, 450));
      expect(warnings).toHaveLength(2);
    } finally {
      await sub.close();
    }
  });

  it("applies a newer assignment that arrives while a successful background switch is in flight", async () => {
    const registry = new FlowPushRegistry();
    const subscribeIds: bigint[] = [];
    const firstSwapGate = Promise.withResolvers<void>();
    const state = { assigned: ["p0"] as readonly string[] };

    const execute = async (cmd: ProtocolCommand): Promise<unknown> => {
      const buf = cmd.payload as Buffer;
      if (cmd.opcode === OPCODES.flowPushSubscribe) {
        const subId = buf.readBigUInt64BE(1);
        subscribeIds.push(subId);
        if (subId === 2n) await firstSwapGate.promise;
      }
      return Buffer.from("OK");
    };

    const keeperTarget = {
      commandArgs: async (args: readonly CommandArgument[]): Promise<unknown> => {
        if (args[0] === "FLOW.WORKER_HEARTBEAT") {
          return { assigned_partitions: state.assigned, epoch: 1, settling: false, workers: 1 };
        }
        return Buffer.from("OK");
      }
    };

    const sub = await registry.open(
      execute,
      {
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 1,
          "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 0,
        maxBatch: 1,
        workerPool: { partitionKeys: ["p0", "p1", "p2"], pool: "inflight-pool", ttlMs: 1_000 }
      },
      mockWriteQueue(),
      new NativeRequestScheduler(),
      5_000,
      1024 * 1024,
      pushCapabilities,
      () => false,
      keeperTarget
    );

    try {
      // Trigger first swap to ["p1"] and hold SUBSCRIBE(2n) in flight.
      state.assigned = ["p1"];
      await new Promise((r) => setTimeout(r, 420));
      expect(subscribeIds).toEqual([1n, 2n]);

      // While SUBSCRIBE(2n) is still in flight, a newer assignment ["p2"] arrives on the next heartbeat.
      state.assigned = ["p2"];
      await new Promise((r) => setTimeout(r, 400));
      expect(subscribeIds).toEqual([1n, 2n]);

      // Completing SUBSCRIBE(2n) cleanly immediately applies ["p2"] via SUBSCRIBE(3n) without waiting for another heartbeat!
      firstSwapGate.resolve();
      await flushMicrotasks(20);
      expect(subscribeIds).toEqual([1n, 2n, 3n]);
      expect(sub.subscriptionId).toBe(3n);
    } finally {
      firstSwapGate.resolve();
      await sub.close();
    }
  });

  it("never reuses monotonic subId and sends best-effort UNSUBSCRIBE only on unknown-outcome SUBSCRIBE failures", async () => {
    const registry = new FlowPushRegistry();
    const subscribedIds: bigint[] = [];
    const unsubscribedIds: bigint[] = [];
    const state: {
      failNextUnsubscribe: boolean;
      nextSubscribeError?: Error;
    } = { failNextUnsubscribe: false };

    const execute = async (cmd: ProtocolCommand): Promise<unknown> => {
      const buf = cmd.payload as Buffer;
      const subId = buf.readBigUInt64BE(1);
      if (cmd.opcode === OPCODES.flowPushSubscribe) {
        subscribedIds.push(subId);
        if (state.nextSubscribeError != null) {
          const error = state.nextSubscribeError;
          state.nextSubscribeError = undefined;
          throw error;
        }
        return Buffer.from("OK");
      }
      if (cmd.opcode === OPCODES.flowPushUnsubscribe) {
        unsubscribedIds.push(subId);
        if (state.failNextUnsubscribe) {
          state.failNextUnsubscribe = false;
          throw new FerricStoreError("ERR unknown flow push subscription_id");
        }
        return Buffer.from("OK");
      }
      return Buffer.from("OK");
    };

    const sub = await registry.open(
      execute,
      {
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 1,
          "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 0,
        maxBatch: 1,
        preferPartitions: ["p0"]
      },
      mockWriteQueue(),
      new NativeRequestScheduler(),
      5_000,
      1024 * 1024,
      pushCapabilities,
      () => false
    );

    try {
      expect(sub.subscriptionId).toBe(1n);

      // 1. Unknown-outcome RequestTimeoutError("possibly_sent") -> MUST send best-effort UNSUBSCRIBE(2n) and swallow errors.
      state.nextSubscribeError = new RequestTimeoutError(200, "possibly_sent");
      state.failNextUnsubscribe = true;
      await expect(sub.updatePreferences({ preferPartitions: ["p1"] })).rejects.toBeInstanceOf(RequestTimeoutError);
      await flushMicrotasks();
      expect(sub.subscriptionId).toBe(1n);
      expect(subscribedIds).toEqual([1n, 2n]);
      expect(unsubscribedIds).toContain(2n);

      // 2. Subsequent updatePreferences MUST allocate strictly monotonic 3n (never reuse 2n!) and succeed.
      await sub.updatePreferences({ preferPartitions: ["p2"] });
      expect(sub.subscriptionId).toBe(3n);
      expect(subscribedIds).toEqual([1n, 2n, 3n]);
      // Previous 0-credit active sub 1n unsubscribed immediately.
      expect(unsubscribedIds).toEqual([2n, 1n]);

      // 3. Unknown-outcome AbortError -> MUST send best-effort UNSUBSCRIBE(4n).
      const abortErr = new Error("The operation was aborted");
      abortErr.name = "AbortError";
      state.nextSubscribeError = abortErr;
      await expect(sub.updatePreferences({ preferPartitions: ["p3"] })).rejects.toBe(abortErr);
      await flushMicrotasks();
      expect(sub.subscriptionId).toBe(3n);
      expect(unsubscribedIds).toContain(4n);

      // 4. Definitive server refusal (ERR max subscriptions) -> MUST NOT send UNSUBSCRIBE(5n)!
      state.nextSubscribeError = new FerricStoreError("ERR max flow push subscriptions per connection reached");
      await expect(sub.updatePreferences({ preferPartitions: ["p4"] })).rejects.toThrow(/max flow push/u);
      await flushMicrotasks();
      expect(sub.subscriptionId).toBe(3n);
      expect(subscribedIds).toEqual([1n, 2n, 3n, 4n, 5n]);
      expect(unsubscribedIds).not.toContain(5n);

      // 5. Unsent RequestTimeoutError("unsent") -> MUST NOT send UNSUBSCRIBE(6n)!
      state.nextSubscribeError = new RequestTimeoutError(200, "unsent");
      await expect(sub.updatePreferences({ preferPartitions: ["p5"] })).rejects.toBeInstanceOf(RequestTimeoutError);
      await flushMicrotasks();
      expect(subscribedIds).toEqual([1n, 2n, 3n, 4n, 5n, 6n]);
      expect(unsubscribedIds).not.toContain(6n);

      // 6. ConnectionClosedError -> MUST NOT send UNSUBSCRIBE(7n)!
      state.nextSubscribeError = new ConnectionClosedError("possibly_sent");
      await expect(sub.updatePreferences({ preferPartitions: ["p6"] })).rejects.toBeInstanceOf(ConnectionClosedError);
      await flushMicrotasks();
      expect(subscribedIds).toEqual([1n, 2n, 3n, 4n, 5n, 6n, 7n]);
      expect(unsubscribedIds).not.toContain(7n);
    } finally {
      await sub.close();
    }
  });

  it("handles timed-out background pool swaps with best-effort UNSUBSCRIBE, single warning, monotonic IDs, and next-heartbeat recovery", async () => {
    const registry = new FlowPushRegistry();
    const warnings: string[] = [];
    const subscribedIds: bigint[] = [];
    const unsubscribedIds: bigint[] = [];
    const state = {
      assigned: ["p0", "p1"] as readonly string[],
      timeoutSubscribes: true
    };

    const execute = async (cmd: ProtocolCommand): Promise<unknown> => {
      const buf = cmd.payload as Buffer;
      const subId = buf.readBigUInt64BE(1);
      if (cmd.opcode === OPCODES.flowPushSubscribe) {
        subscribedIds.push(subId);
        if (state.timeoutSubscribes) throw new RequestTimeoutError(200, "possibly_sent");
        return Buffer.from("OK");
      }
      if (cmd.opcode === OPCODES.flowPushUnsubscribe) {
        unsubscribedIds.push(subId);
        return Buffer.from("OK");
      }
      return Buffer.from("OK");
    };

    const keeperTarget = {
      commandArgs: async (args: readonly CommandArgument[]): Promise<unknown> => {
        if (args[0] === "FLOW.WORKER_HEARTBEAT") {
          return { assigned_partitions: state.assigned, epoch: 1, settling: false, workers: 1 };
        }
        return Buffer.from("OK");
      }
    };

    // First verify initial open() unknown-outcome timeout dispatches best-effort UNSUBSCRIBE(1n) and never reuses 1n.
    await expect(
      registry.open(
        execute,
        {
          claimCommand: [
            "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 1,
            "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
          ],
          initialCredits: 1,
          maxBatch: 1
        },
        mockWriteQueue(),
        new NativeRequestScheduler(),
        5_000,
        1024 * 1024,
        pushCapabilities,
        () => false
      )
    ).rejects.toBeInstanceOf(RequestTimeoutError);
    await flushMicrotasks();
    expect(subscribedIds).toEqual([1n]);
    expect(unsubscribedIds).toEqual([1n]);

    // Now open succeeds with strictly monotonic id 2n.
    state.timeoutSubscribes = false;
    const sub = await registry.open(
      execute,
      {
        claimCommand: [
          "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 1,
          "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
        ],
        initialCredits: 0,
        maxBatch: 1,
        onWarning: (message) => { warnings.push(message); },
        workerPool: { partitionKeys: ["p0", "p1"], pool: "bg-timeout-pool", ttlMs: 1_000 }
      },
      mockWriteQueue(),
      new NativeRequestScheduler(),
      5_000,
      1024 * 1024,
      pushCapabilities,
      () => false,
      keeperTarget
    );

    try {
      expect(sub.subscriptionId).toBe(2n);

      // Consecutive timed-out background pool swaps: 1 try per heartbeat, 1 warning total, best-effort UNSUBSCRIBE for each timed-out ID.
      state.timeoutSubscribes = true;
      state.assigned = ["p0"];
      await new Promise((r) => setTimeout(r, 850));

      const timedOutIds = subscribedIds.slice(2);
      expect(timedOutIds.length).toBeGreaterThanOrEqual(2);
      expect(timedOutIds.length).toBeLessThanOrEqual(4);
      expect(new Set(timedOutIds).size).toBe(timedOutIds.length);
      for (const id of timedOutIds) {
        expect(unsubscribedIds).toContain(id);
      }
      expect(warnings).toHaveLength(1);
      expect(sub.subscriptionId).toBe(2n);

      // Stop timing out -> next heartbeat recovers cleanly using a fresh monotonic ID!
      state.timeoutSubscribes = false;
      await new Promise((r) => setTimeout(r, 450));
      expect(sub.subscriptionId).toBeGreaterThan(timedOutIds[timedOutIds.length - 1] ?? 2n);
      expect(warnings).toHaveLength(1);
    } finally {
      await sub.close();
    }
  });
});
