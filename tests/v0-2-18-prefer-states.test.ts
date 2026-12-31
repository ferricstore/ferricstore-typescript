import type { AddressInfo } from "node:net";
import { Buffer } from "node:buffer";
import { describe, expect, it } from "vitest";
import {
  FerricStoreClient,
  FerricStoreError,
  InvalidCommandError,
  NativeAdapter,
  QueueClient,
  WorkflowClient,
  complete,
  type ClaimedItem,
  type ReclaimOptions
} from "../src/index.js";
import type { CommandArgument } from "../src/internal.js";
import {
  COMPACT_CLAIM_PREFERENCE,
  COMPACT_CLAIM_STATE_PREFERENCE,
  COMPACT_FLOW_CLAIM_DUE_REQUEST,
  COMPACT_FLOW_CLAIM_JOBS,
  COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST,
  COMPACT_FLOW_PUSH_SUBSCRIBE_REQUEST,
  FLAG_CUSTOM_PAYLOAD,
  OPCODES,
  buildFlowPushSubscribeCommand,
  buildProtocolCommand,
  tryCompleteAndClaimCommand
} from "../src/protocol.js";
import {
  NO_RESPONSE,
  responseFrameFromBody,
  startCountingServer,
  type TestRequest,
  v010Startup
} from "./adapter-test-support.js";
import { FakeExecutor } from "./fake-executor.js";

const TEXT_CLAIM: CommandArgument[] = [
  "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 10, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
];
const COMPLETE: CommandArgument[] = [
  "FLOW.COMPLETE_MANY", "ANY", "NOW", 1, "RETURN", "OK_ON_SUCCESS", "ITEMS", "a", "lease", 1
];

function u32(value: number): Buffer {
  const out = Buffer.alloc(4);
  out.writeUInt32BE(value);
  return out;
}

function i64(value: number): Buffer {
  const out = Buffer.alloc(8);
  out.writeBigInt64BE(BigInt(value));
  return out;
}

function bin(...names: string[]): Buffer {
  return Buffer.concat(names.flatMap((name) => [u32(name.length), Buffer.from(name)]));
}

function compactClaimHead(): Buffer {
  const plain = buildProtocolCommand(TEXT_CLAIM).payload as Buffer;
  return plain.subarray(0, plain.byteLength - 1 - bin("ANY").byteLength);
}

function job(id = "a", partitionKey = "ANY"): ClaimedItem {
  return { fencingToken: 1, id, leaseToken: Buffer.from("lease"), partitionKey, state: "running" };
}

function makeWorkflow(client: FerricStoreClient): ReturnType<WorkflowClient["workflow"]> {
  return new WorkflowClient(client)
    .workflow({ initialState: "render", type: "t" })
    .state("render", () => complete())
    .state("letter", () => complete());
}

describe("ADR-066 preferred states validation & text encoding", () => {
  it("encodes PREFER_STATES across claimDue, claimJobs, and completeJobsAndClaimJobs", async () => {
    const executor = new FakeExecutor([[], [], ["OK", []]]);
    const client = new FerricStoreClient(executor);

    await client.claimDue("t", {
      partitionKey: "ANY",
      preferStates: ["render", "letter"],
      preferWindowMs: 5_000,
      states: ["render", "letter"],
      worker: "w"
    });
    await client.claimJobs("t", {
      partitionKey: "ANY",
      preferPartitions: ["p1"],
      preferStates: ["render"],
      worker: "w"
    });
    await client.completeJobsAndClaimJobs([job()], "t", {
      jobOnly: true,
      partitionKey: "ANY",
      preferStates: ["render"],
      worker: "w"
    });

    expect(executor.calls[0]).toEqual(expect.arrayContaining(["PREFER_STATES", 2, "render", "letter", "PREFER_WINDOW_MS", 5_000]));
    expect(executor.calls[1]).toEqual(expect.arrayContaining(["PREFER_PARTITIONS", 1, "p1", "PREFER_STATES", 1, "render"]));
    expect(executor.calls.at(-1)).toEqual(expect.arrayContaining(["PREFER_STATES", 1, "render"]));
  });

  it("refuses invalid preferStates values and bounds locally", async () => {
    const executor = new FakeExecutor([[]]);
    const client = new FerricStoreClient(executor);
    const seventeen = Array.from({ length: 17 }, (_, i) => `s${i}`);
    const sixteen = Array.from({ length: 16 }, (_, i) => `p${i}`);
    const fiveStates = ["s1", "s2", "s3", "s4", "s5"];

    const invalidCases: Record<string, unknown>[] = [
      { preferStates: "render" },
      { preferStates: [""] },
      { preferStates: ["running"] },
      { preferStates: ["any"] },
      { preferStates: ["ANY"] },
      { preferStates: ["render", "render"] },
      { preferStates: seventeen },
      { preferStates: ["missing"], states: ["render", "letter"] },
      { preferStates: ["letter"], state: "render" },
      { preferPartitions: sixteen, preferStates: fiveStates } // 16 * 5 = 80 > 64
    ];

    for (const bad of invalidCases) {
      await expect(
        client.claimJobs("t", { partitionKey: "ANY", worker: "w", ...bad })
      ).rejects.toThrow(/prefer/iu);
    }

    // Boundary 16 * 4 = 64 succeeds
    await client.claimJobs("t", {
      partitionKey: "ANY",
      preferPartitions: sixteen,
      preferStates: ["s1", "s2", "s3", "s4"],
      worker: "w"
    });
    expect(executor.calls).toHaveLength(1);
  });

  it("refuses preferStates on reclaim() at runtime", async () => {
    const executor = new FakeExecutor([[]]);
    const client = new FerricStoreClient(executor);
    await expect(
      client.reclaim("t", {
        partitionKey: "ANY",
        preferStates: ["render"],
        worker: "w"
      } as unknown as ReclaimOptions)
    ).rejects.toThrow(/FLOW\.RECLAIM does not support preferStates/u);
    expect(executor.calls).toHaveLength(0);
  });

  it("allows preferWindowMs with preferStates alone", async () => {
    const executor = new FakeExecutor([[]]);
    const client = new FerricStoreClient(executor);
    await client.claimJobs("t", {
      partitionKey: "ANY",
      preferStates: ["render"],
      preferWindowMs: 12_000,
      worker: "w"
    });
    expect(executor.calls[0]).toEqual(expect.arrayContaining(["PREFER_STATES", 1, "render", "PREFER_WINDOW_MS", 12_000]));
  });
});

describe("ADR-066 compact binary encoding (bit 0x40 and combined 0xC0)", () => {
  const v0218Caps = { claimPreference: true, claimStatePreference: true, enforceCapabilities: true };

  it("encodes preferStates alone with bit 0x40 and window once", () => {
    const built = buildProtocolCommand(
      [...TEXT_CLAIM, "PREFER_STATES", 2, "render", "letter"],
      Number.MAX_SAFE_INTEGER,
      true,
      v0218Caps
    );
    expect(built.opcode).toBe(OPCODES.flowClaimDue);
    expect(built.flags).toBe(FLAG_CUSTOM_PAYLOAD);
    const expected = Buffer.concat([
      compactClaimHead(),
      Buffer.from([COMPACT_CLAIM_STATE_PREFERENCE | 1]),
      bin("ANY"),
      i64(-1),
      u32(2),
      bin("render", "letter")
    ]);
    expect(built.payload).toEqual(expected);
  });

  it("encodes both preferPartitions and preferStates with 0xC0: partitions -> single i64 window -> preferPartitions -> preferStates", () => {
    const built = buildProtocolCommand(
      [
        ...TEXT_CLAIM,
        "PREFER_PARTITIONS", 2, "p1", "p2",
        "PREFER_STATES", 2, "render", "letter",
        "PREFER_WINDOW_MS", 15_000
      ],
      Number.MAX_SAFE_INTEGER,
      true,
      v0218Caps
    );
    expect(built.opcode).toBe(OPCODES.flowClaimDue);
    expect(built.flags).toBe(FLAG_CUSTOM_PAYLOAD);
    const expected = Buffer.concat([
      compactClaimHead(),
      Buffer.from([COMPACT_CLAIM_PREFERENCE | COMPACT_CLAIM_STATE_PREFERENCE | 1]),
      bin("ANY"),
      i64(15_000),
      u32(2),
      bin("p1", "p2"),
      u32(2),
      bin("render", "letter")
    ]);
    expect(built.payload).toEqual(expected);
  });

  it("encodes compact FLOW.COMPLETE_AND_CLAIM (0x025C) and FLOW.PUSH.SUBSCRIBE (0x025D) with preferStates", () => {
    const claimWithStates: CommandArgument[] = [
      ...TEXT_CLAIM,
      "PREFER_STATES", 1, "render",
      "PREFER_WINDOW_MS", 5_000
    ];
    const fused = tryCompleteAndClaimCommand([COMPLETE, claimWithStates], Number.MAX_SAFE_INTEGER, v0218Caps);
    expect(fused?.opcode).toBe(OPCODES.flowCompleteAndClaim);
    expect(fused?.flags).toBe(FLAG_CUSTOM_PAYLOAD);
    expect((fused?.payload as Buffer).readUInt8(0)).toBe(COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST);

    const push = buildFlowPushSubscribeCommand(7n, 4, 2, claimWithStates, Number.MAX_SAFE_INTEGER, v0218Caps);
    expect(push.opcode).toBe(OPCODES.flowPushSubscribe);
    expect(push.flags).toBe(FLAG_CUSTOM_PAYLOAD);
    const pushBuf = push.payload as Buffer;
    expect(pushBuf.readUInt8(0)).toBe(COMPACT_FLOW_PUSH_SUBSCRIBE_REQUEST);
    expect(pushBuf.readUInt8(17)).toBe(COMPACT_FLOW_CLAIM_DUE_REQUEST);
    // Embedded compact claim matches standalone compact claim byte-for-byte.
    const standalone = buildProtocolCommand(claimWithStates, Number.MAX_SAFE_INTEGER, true, v0218Caps);
    expect(pushBuf.subarray(17)).toEqual(standalone.payload);
  });
});

describe("ADR-066 capability gating and HTTP older-server refusal", () => {
  it("refuses preferStates locally on an older server without claim_state_preference (never silently drops)", async () => {
    const received: TestRequest[] = [];
    const server = await startCountingServer((request) => {
      received.push(request);
      if (request.opcode === OPCODES.startup) {
        return {
          capabilities: {
            claim_preference: true,
            response_codecs: { compact_response_opcodes: { flow_push_batch_v1: [OPCODES.flowPushBatch] } }
          }
        };
      }
      return [];
    }, { fragmentResponses: false });
    const { port } = server.address() as AddressInfo;
    const adapter = await NativeAdapter.fromUrl(`ferric://127.0.0.1:${port}`);
    const client = new FerricStoreClient(adapter);

    try {
      await expect(
        client.claimJobs("t", { partitionKey: "ANY", preferStates: ["render"], worker: "w" })
      ).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);

      await expect(
        client.claimDue("t", { partitionKey: "ANY", preferStates: ["render"], worker: "w" })
      ).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);

      const fused = await client.completeJobsAndClaimJobs(
        [],
        "t",
        { jobOnly: true, partitionKey: "ANY", preferStates: ["render"], worker: "w" }
      );
      expect(fused.claimError?.message).toMatch(/needs ferricstore2 0\.2\.18 or newer/u);

      await expect(
        adapter.openFlowPushSubscription({
          claimCommand: [...TEXT_CLAIM, "PREFER_STATES", 1, "render"],
          initialCredits: 1,
          maxBatch: 1
        })
      ).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);

      // No claim or push request was ever sent over the wire.
      expect(received.filter((r) => r.opcode !== OPCODES.startup)).toHaveLength(0);
    } finally {
      await client.close();
    }
  });

  it("sends compact preferStates when server advertises claim_state_preference: true", async () => {
    const received: TestRequest[] = [];
    const server = await startCountingServer((request, socket) => {
      received.push(request);
      if (request.opcode === OPCODES.startup) {
        return {
          capabilities: {
            claim_preference: true,
            claim_state_preference: true,
            response_codecs: { compact_response_opcodes: { flow_claim_jobs_v1: [OPCODES.flowClaimDue] } }
          }
        };
      }
      if (request.opcode === OPCODES.flowClaimDue) {
        const body = Buffer.alloc(7);
        body.writeUInt16BE(0, 0);
        body.writeUInt8(COMPACT_FLOW_CLAIM_JOBS, 2);
        body.writeUInt32BE(0, 3);
        socket.write(responseFrameFromBody(request.opcode, request.laneId, request.requestId, body, FLAG_CUSTOM_PAYLOAD));
        return NO_RESPONSE;
      }
      return v010Startup();
    }, { fragmentResponses: false });
    const { port } = server.address() as AddressInfo;
    const adapter = await NativeAdapter.fromUrl(`ferric://127.0.0.1:${port}`);
    const client = new FerricStoreClient(adapter);

    try {
      const jobs = await client.claimJobs("t", { partitionKey: "ANY", preferStates: ["render"], worker: "w" });
      expect(jobs).toEqual([]);
      const claimReq = received.find((r) => r.opcode === OPCODES.flowClaimDue);
      expect(claimReq?.flags).toBe(FLAG_CUSTOM_PAYLOAD);
      expect((claimReq?.payload as Buffer).readUInt8(0)).toBe(COMPACT_FLOW_CLAIM_DUE_REQUEST);
    } finally {
      await client.close();
    }
  });

  it("maps HTTP/older-server prefer_states syntax refusal to the v0.2.18 error message", async () => {
    const executor = new FakeExecutor([
      new InvalidCommandError("ERR flow claim has no option prefer_states")
    ]);
    const client = new FerricStoreClient(executor);
    await expect(
      client.claimJobs("t", { partitionKey: "ANY", preferStates: ["render"], worker: "w" })
    ).rejects.toSatisfy((error: unknown) =>
      error instanceof FerricStoreError && error.message.includes("needs ferricstore2 0.2.18 or newer")
    );
  });
});

describe("ADR-066 high-level workers with static and dynamic preferStates", () => {
  it("passes dynamic preferStates from WorkflowWorker in a multi-state claim", async () => {
    const executor = new FakeExecutor([[], []]);
    const client = new FerricStoreClient(executor);
    let warm = ["render"];
    const worker = makeWorkflow(client).worker({
      partitionKey: "ANY",
      preferStates: () => warm
    });

    await worker.runOnce();
    warm = ["letter"];
    await worker.runOnce();

    expect(executor.calls[0]).toEqual(expect.arrayContaining(["PREFER_STATES", 1, "render"]));
    expect(executor.calls[1]).toEqual(expect.arrayContaining(["PREFER_STATES", 1, "letter"]));
  });

  it("passes preferStates from QueueWorker when matching its state", async () => {
    const executor = new FakeExecutor([[]]);
    const client = new FerricStoreClient(executor);
    const worker = new QueueClient(client).queue("t").worker({
      partitionKey: "ANY",
      preferStates: ["queued"]
    });
    await worker.runOnce(() => undefined);
    expect(executor.calls[0]).toEqual(expect.arrayContaining(["PREFER_STATES", 1, "queued"]));
  });

  it("rejects invalid preferStates on worker construction", () => {
    const client = new FerricStoreClient(new FakeExecutor());
    expect(() =>
      new QueueClient(client).queue("t").worker({ preferStates: ["running"] })
    ).toThrow(/running/u);
    expect(() =>
      makeWorkflow(client).worker({ preferStates: ["unknown-state"] })
    ).toThrow(/not in/u);
  });
});
