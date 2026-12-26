import type { AddressInfo } from "node:net";
import { Buffer } from "node:buffer";
import { describe, expect, it } from "vitest";
import {
  FerricStoreClient,
  NativeAdapter,
  QueueClient,
  WorkflowClient,
  complete,
  type ClaimDueOptions,
  type ClaimedItem,
  type ReclaimOptions,
  type WorkerConfig
} from "../src/index.js";
import type { CommandArgument } from "../src/internal.js";
import { prepareNativeCommand } from "../src/native-command-preparation.js";
import { NativeConnectionCapabilities } from "../src/native-connection-capabilities.js";
import { executeNativeFusedPipeline } from "../src/native-pipeline-execution.js";
import {
  COMPACT_FLOW_CLAIM_DUE_REQUEST,
  COMPACT_FLOW_CLAIM_JOBS,
  COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST,
  FLAG_CUSTOM_PAYLOAD,
  OPCODES,
  buildFlowPushSubscribeCommand,
  buildProtocolCommand,
  tryCompleteAndClaimCommand,
  type ProtocolCommand
} from "../src/protocol.js";
import { flowRoutingData } from "../src/topology-routing.js";
import {
  NO_RESPONSE,
  responseFrameFromBody,
  startCountingServer,
  type TestRequest,
  v010Startup
} from "./adapter-test-support.js";
import { FakeExecutor } from "./fake-executor.js";

const PREFER = { preferPartitions: ["warm", "next"], preferWindowMs: 5_000 };
const PREFERENCE = ["PREFER_PARTITIONS", 2, "warm", "next", "PREFER_WINDOW_MS", 5_000];
const CLAIM = { partitionKey: "ANY", worker: "w" };

/** What a claim said it prefers, in the text form. */
function preference(call: readonly CommandArgument[] | undefined): unknown[] {
  const start = call?.indexOf("PREFER_PARTITIONS") ?? -1;
  if (call == null || start < 0) return [];
  const end = start + 2 + Number(call[start + 1]);
  return call.slice(start, call[end] === "PREFER_WINDOW_MS" ? end + 2 : end);
}

function job(id = "a", partitionKey = "ANY"): ClaimedItem {
  return { fencingToken: 1, id, leaseToken: Buffer.from("lease"), partitionKey, state: "running" };
}

function recording(responses: unknown[] = [[]]): { client: FerricStoreClient; executor: FakeExecutor } {
  const executor = new FakeExecutor(responses);
  return { client: new FerricStoreClient(executor), executor };
}

describe("a claim that prefers partitions", () => {
  it.each<[string, (client: FerricStoreClient) => Promise<unknown>, unknown[]?]>([
    ["claimDue", async (client) => await client.claimDue("t", { ...CLAIM, ...PREFER })],
    ["claimDue of jobs", async (client) => await client.claimDue("t", { ...CLAIM, ...PREFER, jobOnly: true })],
    ["claimJobs", async (client) => await client.claimJobs("t", { ...CLAIM, ...PREFER })],
    ["reclaim", async (client) => await client.reclaim("t", { ...CLAIM, ...PREFER })],
    ["completeJobsAndClaimJobs of none", async (client) =>
      await client.completeJobsAndClaimJobs([], "t", { ...CLAIM, ...PREFER, jobOnly: true })],
    ["completeJobsAndClaimJobs", async (client) =>
      await client.completeJobsAndClaimJobs([job()], "t", { ...CLAIM, ...PREFER, jobOnly: true }), ["OK", []]]
  ])("%s names what it prefers", async (_name, claim, responses) => {
    const { client, executor } = recording(responses);
    await claim(client);
    expect(preference(executor.calls.at(-1))).toEqual(PREFERENCE);
  });

  it("is the claim it was when it prefers nothing", async () => {
    const { client, executor } = recording([[], [], [], []]);
    await client.claimJobs("t", CLAIM);
    await client.claimJobs("t", { ...CLAIM, preferPartitions: [] });
    await client.claimJobs("t", { ...CLAIM, preferPartitions: [], preferWindowMs: 5_000 });
    expect(executor.calls[1]).toEqual(executor.calls[0]);
    expect(executor.calls[2]).toEqual(executor.calls[0]);
    await client.claimJobs("t", { ...CLAIM, preferPartitions: ["warm"] });
    expect(preference(executor.calls[3])).toEqual(["PREFER_PARTITIONS", 1, "warm"]);
  });

  it("keeps the list it was given while the completion is on its way", async () => {
    const preferPartitions = ["warm"];
    const { client, executor } = recording(["OK", []]);
    // Jobs of two partitions cannot share one request with the claim.
    const result = client.completeJobsAndClaimJobs(
      [job("a", "p"), job("b", "q")], "t", { jobOnly: true, partitionKeys: ["p", "warm"], preferPartitions, worker: "w" }
    );
    preferPartitions[0] = "other";
    await result;
    expect(preference(executor.calls.at(-1))).toEqual(["PREFER_PARTITIONS", 1, "warm"]);
  });

  it.each<[string, Record<string, unknown>]>([
    ["a string", { preferPartitions: "warm" }],
    ["an empty name", { preferPartitions: [""] }],
    ["a number", { preferPartitions: [7] }],
    ["a hole", { preferPartitions: new Array<string>(1) }],
    ["a window of zero", { ...PREFER, preferWindowMs: 0 }],
    ["a fraction", { ...PREFER, preferWindowMs: 1.5 }],
    ["a window alone", { preferWindowMs: 5_000 }]
  ])("refuses %s", async (_name, options) => {
    const { client, executor } = recording();
    const claim = { ...CLAIM, ...options } as ClaimDueOptions;
    await expect(client.claimJobs("t", claim)).rejects.toThrow(/prefer(Partitions|WindowMs)/u);
    await expect(client.reclaim("t", claim as ReclaimOptions)).rejects.toThrow(/prefer(Partitions|WindowMs)/u);
    expect(() => new QueueClient(client).queue("t").worker(options as WorkerConfig)).toThrow(/prefer/u);
    expect(() => workflow(client).worker(options as WorkerConfig)).toThrow(/prefer/u);
    expect(executor.calls).toEqual([]);
  });
});

const TEXT_CLAIM: CommandArgument[] = [
  "FLOW.CLAIM_DUE", "t", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 10, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
];
const COMPLETE: CommandArgument[] = [
  "FLOW.COMPLETE_MANY", "ANY", "NOW", 1, "RETURN", "OK_ON_SUCCESS", "ITEMS", "a", "lease", 1
];

function bin(...names: string[]): Buffer {
  return Buffer.concat(names.flatMap((name) => [u32(name.length), Buffer.from(name)]));
}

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

/** A compact claim's body up to its partition mode, then what follows. */
function compactClaim(mode: number, ...rest: Buffer[]): Buffer {
  const plain = buildProtocolCommand(TEXT_CLAIM).payload as Buffer;
  const head = plain.subarray(0, plain.byteLength - 1 - bin("ANY").byteLength);
  return Buffer.concat([head, Buffer.from([mode]), ...rest]);
}

describe("a preference on the native protocol", () => {
  it("goes out as a map an older server can refuse by name", () => {
    for (const command of ["FLOW.CLAIM_DUE", "FLOW.RECLAIM"]) {
      const built = buildProtocolCommand([command, ...TEXT_CLAIM.slice(1), ...PREFERENCE] as CommandArgument[]);
      expect(built.opcode).toBe(command === "FLOW.RECLAIM" ? OPCODES.flowReclaim : OPCODES.flowClaimDue);
      expect(built.flags).toBeUndefined();
      expect(built.payload).toMatchObject({
        partition_key: "ANY", prefer_partitions: ["warm", "next"], prefer_window_ms: 5_000
      });
    }
  });

  it("does not move a claim to another node", () => {
    const claim: CommandArgument[] = ["FLOW.CLAIM_DUE", "t", "WORKER", "w", "PARTITIONS", 1, "p", "RETURN", "JOBS_COMPACT"];
    const plain = flowRoutingData("FLOW.CLAIM_DUE", claim);
    expect(plain?.key).toBeDefined();
    expect(flowRoutingData("FLOW.CLAIM_DUE", [...claim, "PREFER_PARTITIONS", 1, "q"])?.key).toEqual(plain?.key);
    expect(flowRoutingData("FLOW.CLAIM_DUE", [
      "FLOW.CLAIM_DUE", "t", "WORKER", "w", "PREFER_PARTITIONS", 1, "PARTITION", "PARTITIONS", 1, "p", "RETURN", "JOBS_COMPACT"
    ])?.key).toEqual(plain?.key);
  });

  it("does not take the name of a partition for an option", () => {
    const claim = [...TEXT_CLAIM, "PREFER_PARTITIONS", 1, "BLOCK", "PREFER_WINDOW_MS", 7] as CommandArgument[];
    expect(buildProtocolCommand(claim).payload).toMatchObject({ prefer_partitions: ["BLOCK"], prefer_window_ms: 7 });
  });

  it("is fused with a completion only where the server can prefer", async () => {
    const sent: ProtocolCommand[] = [];
    const host = {
      executeCommandArgs: async (): Promise<unknown> => undefined,
      executeCommandOnLane: async (): Promise<unknown> => undefined,
      executeProtocolCommand: async (command: ProtocolCommand): Promise<unknown> => {
        sent.push(command);
        return [["ok", "OK"], ["ok", []]];
      }
    };
    const fuse = async (claim: CommandArgument[], claimPreference: boolean): Promise<ProtocolCommand | undefined> => {
      await executeNativeFusedPipeline(
        host, [COMPLETE, claim], 1, {}, 100, 1 << 20, true, true, true, claimPreference
      );
      return sent.at(-1);
    };

    const finish = buildProtocolCommand(COMPLETE).payload as Buffer;
    const names = Buffer.concat([u32(2), bin("warm", "next")]);
    const tag = Buffer.from([COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST]);

    const fused = await fuse([...TEXT_CLAIM, ...PREFERENCE] as CommandArgument[], true);
    expect(fused).toMatchObject({
      compactClaimMode: "base", flags: FLAG_CUSTOM_PAYLOAD, opcode: OPCODES.flowCompleteAndClaim
    });
    expect(fused?.payload).toEqual(Buffer.concat([tag, finish, compactClaim(0x81, bin("ANY"), i64(5_000), names)]));

    const defaultWindow = await fuse([...TEXT_CLAIM, ...PREFERENCE.slice(0, 4)] as CommandArgument[], true);
    expect(defaultWindow?.payload).toEqual(Buffer.concat([tag, finish, compactClaim(0x81, bin("ANY"), i64(-1), names)]));

    const list = TEXT_CLAIM.flatMap((part) => part === "PARTITION" ? ["PARTITIONS", 2, "warm"] : part === "ANY" ? ["next"] : [part]);
    const ofList = await fuse([...list, ...PREFERENCE] as CommandArgument[], true);
    expect(ofList?.payload).toEqual(Buffer.concat([tag, finish, compactClaim(0x82, names, i64(5_000), names)]));

    const plain = await fuse(TEXT_CLAIM, false);
    expect(plain?.payload).toEqual(Buffer.concat([tag, finish, compactClaim(0x01, bin("ANY"))]));

    // Without it the claim stays a map, which such a server refuses by name.
    const older = await fuse([...TEXT_CLAIM, ...PREFERENCE] as CommandArgument[], false);
    expect(older?.opcode).toBe(OPCODES.pipeline);
    expect(JSON.stringify(older?.payload)).toContain("prefer_partitions");
  });

  it("is pushed only where the server can prefer", () => {
    const claim = [...TEXT_CLAIM, ...PREFERENCE] as CommandArgument[];
    const pushed = buildFlowPushSubscribeCommand(1n, 1, 1, claim, 1 << 20, true).payload as Buffer;
    expect(pushed.subarray(17)).toEqual(
      compactClaim(0x81, bin("ANY"), i64(5_000), u32(2), bin("warm", "next"))
    );
    expect(() => buildFlowPushSubscribeCommand(1n, 1, 1, claim, 1 << 20, false))
      .toThrow(/does not support PREFER_PARTITIONS.*0\.2\.12/u);
  });

  it("asks the handshake whether the server can prefer", () => {
    const capabilities = new NativeConnectionCapabilities(1 << 20);
    const startup = v010Startup();
    capabilities.apply(startup);
    expect(capabilities.claimPreference).toBe(false);
    (startup.capabilities as Record<string, unknown>).claim_preference = true;
    capabilities.apply(startup);
    expect(capabilities.claimPreference).toBe(true);
  });

  it("encodes standalone preferred FLOW.CLAIM_DUE compactly when claimPreference is enabled and as a map otherwise", () => {
    const claim = [...TEXT_CLAIM, ...PREFERENCE] as CommandArgument[];
    const expectedCompact = compactClaim(0x81, bin("ANY"), i64(5_000), u32(2), bin("warm", "next"));

    const compact = buildProtocolCommand(claim, 1 << 20, true, true);
    expect(compact).toMatchObject({
      compactClaimMode: "base",
      flags: FLAG_CUSTOM_PAYLOAD,
      opcode: OPCODES.flowClaimDue
    });
    expect(compact.payload).toEqual(expectedCompact);
    expect((compact.payload as Buffer).readUInt8(0)).toBe(COMPACT_FLOW_CLAIM_DUE_REQUEST);

    const preparedCompact = prepareNativeCommand(claim, 1 << 20, true);
    expect(preparedCompact.flags).toBe(FLAG_CUSTOM_PAYLOAD);
    expect(preparedCompact.payload).toEqual(expectedCompact);

    const fallback = buildProtocolCommand(claim, 1 << 20, true, false);
    expect(fallback.flags).toBeUndefined();
    expect(fallback.opcode).toBe(OPCODES.flowClaimDue);
    expect(fallback.payload).toMatchObject({
      partition_key: "ANY",
      prefer_partitions: ["warm", "next"],
      prefer_window_ms: 5_000
    });

    const preparedFallback = prepareNativeCommand(claim, 1 << 20, false);
    expect(preparedFallback.flags).toBeUndefined();
    expect(preparedFallback.payload).toEqual(fallback.payload);

    // UTF-8 multi-byte partition names encode exact byte lengths without throwaway buffers.
    const utf8Claim = [...TEXT_CLAIM, "PREFER_PARTITIONS", 1, "eu-α-🔥", "PREFER_WINDOW_MS", 1] as CommandArgument[];
    const utf8Compact = buildProtocolCommand(utf8Claim, 1 << 20, true, true);
    expect(utf8Compact.flags).toBe(FLAG_CUSTOM_PAYLOAD);
    expect(utf8Compact.payload).toEqual(
      compactClaim(0x81, bin("ANY"), i64(1), u32(1), u32(Buffer.byteLength("eu-α-🔥")), Buffer.from("eu-α-🔥"))
    );
  });

  it("never encodes negative, zero, or oversized PREFER_WINDOW_MS into compact 0x91", () => {
    for (const invalidWindow of [-5, -1, 0, 4_294_967_296]) {
      const claim = [
        ...TEXT_CLAIM, "PREFER_PARTITIONS", 1, "warm", "PREFER_WINDOW_MS", invalidWindow
      ] as CommandArgument[];
      const standalone = buildProtocolCommand(claim, 1 << 20, true, true);
      expect(standalone.flags).toBeUndefined();
      expect(standalone.opcode).toBe(OPCODES.flowClaimDue);
      expect(standalone.payload).toMatchObject({
        prefer_partitions: ["warm"],
        prefer_window_ms: invalidWindow
      });
      expect(tryCompleteAndClaimCommand([COMPLETE, claim], 1 << 20, true)).toBeUndefined();
      expect(() => buildFlowPushSubscribeCommand(1n, 1, 1, claim, 1 << 20, true)).toThrow(
        /compact FLOW\.CLAIM_DUE/u
      );
    }

    const maxValid = buildProtocolCommand(
      [...TEXT_CLAIM, "PREFER_PARTITIONS", 1, "warm", "PREFER_WINDOW_MS", 4_294_967_295],
      1 << 20,
      true,
      true
    );
    expect(maxValid.flags).toBe(FLAG_CUSTOM_PAYLOAD);
    expect(maxValid.payload).toEqual(
      compactClaim(0x81, bin("ANY"), i64(4_294_967_295), u32(1), bin("warm"))
    );
  });

  it("uses compact 0x91 and flow_claim_jobs_v1 on NativeAdapter when server advertises claim_preference", async () => {
    const runWithCapability = async (claimPreference: boolean): Promise<{
      readonly items: ClaimedItem[];
      readonly request: TestRequest | undefined;
    }> => {
      let captured: TestRequest | undefined;
      const server = await startCountingServer((request, socket) => {
        if (request.opcode === OPCODES.startup) {
          return {
            capabilities: {
              claim_preference: claimPreference,
              response_codecs: {
                compact_response_opcodes: { flow_claim_jobs_v1: [OPCODES.flowClaimDue] }
              }
            }
          };
        }
        if (request.opcode === OPCODES.flowClaimDue) {
          captured = request;
          if ((request.flags & FLAG_CUSTOM_PAYLOAD) !== 0) {
            const body = Buffer.concat([
              Buffer.from([0, 0, COMPACT_FLOW_CLAIM_JOBS]),
              u32(1),
              bin("job-1"),
              bin("warm"),
              bin("lease-1"),
              i64(7),
              bin("queued")
            ]);
            socket.write(
              responseFrameFromBody(request.opcode, request.laneId, request.requestId, body, FLAG_CUSTOM_PAYLOAD)
            );
            return NO_RESPONSE;
          }
          return [["job-1", "warm", Buffer.from("lease-1"), 7, "queued"]];
        }
        return "OK";
      }, { fragmentResponses: false });

      const port = (server.address() as AddressInfo).port;
      const adapter = await NativeAdapter.fromUrl(`ferric://127.0.0.1:${port}`);
      try {
        const client = new FerricStoreClient(adapter);
        const items = await client.claimJobs("t", { ...CLAIM, ...PREFER, limit: 10, state: "queued" });
        return { items, request: captured };
      } finally {
        await adapter.close();
      }
    };

    const modern = await runWithCapability(true);
    expect(modern.request?.flags).toBe(FLAG_CUSTOM_PAYLOAD);
    expect(Buffer.isBuffer(modern.request?.payload)).toBe(true);
    expect((modern.request?.payload as Buffer).readUInt8(0)).toBe(COMPACT_FLOW_CLAIM_DUE_REQUEST);
    expect(modern.items).toHaveLength(1);
    expect(modern.items[0]).toMatchObject({ fencingToken: 7, id: "job-1", partitionKey: "warm" });

    const legacy = await runWithCapability(false);
    expect(legacy.request?.flags).toBe(0);
    expect(Buffer.isBuffer(legacy.request?.payload)).toBe(false);
    expect(legacy.request?.payload).toMatchObject({
      prefer_partitions: [Buffer.from("warm"), Buffer.from("next")],
      prefer_window_ms: 5_000
    });
    expect(legacy.items).toHaveLength(1);
  });
});

/** Answers claims with the queued batches and writes down what each one preferred. */
class ClaimLog extends FakeExecutor {
  readonly claims: CommandArgument[][] = [];

  constructor(private readonly batches: ClaimedItem[][] = []) {
    super();
  }

  override async executeCommandArgs(args: readonly CommandArgument[]): Promise<unknown> {
    if (args[0] !== "FLOW.CLAIM_DUE") return Buffer.from("OK");
    this.claims.push([...args]);
    return (this.batches.shift() ?? []).map((item) => [item.id, item.partitionKey, item.leaseToken, item.fencingToken]);
  }

  preferred(): unknown[][] {
    return this.claims.map((claim) => preference(claim));
  }
}

function workflow(client: FerricStoreClient): ReturnType<WorkflowClient["workflow"]> {
  const flow = new WorkflowClient(client).workflow({ initialState: "one", type: "t" });
  flow.state("one", () => complete());
  flow.state("two", () => complete());
  return flow;
}

const QUIET = { claimPayload: false, leaseRenewal: false } as const;

/** What a worker holds, changing from claim to claim. */
function loadedModels(): () => string[] {
  const held = [["a"], ["b", "a"], []];
  return () => held.shift() ?? ["c"];
}

const ASKED_EACH_TIME = [
  ["PREFER_PARTITIONS", 1, "a", "PREFER_WINDOW_MS", 5_000],
  ["PREFER_PARTITIONS", 2, "b", "a", "PREFER_WINDOW_MS", 5_000],
  [],
  ["PREFER_PARTITIONS", 1, "c", "PREFER_WINDOW_MS", 5_000]
];

describe("a worker that prefers partitions", () => {
  it.each(["per job", "per batch"])("asks what it prefers before each claim, %s", async (mode) => {
    const log = new ClaimLog();
    const worker = new QueueClient(new FerricStoreClient(log)).queue("t").worker({
      ...QUIET, partitionKey: "ANY", preferPartitions: loadedModels(), preferWindowMs: 5_000
    });
    for (let claim = 0; claim < 4; claim += 1) {
      if (mode === "per job") await worker.runOnce(() => undefined);
      else await worker.runBatchOnce(() => undefined);
    }
    expect(log.preferred()).toEqual(ASKED_EACH_TIME);
  });

  it("prefers in the claims that refill it", async () => {
    const stop = new AbortController();
    const log = new ClaimLog([[job("a")], [job("b")], [job("c")]]);
    const worker = new QueueClient(new FerricStoreClient(log)).queue("t").worker({
      ...QUIET, concurrency: 1, partitionKey: "ANY", preferPartitions: loadedModels(), preferWindowMs: 5_000, signal: stop.signal
    });
    await worker.run((item) => {
      if (item.id === "c") stop.abort();
    });
    expect(log.pipelineCalls.length).toBeGreaterThan(0);
    expect(log.preferred().slice(0, 3)).toEqual(ASKED_EACH_TIME.slice(0, 3));
  });

  it("claims from all its partitions and keeps the list it was given", async () => {
    const log = new ClaimLog();
    const preferPartitions = ["q"];
    const worker = new QueueClient(new FerricStoreClient(log)).queue("t").worker({
      ...QUIET, partitionKeys: ["p", "q"], preferPartitions
    });
    preferPartitions[0] = "p";
    await worker.runOnce(() => undefined);
    expect(preference(log.claims[0])).toEqual(["PREFER_PARTITIONS", 1, "q"]);
    expect(log.claims[0]).toEqual(expect.arrayContaining(["PARTITIONS", 2, "p", "q"]));
  });

  it.each([{ partitionKeys: ["a", "b", "c"] }, { partitionKey: "ANY" }])(
    "prefers only among the partitions of a narrower claim: %o",
    async (scope) => {
      const log = new ClaimLog();
      const worker = new QueueClient(new FerricStoreClient(log)).queue("t").worker({
        ...QUIET, ...scope, preferPartitions: ["c", "a"]
      });
      for (const keys of [["a", "b"], ["b", "c"], ["a"], ["b"]]) {
        await worker.runBatchOnceForPartitionKeys(() => undefined, keys);
      }
      expect(log.preferred()).toEqual([
        ["PREFER_PARTITIONS", 1, "a"], ["PREFER_PARTITIONS", 1, "c"], ["PREFER_PARTITIONS", 1, "a"], []
      ]);
    }
  );

  it("asks before each claim of a workflow too", async () => {
    const log = new ClaimLog();
    const worker = workflow(new FerricStoreClient(log)).worker({
      leaseRenewal: false, partitionKey: "ANY", preferPartitions: loadedModels(), preferWindowMs: 5_000
    });
    await worker.runOnce();
    await worker.runOnce();
    expect(log.preferred()).toEqual(ASKED_EACH_TIME);
  });

  it.each<[string, () => readonly string[], RegExp]>([
    ["throws an error", () => {
      throw new Error("preference provider failed");
    }, /preference provider failed/u],
    ["returns an empty partition name", () => [""], /preferPartitions/u],
    ["returns a non-array value", () => "warm" as unknown as readonly string[], /preferPartitions/u]
  ])(
    "still completes already-finished jobs when dynamic preferPartitions %s during refill",
    async (_label, badPreference, expectedError) => {
      const completed: string[] = [];
      let claimCalls = 0;
      let preferenceCalls = 0;
      const executor = new FakeExecutor();
      executor.executeCommandArgs = async (args: readonly CommandArgument[]): Promise<unknown> => {
        if (args[0] === "FLOW.CLAIM_DUE") {
          claimCalls += 1;
          return claimCalls === 1
            ? [
                ["a", "ANY", Buffer.from("lease-a"), 1],
                ["b", "ANY", Buffer.from("lease-b"), 1]
              ]
            : [];
        }
        if (args[0] === "FLOW.COMPLETE_MANY") {
          const raw = args.slice(args.indexOf("ITEMS") + 1);
          const width = args[1] === "MIXED" ? 4 : 3;
          for (let index = 0; index < raw.length; index += width) {
            const id = raw[index];
            completed.push(Buffer.isBuffer(id) ? id.toString("utf8") : typeof id === "string" ? id : "");
          }
          return Buffer.from("OK");
        }
        return Buffer.from("OK");
      };

      const worker = new QueueClient(new FerricStoreClient(executor)).queue("t").worker({
        ...QUIET,
        batchSize: 2,
        concurrency: 2,
        partitionKey: "ANY",
        preferPartitions: () => {
          preferenceCalls += 1;
          if (preferenceCalls === 1) return ["warm"];
          return badPreference();
        },
        refillStrategy: "continuous"
      });

      await expect(worker.run(() => undefined)).rejects.toThrow(expectedError);
      expect(completed.sort()).toEqual(["a", "b"]);
      expect(claimCalls).toBe(1);
    }
  );
});
