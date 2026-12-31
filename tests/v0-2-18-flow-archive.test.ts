import type { AddressInfo } from "node:net";
import { Buffer } from "node:buffer";
import { describe, expect, it } from "vitest";
import {
  ArchiveError,
  FerricStoreClient,
  FlowAlreadyExistsError,
  FlowNotFoundError,
  JsonCodec,
  OverloadedError,
  RequestTimeoutError,
  TopologyNativeAdapterPool,
  classifyServerError
} from "../src/index.js";
import type { CommandExecutor } from "../src/adapters.js";
import { isCasMutation } from "../src/command-retry-policy.js";
import { OPCODES, buildProtocolCommand } from "../src/protocol.js";
import { getCommandTimeoutOverride } from "../src/server-response-timeout.js";
import {
  NO_RESPONSE,
  startCountingServer,
  type TestRequest
} from "./adapter-test-support.js";
import { FakeExecutor } from "./fake-executor.js";

function archivedRecordPayload(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    archive: {
      class: Buffer.from("audit"),
      pack: Buffer.from("01a2c9ff-03c6-7d45-8cef-054731c16be8"),
      unreadable: []
    },
    fencing_token: 3,
    id: Buffer.from("invoice-7"),
    partition_key: Buffer.from("acme"),
    payload: Buffer.from(JSON.stringify({ books: 3 })),
    result: Buffer.from(JSON.stringify({ paid: true })),
    state: Buffer.from("completed"),
    type: Buffer.from("invoice"),
    values: { receipt: Buffer.from(JSON.stringify({ number: "R-1" })) },
    version: 3,
    ...overrides
  };
}

function policyPayload(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    archive: null,
    generation: 1,
    governance: null,
    indexed_attributes: [],
    indexed_state_meta: null,
    max_active_ms: null,
    retention: { history_max_events: 100_000, ttl_ms: 604_800_000 },
    retry: {
      backoff: { base_ms: 1_000, jitter_pct: 20, kind: "exponential", max_ms: 30_000 },
      exhausted_to: "failed",
      max_retries: 3
    },
    states: {},
    type: Buffer.from("invoice"),
    version: null,
    ...overrides
  };
}

describe("ADR-068 policy archive validation, encoding, decoding, and capability gating", () => {
  it("validates policy archive names and rejects invalid values and state-level archive", async () => {
    const executor = new FakeExecutor([
      policyPayload({ archive: Buffer.from("audit-1"), generation: 1 }),
      policyPayload({ archive: null, generation: 2 }),
      policyPayload({ archive: Buffer.from("audit-1"), generation: 1 })
    ]);
    const client = new FerricStoreClient(executor);

    const setRes = await client.installPolicy("invoice", { archive: "audit-1" });
    expect(setRes.archive).toBe("audit-1");
    expect(executor.calls[0]).toEqual(["FLOW.POLICY.SET", "invoice", "ARCHIVE", "audit-1"]);
    expect(buildProtocolCommand(executor.calls[0] ?? [])).toMatchObject({
      opcode: OPCODES.flowPolicySet,
      payload: { archive: "audit-1", type: "invoice" }
    });

    const clearRes = await client.installPolicy("invoice", { archive: null });
    expect(clearRes.archive).toBeNull();
    expect(executor.calls[1]).toEqual(["FLOW.POLICY.SET", "invoice", "ARCHIVE", "NONE"]);
    expect(buildProtocolCommand(executor.calls[1] ?? [])).toMatchObject({
      opcode: OPCODES.flowPolicySet,
      payload: { archive: null, type: "invoice" }
    });

    const fetched = await client.policyGet("invoice");
    expect(fetched.archive).toBe("audit-1");

    for (const bad of ["", "none", "NONE", "Audit", "audit_1", "a".repeat(33)]) {
      await expect(client.installPolicy("invoice", { archive: bad })).rejects.toThrow(/policy archive/u);
    }
    await expect(
      client.installPolicy("invoice", {
        states: { queued: { archive: "audit" } as unknown as Record<string, unknown> }
      })
    ).rejects.toThrow(/type only/u);
  });

  it("gates all 5 archive commands and FLOW.POLICY.SET ARCHIVE on flow_archive (not schemas)", async () => {
    const received: TestRequest[] = [];
    const server = await startCountingServer((request) => {
      received.push(request);
      if (request.opcode === OPCODES.startup) {
        return {
          capabilities: {
            schemas: { "FLOW.POLICY.SET": { fields: ["type", "retry"] } }
          }
        };
      }
      if (request.opcode === OPCODES.flowPolicySet) {
        return policyPayload({ generation: 1 });
      }
      return "OK";
    }, { fragmentResponses: false });
    const { port } = server.address() as AddressInfo;
    const client = await FerricStoreClient.fromUrl(`ferric://127.0.0.1:${port}`, { reconnect: false });

    try {
      await expect(client.archiveStatus()).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);
      await expect(client.archiveGet("id-1")).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);
      await expect(client.archiveList("invoice")).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);
      await expect(client.archiveRestore("id-1")).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);
      await expect(client.archiveErase("id-1")).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);
      await expect(client.installPolicy("invoice", { archive: "audit" })).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);
      await expect(client.installPolicy("invoice", { archive: null })).rejects.toThrow(/needs ferricstore2 0\.2\.18 or newer/u);
      expect(received.filter((r) => r.opcode !== OPCODES.startup)).toHaveLength(0);

      // Policy without archive still works on older servers.
      const res = await client.installPolicy("invoice", { maxReleases: 50 });
      expect(res.generation).toBe(1);
    } finally {
      await client.close();
    }
  });

  it("allows FLOW.POLICY.SET ARCHIVE when flow_archive: true even though schemas omits archive", async () => {
    const server = await startCountingServer((request) => {
      if (request.opcode === OPCODES.startup) {
        return {
          capabilities: {
            flow_archive: true,
            schemas: { "FLOW.POLICY.SET": { fields: ["type", "retry"] } }
          }
        };
      }
      if (request.opcode === OPCODES.flowPolicySet) {
        return policyPayload({ archive: "audit", generation: 1 });
      }
      return "OK";
    }, { fragmentResponses: false });
    const { port } = server.address() as AddressInfo;
    const client = await FerricStoreClient.fromUrl(`ferric://127.0.0.1:${port}`, { reconnect: false });
    try {
      const policy = await client.installPolicy("invoice", { archive: "audit" });
      expect(policy.archive).toBe("audit");
    } finally {
      await client.close();
    }
  });
});

describe("ADR-068 archive methods, iterator deduplication, error classification, and timeouts", () => {
  it("builds opcodes 0x0266..0x026A and decodes status, get (with codec), list, restore, erase", async () => {
    const executor = new FakeExecutor([
      {
        classes: [{
          begun: 0,
          bytes: 120,
          class: Buffer.from("audit"),
          finished_from_ms: 1000,
          finished_to_ms: 2000,
          flows: 2,
          packs: 1,
          raw_bytes: 500,
          unreadable: 0,
          waiting: 0,
          waiting_bytes: 0,
          waiting_since_ms: null
        }],
        configured: true,
        last_error: null,
        last_error_at_ms: null,
        objects: [Buffer.from("packs/audit/p1.pack"), Buffer.from("packs/audit/p1.idx")]
      },
      archivedRecordPayload({ history: [["1000-1", { event: "completed" }]] }),
      null,
      archivedRecordPayload(),
      { flows: 1, node: Buffer.from("finished"), packs: 1 }
    ]);
    const client = new FerricStoreClient(executor, { codec: new JsonCodec() });

    const status = await client.archiveStatus({ objects: true });
    expect(status.configured).toBe(true);
    expect(status.objects).toEqual(["packs/audit/p1.pack", "packs/audit/p1.idx"]);
    expect(status.classes[0]?.archiveClass).toBe("audit");
    expect(status.classes[0]?.class).toBe("audit");

    const found = await client.archiveGet("invoice-7", { history: 5, maxBytes: 4096, partitionKey: "acme" });
    expect(found?.payload).toEqual({ books: 3 });
    expect(found?.result).toEqual({ paid: true });
    expect(found?.values).toEqual({ receipt: { number: "R-1" } });
    expect(found?.archive).toEqual({
      archiveClass: "audit",
      class: "audit",
      pack: "01a2c9ff-03c6-7d45-8cef-054731c16be8",
      unreadable: []
    });
    expect(found?.history).toHaveLength(1);

    const missing = await client.archiveGet("missing-id");
    expect(missing).toBeNull();

    const restored = await client.archiveRestore("invoice-7", { partitionKey: "acme", retentionTtlMs: 86_400_000 });
    expect(restored.payload).toEqual({ books: 3 });
    expect(restored.archive.pack).toBe("01a2c9ff-03c6-7d45-8cef-054731c16be8");

    const erased = await client.archiveErase("invoice-7", { fromMs: 100, partitionKey: "acme", toMs: 200 });
    expect(erased).toEqual({ flows: 1, node: "finished", packs: 1 });

    expect(buildProtocolCommand(executor.calls[0] ?? [])).toMatchObject({
      opcode: OPCODES.flowArchiveStatus,
      payload: { objects: true }
    });
    expect(buildProtocolCommand(executor.calls[1] ?? [])).toMatchObject({
      opcode: OPCODES.flowArchiveGet,
      payload: { history: 5, id: "invoice-7", max_bytes: 4096, partition_key: "acme" }
    });
    expect(buildProtocolCommand(executor.calls[3] ?? [])).toMatchObject({
      opcode: OPCODES.flowArchiveRestore,
      payload: { id: "invoice-7", partition_key: "acme", retention_ttl_ms: 86_400_000 }
    });
    const eraseProto = buildProtocolCommand(executor.calls[4] ?? []);
    expect(eraseProto).toMatchObject({
      minTimeoutMs: 60_000,
      opcode: OPCODES.flowArchiveErase,
      payload: { from_ms: 100, id: "invoice-7", partition_key: "acme", to_ms: 200 }
    });
  });

  it("never converts archiveGet errors to null and never falls back from get() to archive", async () => {
    const executor = new FakeExecutor([
      new ArchiveError("ERR the archive cannot be read now: bucket unreachable", { reason: "store_unavailable" }),
      null
    ]);
    const client = new FerricStoreClient(executor);

    await expect(client.archiveGet("invoice-7")).rejects.toBeInstanceOf(ArchiveError);

    const live = await client.get("invoice-7");
    expect(live).toBeUndefined();
    expect(executor.calls).toHaveLength(2);
    expect(executor.calls[1]?.[0]).toBe("FLOW.GET");
  });

  it("iterateArchiveList pages across empty pages with non-null cursor and deduplicates (partitionKey, id, version)", async () => {
    const summary = (id: string, partitionKey: string, version: number, pack: string): Record<string, unknown> => ({
      class: "audit",
      created_at_ms: 1000,
      finished_at_ms: 2000,
      id,
      pack,
      partition_key: partitionKey,
      state: "completed",
      type: "invoice",
      version
    });
    const executor = new FakeExecutor([
      // Page 1: 1 item + cursor
      {
        cursor: "pack-1:1",
        flows: [summary("inv-1", "acme", 3, "pack-1")],
        unreadable: []
      },
      // Page 2: EMPTY flows, but non-null cursor (scanned 64 packs with no matches!)
      {
        cursor: "pack-65:0",
        flows: [],
        unreadable: []
      },
      // Page 3: duplicate (acme, inv-1, 3) plus new version (acme, inv-1, 4) and another partition (beta, inv-1, 3)
      {
        cursor: null,
        flows: [
          summary("inv-1", "acme", 3, "pack-2"),
          summary("inv-1", "acme", 4, "pack-2"),
          summary("inv-1", "beta", 3, "pack-2")
        ],
        unreadable: []
      }
    ]);
    const client = new FerricStoreClient(executor);

    const yielded = [];
    for await (const item of client.iterateArchiveList("invoice", { limit: 10 })) {
      yielded.push(`${item.partitionKey}:${item.id}:${item.version}`);
    }
    expect(yielded).toEqual(["acme:inv-1:3", "acme:inv-1:4", "beta:inv-1:3"]);
    expect(executor.calls).toHaveLength(3);
    expect(executor.calls[1]).toContain("pack-1:1");
    expect(executor.calls[2]).toContain("pack-65:0");
  });

  it("classifies archiveRestore and archiveErase server errors cleanly", () => {
    expect(classifyServerError("ERR flow already exists")).toBeInstanceOf(FlowAlreadyExistsError);
    expect(classifyServerError("ERR flow not found")).toBeInstanceOf(FlowNotFoundError);

    const busy = classifyServerError("ERR busy: too many archive reads");
    expect(busy).toBeInstanceOf(OverloadedError);
    expect(busy.retryable).toBe(true);

    const laterUnreadable = classifyServerError("ERR a later Flow of the id may be in a pack that cannot be read, p1");
    expect(laterUnreadable).toBeInstanceOf(ArchiveError);
    expect((laterUnreadable as ArchiveError).reason).toBe("later_run_unreadable");

    const laterDeleted = classifyServerError("ERR a later Flow of the id was in p1 and is deleted; TO says which one is meant");
    expect(laterDeleted).toBeInstanceOf(ArchiveError);
    expect((laterDeleted as ArchiveError).reason).toBe("later_run_deleted");

    const refConflict = classifyServerError("ERR the Flow refers to v1, which names another value by now");
    expect((refConflict as ArchiveError).reason).toBe("reference_conflict");

    const refUnreadable = classifyServerError("ERR the Flow refers to v1, which cannot be read here");
    expect((refUnreadable as ArchiveError).reason).toBe("reference_unreadable");

    const tooLarge = classifyServerError("ERR flow is too large: 40 MiB");
    expect((tooLarge as ArchiveError).reason).toBe("flow_too_large");

    const incomplete = classifyServerError("ERR not all is erased: pack-1: damaged");
    expect(incomplete).toBeInstanceOf(ArchiveError);
    expect((incomplete as ArchiveError).reason).toBe("erase_incomplete");
    expect(incomplete.retryable).toBe(false);

    const notConfigured = classifyServerError("ERR this node has no archive: start with --archive-url");
    expect((notConfigured as ArchiveError).reason).toBe("not_configured");

    const unknownClass = classifyServerError("ERR this node has no archive class 'cold'; it has: audit");
    expect((unknownClass as ArchiveError).reason).toBe("unknown_class");
  });

  it("never retries archiveErase, never puts timeoutMs on the wire, and rejects on timeout instead of treating as done", async () => {
    expect(isCasMutation(["FLOW.ARCHIVE.ERASE", "inv-1"])).toBe(true);

    const capturedArgs: unknown[][] = [];
    const capturedTimeouts: (number | undefined)[] = [];
    const handleCommand = async (args: readonly unknown[]): Promise<unknown> => {
      capturedArgs.push([...args]);
      capturedTimeouts.push(getCommandTimeoutOverride(args as readonly import("../src/internal.js").CommandArgument[]));
      return { flows: 1, node: null, packs: 1 };
    };
    const executor: CommandExecutor = {
      close: async () => undefined,
      executeCommand: async (...args) => await handleCommand(args),
      executeCommandArgs: async (args) => await handleCommand(args)
    };
    const client = new FerricStoreClient(executor);
    await client.archiveErase("inv-1", { partitionKey: "acme", timeoutMs: 90_000 });
    expect(capturedArgs[0]).toEqual(["FLOW.ARCHIVE.ERASE", "inv-1", "PARTITION", "acme"]);
    expect(capturedTimeouts[0]).toBe(90_000);

    // Timeout on a slow server MUST reject with RequestTimeoutError (never succeed silently).
    const slowServer = await startCountingServer((request) => {
      if (request.opcode === OPCODES.startup) return { capabilities: { flow_archive: true } };
      if (request.opcode === OPCODES.flowArchiveErase) return NO_RESPONSE;
      return "OK";
    }, { fragmentResponses: false });
    const { port } = slowServer.address() as AddressInfo;
    const slowClient = await FerricStoreClient.fromUrl(`ferric://127.0.0.1:${port}`, { reconnect: false });
    try {
      await expect(
        slowClient.archiveErase("inv-1", { timeoutMs: 120 })
      ).rejects.toBeInstanceOf(RequestTimeoutError);
    } finally {
      await slowClient.close();
    }
  });

  it("routes STATUS/RESTORE/ERASE to shard 0 leader and GET/LIST to any member in TopologyNativeAdapterPool", async () => {
    const leaderOps: number[] = [];
    const seedOps: number[] = [];
    const leader = await startCountingServer((request) => {
      if (request.opcode === OPCODES.startup) return { capabilities: { flow_archive: true } };
      leaderOps.push(request.opcode);
      if (request.opcode === OPCODES.flowArchiveStatus) {
        return { classes: [], configured: true, last_error: null, last_error_at_ms: null };
      }
      if (request.opcode === OPCODES.flowArchiveRestore) return archivedRecordPayload();
      if (request.opcode === OPCODES.flowArchiveErase) return { flows: 1, node: null, packs: 1 };
      return "OK";
    }, { fragmentResponses: false });
    const leaderPort = (leader.address() as AddressInfo).port;
    const seed = await startCountingServer((request) => {
      if (request.opcode === OPCODES.startup) return { capabilities: { flow_archive: true } };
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
      if (request.opcode === OPCODES.flowArchiveGet) return archivedRecordPayload();
      if (request.opcode === OPCODES.flowArchiveList) return { cursor: null, flows: [], unreadable: [] };
      return "OK";
    }, { fragmentResponses: false });
    const seedPort = (seed.address() as AddressInfo).port;
    const pool = await TopologyNativeAdapterPool.fromUrls([`ferric://127.0.0.1:${seedPort}`], {
      trustedHosts: ["127.0.0.1"]
    });
    const client = new FerricStoreClient(pool);

    try {
      await client.archiveStatus();
      await client.archiveRestore("invoice-7", { partitionKey: "acme" });
      await client.archiveErase("invoice-7", { partitionKey: "acme" });
      await client.archiveGet("invoice-7", { partitionKey: "acme" });
      await client.archiveList("invoice", { partitionKey: "acme" });

      expect(leaderOps).toEqual([
        OPCODES.flowArchiveStatus,
        OPCODES.flowArchiveRestore,
        OPCODES.flowArchiveErase
      ]);
      expect(seedOps).toEqual([
        OPCODES.flowArchiveGet,
        OPCODES.flowArchiveList
      ]);
    } finally {
      await client.close();
    }
  });
});
