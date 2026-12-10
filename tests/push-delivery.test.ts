import { Buffer } from "node:buffer";
import { describe, expect, it } from "vitest";
import {
  COMPACT_FLOW_CLAIM_DUE_REQUEST,
  COMPACT_FLOW_PUSH_BATCH,
  COMPACT_FLOW_PUSH_CREDIT_REQUEST,
  COMPACT_FLOW_PUSH_SUBSCRIBE_REQUEST,
  COMPACT_FLOW_PUSH_UNSUBSCRIBE_REQUEST,
  FLAG_CUSTOM_PAYLOAD,
  FLAG_NO_REPLY,
  OPCODES,
  buildFlowPushCreditCommand,
  buildFlowPushSubscribeCommand,
  buildFlowPushUnsubscribeCommand,
  decodeResponse,
  type FlowPushBatchMessage,
  type ProtocolCommand
} from "../src/protocol.js";
import { FlowPushSubscription, type FlowPushTransport } from "../src/native-push-subscription.js";
import { FerricStoreError } from "../src/errors.js";

function bin(text: string): Buffer {
  const bytes = Buffer.from(text, "utf8");
  const out = Buffer.allocUnsafe(4 + bytes.byteLength);
  out.writeUInt32BE(bytes.byteLength, 0);
  bytes.copy(out, 4);
  return out;
}

function i64(value: bigint): Buffer {
  const out = Buffer.allocUnsafe(8);
  out.writeBigInt64BE(value, 0);
  return out;
}

describe("FLOW.PUSH delivery codec and subscription", () => {
  it("encodes compact subscribe, credit, and unsubscribe frames", () => {
    const sub = buildFlowPushSubscribeCommand(42n, 128, 32, [
      "FLOW.CLAIM_DUE",
      "jobs",
      "STATE",
      "queued",
      "WORKER",
      "w1",
      "LEASE_MS",
      "30000",
      "LIMIT",
      "32",
      "RETURN",
      "JOBS_COMPACT"
    ]);
    expect(sub.opcode).toBe(OPCODES.flowPushSubscribe);
    expect(sub.flags).toBe(FLAG_CUSTOM_PAYLOAD);
    const buf = sub.payload as Buffer;
    expect(buf.readUInt8(0)).toBe(COMPACT_FLOW_PUSH_SUBSCRIBE_REQUEST);
    expect(buf.readBigUInt64BE(1)).toBe(42n);
    expect(buf.readUInt32BE(9)).toBe(128);
    expect(buf.readUInt32BE(13)).toBe(32);
    expect(buf.readUInt8(17)).toBe(COMPACT_FLOW_CLAIM_DUE_REQUEST);

    const creditNoReply = buildFlowPushCreditCommand(42n, 16, true);
    expect(creditNoReply.opcode).toBe(OPCODES.flowPushCredit);
    expect(creditNoReply.flags).toBe(FLAG_CUSTOM_PAYLOAD | FLAG_NO_REPLY);
    const cbuf = creditNoReply.payload as Buffer;
    expect(cbuf.readUInt8(0)).toBe(COMPACT_FLOW_PUSH_CREDIT_REQUEST);
    expect(cbuf.readBigUInt64BE(1)).toBe(42n);
    expect(cbuf.readUInt32BE(9)).toBe(16);

    const unsub = buildFlowPushUnsubscribeCommand(42n);
    expect(unsub.opcode).toBe(OPCODES.flowPushUnsubscribe);
    expect(unsub.flags).toBe(FLAG_CUSTOM_PAYLOAD);
    const ubuf = unsub.payload as Buffer;
    expect(ubuf.readUInt8(0)).toBe(COMPACT_FLOW_PUSH_UNSUBSCRIBE_REQUEST);
    expect(ubuf.readBigUInt64BE(1)).toBe(42n);
  });

  it("decodes compact FLOW.PUSH.BATCH jobs and termination frames", () => {
    const compactResponseOpcodes = new Map<string, ReadonlySet<number>>([
      ["flow_push_batch_v1", new Set([OPCODES.flowPushBatch])]
    ]);

    const header = Buffer.allocUnsafe(16);
    header.writeUInt16BE(0, 0);
    header.writeUInt8(COMPACT_FLOW_PUSH_BATCH, 2);
    header.writeBigUInt64BE(99n, 3);
    header.writeUInt8(0, 11);
    header.writeUInt32BE(2, 12);
    const jobsBody = Buffer.concat([
      header,
      bin("f1"), bin("p1"), bin("tok1"), i64(1n),
      bin("f2"), bin("p2"), bin("tok2"), i64(2n)
    ]);

    const decoded = decodeResponse(
      {
        body: jobsBody,
        bodyLength: jobsBody.byteLength,
        flags: FLAG_CUSTOM_PAYLOAD,
        laneId: 0,
        opcode: OPCODES.flowPushBatch,
        requestId: 0n
      },
      OPCODES.flowPushBatch,
      { compactResponseOpcodes }
    ) as FlowPushBatchMessage;

    expect(decoded.kind).toBe("jobs");
    if (decoded.kind === "jobs") {
      expect(decoded.subscriptionId).toBe(99n);
      expect(decoded.jobs).toHaveLength(2);
    }

    const termHeader = Buffer.allocUnsafe(14);
    termHeader.writeUInt16BE(0, 0);
    termHeader.writeUInt8(COMPACT_FLOW_PUSH_BATCH, 2);
    termHeader.writeBigUInt64BE(99n, 3);
    termHeader.writeUInt8(1, 11);
    termHeader.writeUInt16BE(5, 12);
    const termBody = Buffer.concat([termHeader, bin("REROUTE not leader")]);

    const decodedTerm = decodeResponse(
      {
        body: termBody,
        bodyLength: termBody.byteLength,
        flags: FLAG_CUSTOM_PAYLOAD,
        laneId: 0,
        opcode: OPCODES.flowPushBatch,
        requestId: 0n
      },
      OPCODES.flowPushBatch,
      { compactResponseOpcodes }
    ) as FlowPushBatchMessage;

    expect(decodedTerm.kind).toBe("terminated");
    if (decodedTerm.kind === "terminated") {
      expect(decodedTerm.subscriptionId).toBe(99n);
      expect(decodedTerm.status).toBe(5);
      expect(decodedTerm.error).toBeInstanceOf(FerricStoreError);
    }
  });

  it("delivers queued batches, grants credits, and handles termination/close", async () => {
    const noReplyCalls: ProtocolCommand[] = [];
    const execCalls: ProtocolCommand[] = [];
    const unregistered: bigint[] = [];
    const transport: FlowPushTransport = {
      executeProtocolCommand: async (command) => {
        execCalls.push(command);
        return Buffer.from("OK");
      },
      sendNoReplyProtocolCommand: async (command) => {
        noReplyCalls.push(command);
      },
      unregisterFlowPushSubscription: (id) => {
        unregistered.push(id);
      }
    };

    const sub = new FlowPushSubscription(transport, 7n, 1);
    sub.enqueue({ kind: "jobs", subscriptionId: 7n, jobs: [["f1", "p1", "t1", 1n]] });
    expect(await sub.next(100)).toEqual([["f1", "p1", "t1", 1n]]);
    expect(await sub.next(20)).toBeUndefined();

    await sub.grantCredits(16, true);
    await sub.grantCredits(4, false);
    await sub.close();

    expect(noReplyCalls).toHaveLength(1);
    expect(noReplyCalls[0]?.opcode).toBe(OPCODES.flowPushCredit);
    expect(execCalls.map((c) => c.opcode)).toEqual([
      OPCODES.flowPushCredit,
      OPCODES.flowPushUnsubscribe
    ]);
    expect(unregistered).toEqual([7n]);

    const termSub = new FlowPushSubscription(transport, 8n, 1);
    termSub.enqueue({
      kind: "terminated",
      subscriptionId: 8n,
      status: 5,
      error: new FerricStoreError("REROUTE not leader")
    });
    await expect(termSub.next(100)).rejects.toThrow(/REROUTE/);
    expect(termSub.closed).toBe(true);
  });

  it("ends async iteration when the caller closes the subscription", async () => {
    const transport: FlowPushTransport = {
      executeProtocolCommand: async () => Buffer.from("OK"),
      sendNoReplyProtocolCommand: async () => undefined,
      unregisterFlowPushSubscription: () => undefined
    };
    const sub = new FlowPushSubscription(transport, 9n, 1);
    sub.enqueue({ kind: "jobs", subscriptionId: 9n, jobs: [["f1", "p1", "t1", 1n]] });

    const seen: unknown[][] = [];
    const loop = (async () => {
      for await (const batch of sub) {
        seen.push(batch);
        if (seen.length === 1) setTimeout(() => void sub.close(), 10);
      }
    })();

    await expect(loop).resolves.toBeUndefined();
    expect(seen).toEqual([[["f1", "p1", "t1", 1n]]]);
  });

  it("still throws from async iteration when the server ends the subscription", async () => {
    const transport: FlowPushTransport = {
      executeProtocolCommand: async () => Buffer.from("OK"),
      sendNoReplyProtocolCommand: async () => undefined,
      unregisterFlowPushSubscription: () => undefined
    };
    const sub = new FlowPushSubscription(transport, 10n, 1);
    const loop = (async () => {
      const seen: unknown[][] = [];
      for await (const batch of sub) seen.push(batch);
      return seen;
    })();
    setTimeout(() => {
      sub.enqueue({
        kind: "terminated",
        subscriptionId: 10n,
        status: 6,
        error: new FerricStoreError("ERR native response byte limit exceeded")
      });
    }, 10);

    await expect(loop).rejects.toThrow(/response byte limit/);
  });
});
