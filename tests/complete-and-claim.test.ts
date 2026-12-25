import { Buffer } from "node:buffer";
import { describe, expect, it } from "vitest";
import { FerricStoreError, GovernanceError } from "../src/errors.js";
import { executeNativeFusedPipeline } from "../src/native-pipeline-execution.js";
import {
  COMPACT_FLOW_COMPLETE_AND_CLAIM,
  COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST,
  FLAG_CUSTOM_PAYLOAD,
  OPCODES,
  decodeResponse,
  tryCompleteAndClaimCommand,
  type ProtocolCommand
} from "../src/protocol.js";
import { limitIsFull } from "../src/worker-recovery.js";

function bin(text: string): Buffer {
  const bytes = Buffer.from(text, "utf8");
  const len = Buffer.alloc(4);
  len.writeUInt32BE(bytes.byteLength, 0);
  return Buffer.concat([len, bytes]);
}

function i64(value: bigint): Buffer {
  const out = Buffer.alloc(8);
  out.writeBigInt64BE(value, 0);
  return out;
}

function u32(value: number): Buffer {
  const out = Buffer.alloc(4);
  out.writeUInt32BE(value, 0);
  return out;
}

function u16(value: number): Buffer {
  const out = Buffer.alloc(2);
  out.writeUInt16BE(value, 0);
  return out;
}

const COMPLETE_AND_CLAIM_CODECS = new Map<string, ReadonlySet<number>>([
  ["flow_complete_and_claim_v1", new Set([OPCODES.flowCompleteAndClaim])]
]);

function responseFrame(body: Buffer) {
  return {
    body,
    bodyLength: body.byteLength,
    flags: FLAG_CUSTOM_PAYLOAD,
    laneId: 1,
    opcode: OPCODES.flowCompleteAndClaim,
    requestId: 1n
  };
}

describe("FLOW.COMPLETE_AND_CLAIM compact protocol", () => {
  it("encodes compact COMPLETE_MANY + CLAIM_DUE into one 0x025C frame", () => {
    const completeArgs = [
      "FLOW.COMPLETE_MANY",
      "AUTO",
      "NOW",
      0,
      "INDEPENDENT",
      "RETURN",
      "OK_ON_SUCCESS",
      "ITEMS",
      "job-1",
      "tok-1",
      1
    ];
    const claimArgs = [
      "FLOW.CLAIM_DUE",
      "jobs",
      "STATE",
      "queued",
      "WORKER",
      "w1",
      "LEASE_MS",
      30_000,
      "LIMIT",
      4,
      "RETURN",
      "JOBS_COMPACT"
    ];
    const command = tryCompleteAndClaimCommand([completeArgs, claimArgs]);
    expect(command).toBeDefined();
    expect(command?.opcode).toBe(OPCODES.flowCompleteAndClaim);
    expect(command?.flags).toBe(FLAG_CUSTOM_PAYLOAD);
    const payload = command?.payload as Buffer;
    expect(payload.readUInt8(0)).toBe(COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST);
    expect(command?.compactClaimMode).toBe("base");
  });

  it("decodes tag 0x8A all-ok completions + claimed jobs", () => {
    const body = Buffer.concat([
      u16(0),
      Buffer.from([COMPACT_FLOW_COMPLETE_AND_CLAIM, 0]),
      u32(2),
      Buffer.from([0]),
      u32(1),
      bin("job-2"),
      bin("__flow_auto__:1"),
      bin("w1:1:1"),
      i64(5n)
    ]);
    const decoded = decodeResponse(responseFrame(body), OPCODES.flowCompleteAndClaim, {
      compactClaimMode: "base",
      compactResponseOpcodes: COMPLETE_AND_CLAIM_CODECS
    });
    expect(Array.isArray(decoded)).toBe(true);
    const [completed, claimed] = decoded as [Buffer, unknown[]];
    expect(completed.toString("utf8")).toBe("OK");
    expect(claimed).toEqual([[Buffer.from("job-2"), Buffer.from("__flow_auto__:1"), Buffer.from("w1:1:1"), 5]]);
  });

  it("decodes partial completion item errors and independent claim service errors", () => {
    const partialBody = Buffer.concat([
      u16(0),
      Buffer.from([COMPACT_FLOW_COMPLETE_AND_CLAIM, 1]),
      u32(2),
      Buffer.from([0]),
      Buffer.from([1]),
      bin("ERR stale lease"),
      Buffer.from([0]),
      u32(1),
      bin("job-3"),
      bin("orders"),
      bin("w1:2:1"),
      i64(2n)
    ]);
    const [completed, claimed] = decodeResponse(
      responseFrame(partialBody),
      OPCODES.flowCompleteAndClaim,
      {
        compactClaimMode: "base",
        compactResponseOpcodes: COMPLETE_AND_CLAIM_CODECS
      }
    ) as [unknown[], unknown[]];
    expect(completed).toEqual([Buffer.from("ok"), [Buffer.from("error"), Buffer.from("ERR stale lease")]]);
    expect(claimed).toHaveLength(1);

    const claimErrBody = Buffer.concat([
      u16(0),
      Buffer.from([COMPACT_FLOW_COMPLETE_AND_CLAIM, 0]),
      u32(1),
      Buffer.from([1]),
      u16(4),
      bin("BUSY flow shards are overloaded")
    ]);
    const [okComplete, claimErr] = decodeResponse(
      responseFrame(claimErrBody),
      OPCODES.flowCompleteAndClaim,
      {
        compactClaimMode: "base",
        compactResponseOpcodes: COMPLETE_AND_CLAIM_CODECS
      }
    ) as [Buffer, Error];
    expect(okComplete.toString("utf8")).toBe("OK");
    expect(claimErr).toBeInstanceOf(FerricStoreError);
    expect(claimErr.message).toContain("BUSY");
  });

  it("knows a claim that a running limit refused by its message alone", () => {
    const body = Buffer.concat([
      u16(0),
      Buffer.from([COMPACT_FLOW_COMPLETE_AND_CLAIM, 0]),
      u32(1),
      Buffer.from([1]),
      u16(1),
      bin("Governance credits exhausted for flow-running:mail/queued")
    ]);
    const [, claim] = decodeResponse(responseFrame(body), OPCODES.flowCompleteAndClaim, {
      compactClaimMode: "base",
      compactResponseOpcodes: COMPLETE_AND_CLAIM_CODECS
    }) as [Buffer, GovernanceError];

    expect(claim).toBeInstanceOf(GovernanceError);
    expect(claim.reason).toBe("limit_exhausted");
    expect(limitIsFull(claim)).toBe(true);
  });

  it("uses 0x025C in executeNativeFusedPipeline only when server advertises it", async () => {
    const completeArgs = [
      "FLOW.COMPLETE_MANY",
      "AUTO",
      "NOW",
      0,
      "INDEPENDENT",
      "RETURN",
      "OK_ON_SUCCESS",
      "ITEMS",
      "job-1",
      "tok-1",
      1
    ];
    const claimArgs = [
      "FLOW.CLAIM_DUE",
      "jobs",
      "STATE",
      "queued",
      "WORKER",
      "w1",
      "LEASE_MS",
      30_000,
      "LIMIT",
      4,
      "RETURN",
      "JOBS_COMPACT"
    ];
    const sent: ProtocolCommand[] = [];
    const host = {
      executeCommandArgs: async () => [],
      executeCommandOnLane: async () => [],
      executeProtocolCommand: async (command: ProtocolCommand) => {
        sent.push(command);
        if (command.opcode === OPCODES.flowCompleteAndClaim) {
          return decodeResponse(
            responseFrame(
              Buffer.concat([
                u16(0),
                Buffer.from([COMPACT_FLOW_COMPLETE_AND_CLAIM, 0]),
                u32(1),
                Buffer.from([0]),
                u32(0)
              ])
            ),
            OPCODES.flowCompleteAndClaim,
            { compactClaimMode: "base", compactResponseOpcodes: COMPLETE_AND_CLAIM_CODECS }
          );
        }
        return [
          { status: "ok", value: "OK" },
          { status: "ok", value: [] }
        ];
      }
    };

    const fused = await executeNativeFusedPipeline(
      host,
      [completeArgs, claimArgs],
      undefined,
      { ordered: true, throwOnItemError: false },
      1024,
      16 * 1024 * 1024,
      true,
      true,
      true
    );
    expect(sent[0]?.opcode).toBe(OPCODES.flowCompleteAndClaim);
    expect(fused).toHaveLength(2);

    const fallback = await executeNativeFusedPipeline(
      host,
      [completeArgs, claimArgs],
      undefined,
      { ordered: true, throwOnItemError: false },
      1024,
      16 * 1024 * 1024,
      true,
      true,
      false
    );
    expect(sent[1]?.opcode).toBe(OPCODES.pipeline);
    expect(fallback).toHaveLength(2);
  });
});
