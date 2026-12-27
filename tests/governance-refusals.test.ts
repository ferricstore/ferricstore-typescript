import { Buffer } from "node:buffer";
import { describe, expect, it } from "vitest";
import { FerricStoreError, GovernanceError, LockNotOwnedError, classifyServerError } from "../src/index.js";
import { OPCODES, decodeResponse, encodeValue } from "../src/protocol.js";

/** Duplicate code entries where the first holds the specific reason and the second holds "error". */
function refusalWithTwoCodes(): Buffer {
  const entries: (readonly [string, unknown])[] = [
    ["code", "GOVERNANCE_BUDGET_EXHAUSTED"],
    ["message", "Governance budget exhausted"],
    ["retry_after_ms", 1_500],
    ["code", "error"]
  ];
  const size = Buffer.alloc(5);
  size.writeUInt8(6, 0);
  size.writeUInt32BE(entries.length, 1);
  return Buffer.concat([size, ...entries.flatMap(([key, value]) => {
    const length = Buffer.alloc(4);
    length.writeUInt32BE(Buffer.byteLength(key));
    return [length, Buffer.from(key), encodeValue(value)];
  })]);
}

describe("refusals of the governance rules", () => {
  it("keeps the first of two equal keys on error frames, which has the reason", () => {
    const body = Buffer.concat([Buffer.from([0, 1]), refusalWithTwoCodes()]);
    let caught: unknown;
    try {
      decodeResponse({
        body,
        bodyLength: body.byteLength,
        flags: 0,
        laneId: 1,
        opcode: OPCODES.flowClaimDue,
        requestId: 1n
      }, OPCODES.flowClaimDue);
    } catch (error) {
      caught = error;
    }

    expect(caught).toBeInstanceOf(GovernanceError);
    expect((caught as GovernanceError).reason).toBe("budget_exhausted");
    expect((caught as GovernanceError).retryAfterMs).toBe(1_500);
    expect(String(((caught as GovernanceError).raw as { code: unknown }).code)).toBe("GOVERNANCE_BUDGET_EXHAUSTED");
  });

  it.each([
    ["GOVERNANCE_BUDGET_EXHAUSTED", "budget_exhausted"],
    ["GOVERNANCE_LIMIT_EXCEEDED", "limit_exhausted"],
    ["GOVERNANCE_EFFECT_DENIED", "effect_denied"],
    ["GOVERNANCE_APPROVAL_REQUIRED", "approval_required"],
    ["GOVERNANCE_CIRCUIT_OPEN", "circuit_open"],
    ["GOVERNANCE_UNAVAILABLE", "governance_unavailable"]
  ])("names the reason of %s", (code, reason) => {
    const error = classifyServerError("no", { code: Buffer.from(code), retry_after_ms: 1_500 });

    expect(error).toBeInstanceOf(GovernanceError);
    expect((error as GovernanceError).reason).toBe(reason);
    expect(error.code).toBe("governance_refused");
    expect(error.retryAfterMs).toBe(1_500);
  });

  it("leaves a conflict what it was: no rule is behind it", () => {
    const error = classifyServerError("Approval a-1 already has terminal status approved", {
      code: Buffer.from("GOVERNANCE_CONFLICT")
    });

    expect(error).not.toBeInstanceOf(GovernanceError);
    expect(error).toBeInstanceOf(FerricStoreError);
  });

  it("knows a lock that is gone as one that is not held", () => {
    expect(classifyServerError("ERR DISTLOCK lock does not exist")).toBeInstanceOf(LockNotOwnedError);
  });
});
