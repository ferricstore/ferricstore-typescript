import { Buffer } from "node:buffer";
import { FerricStoreError } from "./errors.js";
import type { Command, CommandArgument } from "./internal.js";
import * as wire from "./protocol-constants.js";
import { compactFlowClaimDuePayload } from "./protocol-flow-compact.js";
import { isPlainObject } from "./protocol-flow-options.js";
import { asText, normalizeEncodeLimit, requestFrameTooLarge } from "./protocol-core.js";

export type ProtocolCommandBuilder = (
  command: Command,
  maxBodyBytes: number,
  allowCompactFlow: boolean
) => wire.ProtocolCommand;

function prefersPartitions(claim: wire.ProtocolCommand): boolean {
  return claim.opcode === wire.OPCODES.flowClaimDue
    && isPlainObject(claim.payload)
    && "prefer_partitions" in claim.payload;
}

/** The compact form of a claim that prefers partitions, for a server that reads it. */
function withCompactPreference(
  claim: wire.ProtocolCommand,
  maxBodyBytes: number,
  claimPreference: boolean
): wire.ProtocolCommand {
  if (!claimPreference || !prefersPartitions(claim)) return claim;
  const { type, ...options } = claim.payload as Record<string, unknown>;
  const compact = compactFlowClaimDuePayload(type as CommandArgument, options, maxBodyBytes, true);
  return compact == null ? claim : { ...claim, ...compact };
}

export function buildCompleteAndClaimCommand(
  commands: readonly Command[],
  buildCommand: ProtocolCommandBuilder,
  maxBodyBytes = wire.DEFAULT_MAX_FRAME_BYTES,
  claimPreference = false
): wire.ProtocolCommand | undefined {
  if (commands.length !== 2) return undefined;
  const first = commands[0];
  const second = commands[1];
  if (first == null || second == null || first.length === 0 || second.length === 0) {
    return undefined;
  }
  const firstName = asText(first[0]);
  const secondName = asText(second[0]);
  if (
    firstName.toUpperCase() !== "FLOW.COMPLETE_MANY" ||
    secondName.toUpperCase() !== "FLOW.CLAIM_DUE"
  ) {
    return undefined;
  }
  const bodyLimit = normalizeEncodeLimit(maxBodyBytes);
  const completeCmd = buildCommand(first, bodyLimit, true);
  const claimCmd = withCompactPreference(buildCommand(second, bodyLimit, true), bodyLimit, claimPreference);
  if (
    completeCmd.opcode !== wire.OPCODES.flowCompleteMany ||
    claimCmd.opcode !== wire.OPCODES.flowClaimDue ||
    completeCmd.flags !== wire.FLAG_CUSTOM_PAYLOAD ||
    claimCmd.flags !== wire.FLAG_CUSTOM_PAYLOAD ||
    !Buffer.isBuffer(completeCmd.payload) ||
    !Buffer.isBuffer(claimCmd.payload)
  ) {
    return undefined;
  }
  const total = 1 + completeCmd.payload.byteLength + claimCmd.payload.byteLength;
  if (total > bodyLimit) throw requestFrameTooLarge(bodyLimit);
  const out = Buffer.allocUnsafe(total);
  out.writeUInt8(wire.COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST, 0);
  completeCmd.payload.copy(out, 1);
  claimCmd.payload.copy(out, 1 + completeCmd.payload.byteLength);
  return {
    flags: wire.FLAG_CUSTOM_PAYLOAD,
    opcode: wire.OPCODES.flowCompleteAndClaim,
    payload: out,
    ...(claimCmd.compactClaimMode == null ? {} : { compactClaimMode: claimCmd.compactClaimMode }),
    ...(claimCmd.serverBlockMs == null ? {} : { serverBlockMs: claimCmd.serverBlockMs })
  };
}

/** Build a compact `FLOW.PUSH.SUBSCRIBE` (`0x025D`) request (ADR-037). */
export function buildPushSubscribeProtocolCommand(
  subscriptionId: bigint,
  initialCredits: number,
  maxBatch: number,
  claimCommand: Command,
  buildCommand: ProtocolCommandBuilder,
  maxBodyBytes = Number.MAX_SAFE_INTEGER,
  claimPreference = false
): wire.ProtocolCommand {
  if (subscriptionId <= 0n || subscriptionId > wire.MAX_U64) {
    throw new RangeError("subscriptionId must be a positive u64");
  }
  if (!Number.isInteger(initialCredits) || initialCredits < 0 || initialCredits > 0xffff_ffff) {
    throw new RangeError("initialCredits must be a u32 integer");
  }
  if (!Number.isInteger(maxBatch) || maxBatch <= 0 || maxBatch > 0xffff_ffff) {
    throw new RangeError("maxBatch must be a positive u32 integer");
  }
  const bodyLimit = normalizeEncodeLimit(maxBodyBytes);
  const claimCmd = withCompactPreference(buildCommand(claimCommand, bodyLimit, true), bodyLimit, claimPreference);
  if (!claimPreference && prefersPartitions(claimCmd)) {
    throw new FerricStoreError(
      "server does not support PREFER_PARTITIONS; it needs ferricstore2 0.2.12 or newer"
    );
  }
  if (
    claimCmd.opcode !== wire.OPCODES.flowClaimDue ||
    claimCmd.flags !== wire.FLAG_CUSTOM_PAYLOAD ||
    !Buffer.isBuffer(claimCmd.payload)
  ) {
    throw new FerricStoreError("FLOW.PUSH.SUBSCRIBE requires a compact FLOW.CLAIM_DUE specification");
  }
  const total = 17 + claimCmd.payload.byteLength;
  if (total > bodyLimit) throw requestFrameTooLarge(bodyLimit);
  const out = Buffer.allocUnsafe(total);
  out.writeUInt8(wire.COMPACT_FLOW_PUSH_SUBSCRIBE_REQUEST, 0);
  out.writeBigUInt64BE(subscriptionId, 1);
  out.writeUInt32BE(initialCredits, 9);
  out.writeUInt32BE(maxBatch, 13);
  claimCmd.payload.copy(out, 17);
  return {
    flags: wire.FLAG_CUSTOM_PAYLOAD,
    opcode: wire.OPCODES.flowPushSubscribe,
    payload: out
  };
}

/** Build a compact `FLOW.PUSH.CREDIT` (`0x025E`) request (ADR-037). */
export function buildFlowPushCreditCommand(
  subscriptionId: bigint,
  grantCredits: number,
  noReply = true
): wire.ProtocolCommand {
  if (subscriptionId <= 0n || subscriptionId > wire.MAX_U64) {
    throw new RangeError("subscriptionId must be a positive u64");
  }
  if (!Number.isInteger(grantCredits) || grantCredits < 0 || grantCredits > 0xffff_ffff) {
    throw new RangeError("grantCredits must be a u32 integer");
  }
  const out = Buffer.allocUnsafe(13);
  out.writeUInt8(wire.COMPACT_FLOW_PUSH_CREDIT_REQUEST, 0);
  out.writeBigUInt64BE(subscriptionId, 1);
  out.writeUInt32BE(grantCredits, 9);
  return {
    flags: wire.FLAG_CUSTOM_PAYLOAD | (noReply ? wire.FLAG_NO_REPLY : 0),
    opcode: wire.OPCODES.flowPushCredit,
    payload: out
  };
}

/** Build a compact `FLOW.PUSH.UNSUBSCRIBE` (`0x025F`) request (ADR-037). */
export function buildFlowPushUnsubscribeCommand(subscriptionId: bigint): wire.ProtocolCommand {
  if (subscriptionId <= 0n || subscriptionId > wire.MAX_U64) {
    throw new RangeError("subscriptionId must be a positive u64");
  }
  const out = Buffer.allocUnsafe(9);
  out.writeUInt8(wire.COMPACT_FLOW_PUSH_UNSUBSCRIBE_REQUEST, 0);
  out.writeBigUInt64BE(subscriptionId, 1);
  return {
    flags: wire.FLAG_CUSTOM_PAYLOAD,
    opcode: wire.OPCODES.flowPushUnsubscribe,
    payload: out
  };
}
