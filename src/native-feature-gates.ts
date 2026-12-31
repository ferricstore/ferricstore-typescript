import { Buffer } from "node:buffer";
import { FerricStoreError } from "./errors.js";
import type { CommandArgument } from "./internal.js";
import * as wire from "./protocol-constants.js";
import { asText, commandTokenIs, optionalText } from "./protocol-text.js";

/** Negotiated feature capability flags from `HELLO` / `STARTUP`. */
export interface NativeFeatureCapabilities {
  /** The server accepts `PREFER_PARTITIONS` in compact claim frames (`ferricstore2 0.2.12+`). */
  readonly claimPreference?: boolean;
  /** The server accepts `PREFER_STATES` (`ferricstore2 0.2.18+`). */
  readonly claimStatePreference?: boolean;
  /** The server implements worker heartbeat and pool listing (`ferricstore2 0.2.18+`). */
  readonly workerHeartbeat?: boolean;
  /** The server implements S3 Flow archive commands and policy `ARCHIVE` (`ferricstore2 0.2.18+`). */
  readonly flowArchive?: boolean;
  /** When true, refuse unsupported v0.2.18 features locally before encoding or sending. */
  readonly enforceCapabilities?: boolean;
}

export interface ResolvedNativeCapabilities {
  readonly claimPreference: boolean;
  readonly claimStatePreference: boolean;
  readonly workerHeartbeat: boolean;
  readonly flowArchive: boolean;
  readonly enforceCapabilities: boolean;
}

export function resolveNativeCapabilities(
  input: boolean | NativeFeatureCapabilities | undefined
): ResolvedNativeCapabilities {
  if (typeof input === "boolean") {
    return {
      claimPreference: input,
      claimStatePreference: false,
      enforceCapabilities: false,
      flowArchive: false,
      workerHeartbeat: false
    };
  }
  return {
    claimPreference: input?.claimPreference === true,
    claimStatePreference: input?.claimStatePreference === true,
    enforceCapabilities: input?.enforceCapabilities === true,
    flowArchive: input?.flowArchive === true,
    workerHeartbeat: input?.workerHeartbeat === true
  };
}

export function unsupportedV0218Error(feature: string, cause?: unknown): FerricStoreError {
  const raw = cause instanceof FerricStoreError ? cause.raw : cause;
  return new FerricStoreError(
    `server does not support ${feature}; it needs ferricstore2 0.2.18 or newer`,
    { ...(cause == null ? {} : { cause }), ...(raw == null ? {} : { raw }), retryable: false, safeToRetry: false }
  );
}

/** Check raw command arguments against negotiated capabilities before encoding/sending. */
export function assertCommandCapabilities(
  args: readonly CommandArgument[],
  capabilities: ResolvedNativeCapabilities
): void {
  if (!capabilities.enforceCapabilities || args.length === 0) return;
  const first = optionalText(args[0])?.toUpperCase();
  if (first == null) return;
  if (first === "COMMAND_EXEC") {
    assertCommandCapabilities(args.slice(1), capabilities);
    return;
  }
  assertNormalizedCommandCapabilities(first, args.slice(1), capabilities);
}

/** Check an already-built `ProtocolCommand` against negotiated capabilities. */
export function assertProtocolCommandCapabilities(
  command: wire.ProtocolCommand,
  capabilities: ResolvedNativeCapabilities
): void {
  if (!capabilities.enforceCapabilities) return;
  const { opcode, payload } = command;
  if (
    opcode === wire.OPCODES.flowWorkerHeartbeat
    || opcode === wire.OPCODES.flowWorkerLeave
    || opcode === wire.OPCODES.flowWorkers
  ) {
    if (!capabilities.workerHeartbeat) {
      const label = opcode === wire.OPCODES.flowWorkerHeartbeat
        ? "FLOW.WORKER_HEARTBEAT"
        : opcode === wire.OPCODES.flowWorkerLeave
          ? "FLOW.WORKER_LEAVE"
          : "FLOW.WORKERS";
      throw unsupportedV0218Error(label);
    }
    return;
  }
  if (
    opcode === wire.OPCODES.flowArchiveStatus
    || opcode === wire.OPCODES.flowArchiveGet
    || opcode === wire.OPCODES.flowArchiveList
    || opcode === wire.OPCODES.flowArchiveRestore
    || opcode === wire.OPCODES.flowArchiveErase
  ) {
    if (!capabilities.flowArchive) {
      throw unsupportedV0218Error(archiveOpcodeName(opcode));
    }
    return;
  }
  if (opcode === wire.OPCODES.flowPolicySet && isObjectMap(payload) && Object.hasOwn(payload, "archive")) {
    if (!capabilities.flowArchive) {
      throw unsupportedV0218Error("FLOW.POLICY.SET ARCHIVE");
    }
    return;
  }
  if (opcode === wire.OPCODES.flowClaimDue && isObjectMap(payload) && hasNonEmptyPreferStates(payload)) {
    if (!capabilities.claimStatePreference) {
      throw unsupportedV0218Error("PREFER_STATES");
    }
    return;
  }
  if (opcode === wire.OPCODES.commandExec && isObjectMap(payload)) {
    const innerCommand = optionalText(payload.command)?.toUpperCase();
    const innerArgs = Array.isArray(payload.args) ? (payload.args as readonly CommandArgument[]) : [];
    if (innerCommand != null) {
      assertNormalizedCommandCapabilities(innerCommand, innerArgs, capabilities);
    }
  }
}

export type V0218FeatureLabel =
  | "PREFER_STATES"
  | "FLOW.POLICY.SET ARCHIVE"
  | "FLOW.WORKER_HEARTBEAT"
  | "FLOW.WORKER_LEAVE"
  | "FLOW.WORKERS"
  | "FLOW.ARCHIVE.STATUS"
  | "FLOW.ARCHIVE.GET"
  | "FLOW.ARCHIVE.LIST"
  | "FLOW.ARCHIVE.RESTORE"
  | "FLOW.ARCHIVE.ERASE";

/** Map older-server (for example HTTP) refusals to the standard v0.2.18 capability message. */
export function mapUnsupportedV0218Error(error: unknown, feature: V0218FeatureLabel): never {
  if (error instanceof Error) {
    if (error.message.includes("needs ferricstore2 0.2.18 or newer")) throw error;
    const message = error.message;
    if (feature === "PREFER_STATES") {
      if (
        /(?:has no option|unknown option|unexpected option|unrecognized option|unsupported option)\s+['"]?prefer_states['"]?/iu.test(message)
        || /\bprefer_states\b.*\b(?:not supported|unsupported|unknown)\b/iu.test(message)
        || /^ERR\s+syntax error\b/iu.test(message)
      ) {
        throw unsupportedV0218Error(feature, error);
      }
    } else if (feature === "FLOW.POLICY.SET ARCHIVE") {
      if (
        /(?:flow policy has no option|has no option|unknown option|unrecognized option)\s+['"]?archive['"]?/iu.test(message)
        || /\barchive\b.*\b(?:not supported|unsupported)\b/iu.test(message)
      ) {
        throw unsupportedV0218Error(feature, error);
      }
    } else if (
      /\bunknown command\b|\bunknown opcode\b|\bunsupported command\b|\bnot supported\b/iu.test(message)
    ) {
      throw unsupportedV0218Error(feature, error);
    }
  }
  throw error;
}

function assertNormalizedCommandCapabilities(
  command: string,
  commandArgs: readonly CommandArgument[],
  capabilities: ResolvedNativeCapabilities
): void {
  if (
    command === "FLOW.WORKER_HEARTBEAT"
    || command === "FLOW.WORKER_LEAVE"
    || command === "FLOW.WORKERS"
  ) {
    if (!capabilities.workerHeartbeat) throw unsupportedV0218Error(command);
    return;
  }
  if (
    command === "FLOW.ARCHIVE.STATUS"
    || command === "FLOW.ARCHIVE.GET"
    || command === "FLOW.ARCHIVE.LIST"
    || command === "FLOW.ARCHIVE.RESTORE"
    || command === "FLOW.ARCHIVE.ERASE"
  ) {
    if (!capabilities.flowArchive) throw unsupportedV0218Error(command);
    return;
  }
  if (command === "FLOW.POLICY.SET" && policyArgsHaveArchive(commandArgs)) {
    if (!capabilities.flowArchive) throw unsupportedV0218Error("FLOW.POLICY.SET ARCHIVE");
    return;
  }
  if (command === "FLOW.CLAIM_DUE" && claimArgsHavePreferStates(commandArgs)) {
    if (!capabilities.claimStatePreference) throw unsupportedV0218Error("PREFER_STATES");
  }
}

function policyArgsHaveArchive(args: readonly CommandArgument[]): boolean {
  for (let index = 1; index < args.length; index += 2) {
    const token = optionalText(args[index])?.toUpperCase();
    if (token === "STATE") return false;
    if (token === "ARCHIVE") return true;
  }
  return false;
}

function claimArgsHavePreferStates(args: readonly CommandArgument[]): boolean {
  for (let index = 1; index < args.length; ) {
    const token = optionalText(args[index])?.toUpperCase();
    if (token == null) return false;
    switch (token) {
      case "PREFER_STATES": {
        const count = Number(args[index + 1]);
        return !Number.isSafeInteger(count) || count > 0;
      }
      case "STATES":
      case "PARTITIONS":
      case "PREFER_PARTITIONS": {
        const count = Number(args[index + 1]);
        if (!Number.isSafeInteger(count) || count < 0 || index + 2 + count > args.length) return false;
        index += 2 + count;
        break;
      }
      case "PAYLOAD":
      case "NOPAYLOAD":
        index += 1;
        break;
      case "RECLAIM_EXPIRED":
      case "INCLUDE_STATE": {
        const next = args[index + 1];
        const isBool = next != null && (
          typeof next === "boolean"
          || ["1", "0", "TRUE", "FALSE", "YES", "NO", "ON", "OFF"].includes(asText(next).toUpperCase())
        );
        index += isBool ? 2 : 1;
        break;
      }
      default:
        if (commandTokenIs(args[index], "PREFER_STATES")) return true;
        index += 2;
        break;
    }
  }
  return false;
}

function hasNonEmptyPreferStates(payload: Record<string, unknown>): boolean {
  if (!Object.hasOwn(payload, "prefer_states")) return false;
  const states = payload.prefer_states;
  return !Array.isArray(states) || states.length > 0;
}

function archiveOpcodeName(opcode: number): string {
  switch (opcode) {
    case wire.OPCODES.flowArchiveStatus: return "FLOW.ARCHIVE.STATUS";
    case wire.OPCODES.flowArchiveGet: return "FLOW.ARCHIVE.GET";
    case wire.OPCODES.flowArchiveList: return "FLOW.ARCHIVE.LIST";
    case wire.OPCODES.flowArchiveRestore: return "FLOW.ARCHIVE.RESTORE";
    case wire.OPCODES.flowArchiveErase: return "FLOW.ARCHIVE.ERASE";
    default: return "FLOW.ARCHIVE";
  }
}

function isObjectMap(value: unknown): value is Record<string, unknown> {
  return typeof value === "object"
    && value != null
    && !Array.isArray(value)
    && !Buffer.isBuffer(value)
    && !(value instanceof Uint8Array);
}
