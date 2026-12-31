import type { CommandArgument } from "./internal.js";
import { hasOwnCommandArgument } from "./protocol-array-validation.js";
import * as core from "./protocol-core.js";
import * as wire from "./protocol-constants.js";
import { putNumber, putScalar } from "./protocol-flow-options.js";

/** Default request timeout for `FLOW.ARCHIVE.ERASE` (rewrites packs in S3). */
export const DEFAULT_ARCHIVE_ERASE_TIMEOUT_MS = 60_000;

/** Build the typed native protocol command for ADR-068 S3 Flow archive commands. */
export function flowArchiveCommandPayload(
  command: string,
  args: readonly CommandArgument[]
): wire.ProtocolCommand | undefined {
  if (command === "FLOW.ARCHIVE.STATUS") return archiveStatusPayload(args);
  if (command === "FLOW.ARCHIVE.GET") return archiveGetPayload(args);
  if (command === "FLOW.ARCHIVE.LIST") return archiveListPayload(args);
  if (command === "FLOW.ARCHIVE.RESTORE") return archiveRestorePayload(args);
  if (command === "FLOW.ARCHIVE.ERASE") return archiveErasePayload(args);
  return undefined;
}

function archiveStatusPayload(
  args: readonly CommandArgument[]
): wire.ProtocolCommand | undefined {
  if (args.length === 0) {
    return { opcode: wire.OPCODES.flowArchiveStatus, payload: {} };
  }
  if (args.length !== 2) return undefined;
  if (
    !hasOwnCommandArgument(args, 0, args.length, "FLOW.ARCHIVE.STATUS options")
    || !hasOwnCommandArgument(args, 1, args.length, "FLOW.ARCHIVE.STATUS options")
    || core.optionalText(args[0])?.toUpperCase() !== "OBJECTS"
    || !core.isBoolToken(args[1])
  ) return undefined;
  return {
    opcode: wire.OPCODES.flowArchiveStatus,
    payload: { objects: core.boolArg(args[1]) }
  };
}

function archiveGetPayload(
  args: readonly CommandArgument[]
): wire.ProtocolCommand | undefined {
  if (args.length < 1 || args.length % 2 === 0) return undefined;
  hasOwnCommandArgument(args, 0, args.length, "FLOW.ARCHIVE.GET arguments");
  const payload: Record<string, unknown> = { id: args[0] };
  for (let index = 1; index < args.length; index += 2) {
    hasOwnCommandArgument(args, index, args.length, "FLOW.ARCHIVE.GET options");
    const token = core.optionalText(args[index])?.toUpperCase();
    if (token === "PARTITION") {
      if (!putScalar(payload, "partition_key", args, index + 1, args.length)) return undefined;
    } else if (token === "FROM" || token === "FROM_MS") {
      if (!putNumber(payload, "from_ms", args, index + 1, args.length)) return undefined;
    } else if (token === "TO" || token === "TO_MS") {
      if (!putNumber(payload, "to_ms", args, index + 1, args.length)) return undefined;
    } else if (token === "HISTORY") {
      if (!putNumber(payload, "history", args, index + 1, args.length)) return undefined;
    } else if (token === "MAXBYTES" || token === "MAX_BYTES") {
      if (!putNumber(payload, "max_bytes", args, index + 1, args.length)) return undefined;
    } else {
      return undefined;
    }
  }
  return { opcode: wire.OPCODES.flowArchiveGet, payload };
}

function archiveListPayload(
  args: readonly CommandArgument[]
): wire.ProtocolCommand | undefined {
  if (args.length < 1 || args.length % 2 === 0) return undefined;
  hasOwnCommandArgument(args, 0, args.length, "FLOW.ARCHIVE.LIST arguments");
  const payload: Record<string, unknown> = { type: args[0] };
  for (let index = 1; index < args.length; index += 2) {
    hasOwnCommandArgument(args, index, args.length, "FLOW.ARCHIVE.LIST options");
    const token = core.optionalText(args[index])?.toUpperCase();
    if (token === "PARTITION") {
      if (!putScalar(payload, "partition_key", args, index + 1, args.length)) return undefined;
    } else if (token === "STATE") {
      if (!putScalar(payload, "state", args, index + 1, args.length)) return undefined;
    } else if (token === "FROM" || token === "FROM_MS") {
      if (!putNumber(payload, "from_ms", args, index + 1, args.length)) return undefined;
    } else if (token === "TO" || token === "TO_MS") {
      if (!putNumber(payload, "to_ms", args, index + 1, args.length)) return undefined;
    } else if (token === "LIMIT") {
      if (!putNumber(payload, "limit", args, index + 1, args.length)) return undefined;
    } else if (token === "CURSOR") {
      if (!putScalar(payload, "cursor", args, index + 1, args.length)) return undefined;
    } else {
      return undefined;
    }
  }
  return { opcode: wire.OPCODES.flowArchiveList, payload };
}

function archiveRestorePayload(
  args: readonly CommandArgument[]
): wire.ProtocolCommand | undefined {
  if (args.length < 1 || args.length % 2 === 0) return undefined;
  hasOwnCommandArgument(args, 0, args.length, "FLOW.ARCHIVE.RESTORE arguments");
  const payload: Record<string, unknown> = { id: args[0] };
  for (let index = 1; index < args.length; index += 2) {
    hasOwnCommandArgument(args, index, args.length, "FLOW.ARCHIVE.RESTORE options");
    const token = core.optionalText(args[index])?.toUpperCase();
    if (token === "PARTITION") {
      if (!putScalar(payload, "partition_key", args, index + 1, args.length)) return undefined;
    } else if (token === "FROM" || token === "FROM_MS") {
      if (!putNumber(payload, "from_ms", args, index + 1, args.length)) return undefined;
    } else if (token === "TO" || token === "TO_MS") {
      if (!putNumber(payload, "to_ms", args, index + 1, args.length)) return undefined;
    } else if (token === "RETENTION_TTL_MS" || token === "RETENTION_TTL") {
      if (!putNumber(payload, "retention_ttl_ms", args, index + 1, args.length)) return undefined;
    } else {
      return undefined;
    }
  }
  return { opcode: wire.OPCODES.flowArchiveRestore, payload };
}

function archiveErasePayload(
  args: readonly CommandArgument[]
): wire.ProtocolCommand | undefined {
  if (args.length < 1 || args.length % 2 === 0) return undefined;
  hasOwnCommandArgument(args, 0, args.length, "FLOW.ARCHIVE.ERASE arguments");
  const payload: Record<string, unknown> = { id: args[0] };
  for (let index = 1; index < args.length; index += 2) {
    hasOwnCommandArgument(args, index, args.length, "FLOW.ARCHIVE.ERASE options");
    const token = core.optionalText(args[index])?.toUpperCase();
    if (token === "PARTITION") {
      if (!putScalar(payload, "partition_key", args, index + 1, args.length)) return undefined;
    } else if (token === "FROM" || token === "FROM_MS") {
      if (!putNumber(payload, "from_ms", args, index + 1, args.length)) return undefined;
    } else if (token === "TO" || token === "TO_MS") {
      if (!putNumber(payload, "to_ms", args, index + 1, args.length)) return undefined;
    } else {
      return undefined;
    }
  }
  return {
    minTimeoutMs: DEFAULT_ARCHIVE_ERASE_TIMEOUT_MS,
    opcode: wire.OPCODES.flowArchiveErase,
    payload
  };
}
