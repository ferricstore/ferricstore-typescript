import type { CommandArgument } from "./internal.js";
import { denseCommandArgumentSlice, hasOwnCommandArgument } from "./protocol-array-validation.js";
import * as core from "./protocol-core.js";
import * as wire from "./protocol-constants.js";
import { putNumber } from "./protocol-flow-options.js";

/** Build the typed native protocol command for ADR-067 worker pool commands. */
export function flowWorkerCommandPayload(
  command: string,
  args: readonly CommandArgument[]
): wire.ProtocolCommand | undefined {
  if (command === "FLOW.WORKER_HEARTBEAT") return workerHeartbeatPayload(args);
  if (command === "FLOW.WORKER_LEAVE") return workerLeavePayload(args);
  if (command === "FLOW.WORKERS") return listWorkersPayload(args);
  return undefined;
}

function workerHeartbeatPayload(
  args: readonly CommandArgument[]
): wire.ProtocolCommand | undefined {
  if (args.length < 4) return undefined;
  if (
    !hasOwnCommandArgument(args, 0, args.length, "FLOW.WORKER_HEARTBEAT arguments")
    || !hasOwnCommandArgument(args, 1, args.length, "FLOW.WORKER_HEARTBEAT arguments")
  ) return undefined;
  const payload: Record<string, unknown> = {
    pool: args[0],
    worker: args[1]
  };
  let sawPartitions = false;
  for (let index = 2; index < args.length; ) {
    hasOwnCommandArgument(args, index, args.length, "FLOW.WORKER_HEARTBEAT options");
    const token = core.optionalText(args[index])?.toUpperCase();
    if (token === "TTL" || token === "TTL_MS") {
      if (!putNumber(payload, "ttl_ms", args, index + 1, args.length)) return undefined;
      index += 2;
      continue;
    }
    if (token === "PARTITIONS") {
      if (!hasOwnCommandArgument(args, index + 1, args.length, "FLOW.WORKER_HEARTBEAT options")) {
        return undefined;
      }
      const count = core.safeIntegerNumberArg(args[index + 1]);
      if (!Number.isInteger(count) || count < 0 || index + 2 + count > args.length) {
        return undefined;
      }
      core.setOwnValue(
        payload,
        "partition_keys",
        denseCommandArgumentSlice(args, index + 2, count, "PARTITIONS")
      );
      sawPartitions = true;
      index += 2 + count;
      continue;
    }
    return undefined;
  }
  if (!sawPartitions) return undefined;
  return { opcode: wire.OPCODES.flowWorkerHeartbeat, payload };
}

function workerLeavePayload(
  args: readonly CommandArgument[]
): wire.ProtocolCommand | undefined {
  if (args.length !== 2) return undefined;
  if (
    !hasOwnCommandArgument(args, 0, args.length, "FLOW.WORKER_LEAVE arguments")
    || !hasOwnCommandArgument(args, 1, args.length, "FLOW.WORKER_LEAVE arguments")
  ) return undefined;
  return {
    opcode: wire.OPCODES.flowWorkerLeave,
    payload: { pool: args[0], worker: args[1] }
  };
}

function listWorkersPayload(
  args: readonly CommandArgument[]
): wire.ProtocolCommand | undefined {
  if (args.length !== 1 && args.length !== 3) return undefined;
  if (!hasOwnCommandArgument(args, 0, args.length, "FLOW.WORKERS arguments")) return undefined;
  const payload: Record<string, unknown> = { pool: args[0] };
  if (args.length === 3) {
    if (
      !hasOwnCommandArgument(args, 1, args.length, "FLOW.WORKERS options")
      || core.optionalText(args[1])?.toUpperCase() !== "LIMIT"
      || !putNumber(payload, "limit", args, 2, args.length)
    ) return undefined;
  }
  return { opcode: wire.OPCODES.flowWorkers, payload };
}
