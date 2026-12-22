import type { CommandArgument } from "./internal.js";
import * as core from "./protocol-core.js";
import * as wire from "./protocol-constants.js";
import { denseCommandArgumentTail } from "./protocol-array-validation.js";
import { parseFlowOptions } from "./protocol-flow-options.js";
import { claimedManyItems, findItemToken } from "./protocol-flow-items.js";
import { flowLeaseMutationPayload } from "./protocol-flow.js";

const RELEASE_OPTIONS = new Set(["FENCING", "NOW", "PARTITION", "RUN_AT", "REASON"]);

/** Build a `FLOW.RELEASE`. Neither release has a compact form. */
export function flowReleasePayload(args: readonly CommandArgument[]): wire.ProtocolCommand | undefined {
  return flowLeaseMutationPayload(wire.OPCODES.flowRelease, args, RELEASE_OPTIONS);
}

/** Build a `FLOW.RELEASE_MANY`. */
export function flowReleaseManyPayload(args: readonly CommandArgument[]): wire.ProtocolCommand | undefined {
  if (args.length < 2) return undefined;
  const partition = core.asText(args[0]);
  const itemsIndex = findItemToken(args, 1);
  if (itemsIndex < 0) return undefined;
  const options = parseFlowOptions(args, 1, itemsIndex, {
    allowed: new Set(["NOW", "INDEPENDENT", "RUN_AT", "REASON"])
  });
  if (options == null) return undefined;
  const mixed = partition.toUpperCase() === "MIXED";
  const rawItems = denseCommandArgumentTail(args, itemsIndex + 1, "ITEMS");
  const width = mixed ? 4 : 3;
  if (rawItems.length === 0 || rawItems.length % width !== 0) return undefined;
  const payload: Record<string, unknown> = { ...options, items: claimedManyItems(rawItems, width) };
  if (!mixed) payload.partition_key = partition;
  return { opcode: wire.OPCODES.flowReleaseMany, payload };
}
