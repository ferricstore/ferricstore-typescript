import { snapshotOwnStringArray } from "./string-array-snapshot.js";
import type { CommandArgument } from "./internal.js";

/**
 * The partitions a worker takes from first: a list, best first, or a function that is asked before
 * each claim.
 *
 * @example Prefer the customers whose data is in memory
 * ```ts
 * const cache = new Map<string, unknown>([["customer-42", {}]]);
 * const preferPartitions: PreferredPartitions = () => [...cache.keys()].slice(0, 16);
 * const worker = queue.worker({ partitionKey: "ANY", preferPartitions });
 * ```
 */
export type PreferredPartitions = readonly string[] | (() => readonly string[]);

/** The partitions one claim takes Flows from first. */
export interface ClaimPreference {
  readonly preferPartitions?: readonly string[];
  readonly preferWindowMs?: number;
}

/** Add what a claim prefers; an empty list prefers nothing. */
export function appendClaimPreference(args: CommandArgument[], options: ClaimPreference): void {
  validatePreferWindow(options.preferPartitions, options.preferWindowMs);
  if (options.preferPartitions == null) return;
  const partitions = snapshotPreferredPartitions(options.preferPartitions);
  if (partitions.length === 0) return;
  args.push("PREFER_PARTITIONS", partitions.length, ...partitions);
  if (options.preferWindowMs != null) args.push("PREFER_WINDOW_MS", options.preferWindowMs);
}

export function snapshotPreferredPartitions(partitions: readonly string[]): readonly string[] {
  if (!Array.isArray(partitions)) throw new TypeError("preferPartitions must be an array of strings");
  const snapshot = snapshotOwnStringArray(partitions as readonly string[], "preferPartitions");
  if (snapshot.includes("")) throw new TypeError("preferPartitions must not hold an empty name");
  return snapshot;
}

export function validatePreferWindow(partitions: unknown, windowMs: unknown): void {
  if (windowMs == null) return;
  if (typeof windowMs !== "number" || !Number.isSafeInteger(windowMs) || windowMs <= 0) {
    throw new TypeError("preferWindowMs must be a positive safe integer");
  }
  if (partitions == null) throw new TypeError("preferWindowMs requires preferPartitions");
}

/**
 * What a worker prefers in its next claim. `within` are the partitions of a
 * claim narrower than the worker's own, which can prefer only among those.
 */
export function workerClaimPreference(
  worker: { readonly preferPartitions?: PreferredPartitions; readonly preferWindowMs?: number },
  within?: readonly string[]
): ClaimPreference {
  const { preferPartitions, preferWindowMs } = worker;
  const asked = typeof preferPartitions === "function" ? preferPartitions() : preferPartitions;
  if (asked == null) return {};
  const validated = typeof preferPartitions === "function" ? snapshotPreferredPartitions(asked) : asked;
  const partitions = within == null ? validated : validated.filter((partition) => within.includes(partition));
  // A function may have nothing to prefer right now.
  return partitions.length === 0 ? {} : { preferPartitions: partitions, preferWindowMs };
}
