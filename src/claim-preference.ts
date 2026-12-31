import { snapshotOwnStringArray } from "./string-array-snapshot.js";
import type { CommandArgument } from "./internal.js";

/** Maximum preferred partitions or preferred states on a single claim. */
export const MAX_CLAIM_PREFERENCE_ITEMS = 16;
/** Maximum product `max(1, preferPartitions.length) * max(1, preferStates.length)`. */
export const MAX_CLAIM_PREFERENCE_PRODUCT = 64;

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

/**
 * The states a worker takes from first: a list, best first, or a function that is asked before
 * each claim (`ferricstore2 0.2.18` or newer).
 *
 * @example Prefer the step whose model is currently warm
 * ```ts
 * let warmStep = "draw";
 * const preferStates: PreferredStates = () => [warmStep];
 * const worker = workflow.worker({ partitionKey: "ANY", preferStates });
 * ```
 */
export type PreferredStates = readonly string[] | (() => readonly string[]);

/** The partitions and states one claim takes Flows from first. */
export interface ClaimPreference {
  readonly preferPartitions?: readonly string[];
  readonly preferStates?: readonly string[];
  readonly preferWindowMs?: number;
}

/** Add what a claim prefers; an empty list prefers nothing. */
export function appendClaimPreference(
  args: CommandArgument[],
  options: ClaimPreference & { readonly state?: string; readonly states?: readonly string[] }
): void {
  validatePreferWindow(options.preferPartitions, options.preferWindowMs, options.preferStates);
  const partitions = options.preferPartitions == null
    ? []
    : snapshotPreferredPartitions(options.preferPartitions);
  const states = options.preferStates == null
    ? []
    : snapshotPreferredStates(options.preferStates);
  validatePreferenceBounds(partitions, states, options.state, options.states);
  if (partitions.length === 0 && states.length === 0) return;
  if (partitions.length > 0) args.push("PREFER_PARTITIONS", partitions.length, ...partitions);
  if (states.length > 0) args.push("PREFER_STATES", states.length, ...states);
  if (options.preferWindowMs != null) args.push("PREFER_WINDOW_MS", options.preferWindowMs);
}

export function snapshotPreferredPartitions(partitions: readonly string[]): readonly string[] {
  if (!Array.isArray(partitions)) throw new TypeError("preferPartitions must be an array of strings");
  const snapshot = snapshotOwnStringArray(partitions as readonly string[], "preferPartitions");
  if (snapshot.includes("")) throw new TypeError("preferPartitions must not hold an empty name");
  if (snapshot.length > MAX_CLAIM_PREFERENCE_ITEMS) {
    throw new RangeError(`preferPartitions accepts at most ${MAX_CLAIM_PREFERENCE_ITEMS} partition names`);
  }
  return snapshot;
}

export function snapshotPreferredStates(states: readonly string[]): readonly string[] {
  if (!Array.isArray(states)) throw new TypeError("preferStates must be an array of strings");
  const snapshot = snapshotOwnStringArray(states as readonly string[], "preferStates");
  if (snapshot.length > MAX_CLAIM_PREFERENCE_ITEMS) {
    throw new RangeError(`preferStates accepts at most ${MAX_CLAIM_PREFERENCE_ITEMS} state names`);
  }
  const seen = new Set<string>();
  for (const state of snapshot) {
    if (state.length === 0) throw new TypeError("preferStates must not hold an empty name");
    if (state === "running") throw new TypeError('preferStates must not contain "running"');
    if (state.toLowerCase() === "any") throw new TypeError('preferStates must not contain "any"');
    if (seen.has(state)) throw new TypeError(`preferStates must not contain duplicate state ${JSON.stringify(state)}`);
    seen.add(state);
  }
  return snapshot;
}

export function validatePreferenceBounds(
  preferPartitions: readonly string[],
  preferStates: readonly string[],
  claimState?: string,
  claimStates?: readonly string[]
): void {
  const product = Math.max(1, preferPartitions.length) * Math.max(1, preferStates.length);
  if (product > MAX_CLAIM_PREFERENCE_PRODUCT) {
    throw new RangeError(
      `preferPartitions length (${preferPartitions.length}) times preferStates length (${preferStates.length}) exceeds maximum ${MAX_CLAIM_PREFERENCE_PRODUCT}`
    );
  }
  if (preferStates.length === 0) return;
  const allowed = claimStates != null
    ? new Set(claimStates)
    : claimState != null && claimState.toLowerCase() !== "any"
      ? new Set([claimState])
      : undefined;
  if (allowed == null) return;
  for (const state of preferStates) {
    if (!allowed.has(state)) {
      throw new RangeError(`preferStates entry ${JSON.stringify(state)} is not in the claim's states`);
    }
  }
}

export function validatePreferWindow(
  partitions: unknown,
  windowMs: unknown,
  states?: unknown,
  hasWorkerPool = false
): void {
  if (windowMs == null) return;
  if (typeof windowMs !== "number" || !Number.isSafeInteger(windowMs) || windowMs <= 0) {
    throw new TypeError("preferWindowMs must be a positive safe integer");
  }
  if (partitions == null && states == null && !hasWorkerPool) {
    throw new TypeError("preferWindowMs requires preferPartitions or preferStates");
  }
}

/** Maximum number of preferred partitions that fit beside `preferStatesCount` preferred states. */
export function maxPreferredPartitionsForStates(preferStatesCount: number): number {
  return Math.min(
    MAX_CLAIM_PREFERENCE_ITEMS,
    Math.floor(MAX_CLAIM_PREFERENCE_PRODUCT / Math.max(1, preferStatesCount))
  );
}

/**
 * What a worker prefers in its next claim. `within` are the partitions of a claim narrower than
 * the worker's own, and `withinStates` are the states of a narrower workflow claim.
 */
export function workerClaimPreference(
  worker: {
    readonly preferPartitions?: PreferredPartitions;
    readonly preferStates?: PreferredStates;
    readonly preferWindowMs?: number;
  },
  within?: readonly string[],
  withinStates?: readonly string[],
  poolPartitions?: readonly string[]
): ClaimPreference {
  const { preferPartitions, preferStates, preferWindowMs } = worker;
  const askedStates = typeof preferStates === "function" ? preferStates() : preferStates;
  const validatedStates = askedStates == null
    ? []
    : typeof preferStates === "function"
      ? snapshotPreferredStates(askedStates)
      : askedStates;
  const states = withinStates == null
    ? validatedStates
    : validatedStates.filter((state) => withinStates.includes(state));

  let partitions: readonly string[];
  if (poolPartitions != null) {
    const scoped = within == null
      ? poolPartitions
      : poolPartitions.filter((partition) => within.includes(partition));
    partitions = scoped.slice(0, maxPreferredPartitionsForStates(states.length));
  } else {
    const askedPartitions = typeof preferPartitions === "function" ? preferPartitions() : preferPartitions;
    const validatedPartitions = askedPartitions == null
      ? []
      : typeof preferPartitions === "function"
        ? snapshotPreferredPartitions(askedPartitions)
        : askedPartitions;
    partitions = within == null
      ? validatedPartitions
      : validatedPartitions.filter((partition) => within.includes(partition));
  }

  validatePreferenceBounds(partitions, states);
  if (partitions.length === 0 && states.length === 0) return {};
  return {
    ...(partitions.length === 0 ? {} : { preferPartitions: partitions }),
    ...(states.length === 0 ? {} : { preferStates: states }),
    ...(preferWindowMs == null ? {} : { preferWindowMs })
  };
}
