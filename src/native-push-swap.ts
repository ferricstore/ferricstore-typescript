import {
  ConnectionClosedError,
  FerricStoreError,
  RequestNotSentError,
  RequestTimeoutError
} from "./errors.js";
import type { Command, CommandArgument } from "./internal.js";
import type { NativeFeatureCapabilities } from "./native-feature-gates.js";
import { asText, isBoolToken } from "./protocol-core.js";
import {
  buildFlowPushSubscribeCommand,
  buildFlowPushUnsubscribeCommand,
  type ProtocolCommand
} from "./protocol.js";
import {
  maxPreferredPartitionsForStates,
  snapshotPreferredPartitions,
  snapshotPreferredStates,
  validatePreferenceBounds,
  validatePreferWindow,
  type PreferredPartitions,
  type PreferredStates
} from "./claim-preference.js";
import { snapshotWorkerPoolOptions, type WorkerPoolOptions } from "./worker-heartbeat.js";
import type { WorkerPoolCoordinator } from "./worker-pool-coordinator.js";

/**
 * New preference settings for an open {@link FlowPushSubscription}.
 *
 * Calling {@link FlowPushSubscription.updatePreferences} opens a replacement push subscription
 * with `0` initial credits and routes subsequent credit grants to it while keeping the previous
 * subscription open until its remaining credits finish draining. Until those credits are consumed,
 * up to that many Flows may still arrive under the previous preference (preferences are advisory,
 * and draining prevents leaking leased Flows).
 *
 * @example Switch a push subscription to a newly warmed state
 * ```ts
 * async function warmState(jobs: FlowPushSubscription, state: string): Promise<void> {
 *   await jobs.updatePreferences({ preferStates: [state] });
 * }
 * ```
 */
export interface FlowPushPreferenceUpdate {
  /**
   * Partitions to prefer first, or a provider checked before swaps and credit grants. Pass `null`
   * to clear. Cannot be combined with `workerPool`.
   */
  readonly preferPartitions?: PreferredPartitions | null;
  /**
   * States to prefer first (`ferricstore2 0.2.18` or newer), or a provider checked before swaps
   * and credit grants. Pass `null` to clear.
   */
  readonly preferStates?: PreferredStates | null;
  /**
   * How far ahead a preferred Flow may be pulled, in milliseconds. Pass `null` to clear.
   */
  readonly preferWindowMs?: number | null;
}

/** @internal Parsed metadata from a push subscription's base `FLOW.CLAIM_DUE` command. */
export interface ParsedPushClaimBase {
  readonly strippedCommand: readonly CommandArgument[];
  readonly hasRawPreferPartitions: boolean;
  readonly hasRawPreferStates: boolean;
  readonly claimState?: string;
  readonly claimStates?: readonly string[];
  readonly scopePartitions?: readonly string[];
  readonly workerPrefix?: string;
}

/** @internal Mutable preference configuration attached to a `FlowPushSubscription`. */
export interface PushPreferenceState {
  readonly base: ParsedPushClaimBase;
  readonly rawCommand: readonly CommandArgument[];
  readonly hasWorkerPool: boolean;
  managed: boolean;
  preferPartitions?: PreferredPartitions;
  preferStates?: PreferredStates;
  preferWindowMs?: number;
}

/** @internal Per-subscription-ID credit and draining lifecycle state. */
export interface PushSubscriptionState {
  readonly id: bigint;
  active: boolean;
  credits: number;
  inFlightGrants: number;
  closedByServer: boolean;
  unsubscribing: boolean;
}

/** @internal Swap trigger mode: explicit caller update vs coalesced background pool rebalance. */
export type PushSwapMode = "background" | "explicit";

/** @internal Outcome of a preference swap attempt. */
export type PushSwapOutcome = "closed" | "deferred" | "failed" | "noop" | "swapped";

/** @internal Context passed from `FlowPushSubscription` when swapping subscriptions. */
export interface PushSwapContext {
  readonly laneId: number;
  readonly maxBatch: number;
  readonly maxFrameBytes: number;
  readonly capabilities: NativeFeatureCapabilities;
  readonly preferenceState: PushPreferenceState;
  readonly workerPool?: WorkerPoolCoordinator;
  readonly isClosed: () => boolean;
  readonly getPreferenceKey: () => string;
  readonly needsDrainingSlot: () => boolean;
  readonly waitForDrainingSlot: () => Promise<boolean>;
  readonly markBackgroundSwapDeferred: () => void;
  readonly onSwapNoopOrSucceeded: () => void;
  readonly allocateAndRegister: () => PushSubscriptionState;
  readonly forgetSub: (id: bigint) => void;
  readonly unsubscribeUnknownOutcome: (id: bigint) => void;
  readonly swapActive: (newSub: PushSubscriptionState, key: string) => PushSubscriptionState;
  readonly keepDraining: (oldSub: PushSubscriptionState) => void;
  readonly unsubscribeImmediately: (oldSub: PushSubscriptionState) => Promise<void>;
  readonly executeProtocolCommand: (command: ProtocolCommand, laneId?: number) => Promise<unknown>;
  readonly emitBackgroundSwapWarningOnce: (message: string, error: unknown) => void;
}

/** Parse a `FLOW.CLAIM_DUE` command with option-arity awareness. */
export function parsePushClaimBase(claimCommand: Command): ParsedPushClaimBase {
  const first = claimCommand[0];
  const second = claimCommand[1];
  if (claimCommand.length < 2 || first === undefined || second === undefined) {
    return {
      strippedCommand: [...claimCommand],
      hasRawPreferPartitions: false,
      hasRawPreferStates: false
    };
  }
  const stripped: CommandArgument[] = [first, second];
  let hasRawPreferPartitions = false;
  let hasRawPreferStates = false;
  let claimState: string | undefined;
  let claimStates: string[] | undefined;
  let scopePartitions: string[] | undefined;
  let workerPrefix: string | undefined;

  for (let index = 2; index < claimCommand.length; ) {
    const current = claimCommand[index];
    const token = asText(current).toUpperCase();
    if (token === "PREFER_PARTITIONS" || token === "PREFER_STATES") {
      if (token === "PREFER_PARTITIONS") hasRawPreferPartitions = true;
      else hasRawPreferStates = true;
      const count = parseCount(claimCommand[index + 1]);
      if (count == null || index + 2 + count > claimCommand.length) {
        stripped.push(...claimCommand.slice(index));
        break;
      }
      index += 2 + count;
      continue;
    }
    if (token === "PREFER_WINDOW_MS") {
      if (index + 2 > claimCommand.length) {
        stripped.push(...claimCommand.slice(index));
        break;
      }
      index += 2;
      continue;
    }
    if (token === "STATES" || token === "PARTITIONS") {
      const count = parseCount(claimCommand[index + 1]);
      if (count == null || index + 2 + count > claimCommand.length) {
        stripped.push(...claimCommand.slice(index));
        break;
      }
      const slice = claimCommand.slice(index, index + 2 + count);
      stripped.push(...slice);
      const values = slice.slice(2).map((item) => asText(item));
      if (token === "STATES") {
        claimStates = claimStates == null ? values : [...claimStates, ...values];
      } else {
        scopePartitions = values;
      }
      index += 2 + count;
      continue;
    }
    if (token === "PAYLOAD" || token === "NOPAYLOAD") {
      stripped.push(current);
      index += 1;
      continue;
    }
    if (token === "RECLAIM_EXPIRED" || token === "INCLUDE_STATE") {
      const nextValue = claimCommand[index + 1];
      if (index + 1 < claimCommand.length && isBoolToken(nextValue)) {
        stripped.push(current, nextValue);
        index += 2;
      } else {
        stripped.push(current);
        index += 1;
      }
      continue;
    }
    if (index + 1 < claimCommand.length) {
      const value = claimCommand[index + 1];
      stripped.push(current, value);
      if (token === "WORKER") {
        workerPrefix = asText(value);
      } else if (token === "STATE") {
        const text = asText(value);
        if (claimStates != null) {
          claimStates = [...claimStates, text];
        } else if (claimState != null) {
          claimStates = [claimState, text];
          claimState = undefined;
        } else {
          claimState = text;
        }
      } else if (token === "PARTITION") {
        const text = asText(value);
        if (text.toUpperCase() !== "ANY") scopePartitions = [text];
      }
      index += 2;
    } else {
      stripped.push(current);
      index += 1;
    }
  }

  return {
    strippedCommand: stripped,
    hasRawPreferPartitions,
    hasRawPreferStates,
    ...(claimState == null ? {} : { claimState }),
    ...(claimStates == null ? {} : { claimStates }),
    ...(scopePartitions == null ? {} : { scopePartitions }),
    ...(workerPrefix == null ? {} : { workerPrefix })
  };
}

/** Validate and capture initial push preference options. */
export function createPushPreferenceState(options: {
  readonly claimCommand: Command;
  readonly preferPartitions?: PreferredPartitions;
  readonly preferStates?: PreferredStates;
  readonly preferWindowMs?: number;
  readonly workerPool?: WorkerPoolOptions;
}): {
  readonly state: PushPreferenceState;
  readonly validatedPool?: WorkerPoolOptions;
  readonly defaultWorkerName: string;
} {
  const base = parsePushClaimBase(options.claimCommand);
  let validatedPool: WorkerPoolOptions | undefined;
  if (options.workerPool != null) {
    if (options.preferPartitions != null) {
      throw new TypeError("workerPool and preferPartitions are mutually exclusive");
    }
    if (base.hasRawPreferPartitions) {
      throw new TypeError("workerPool and claimCommand PREFER_PARTITIONS are mutually exclusive");
    }
    validatedPool = snapshotWorkerPoolOptions(options.workerPool);
  }
  const hasWorkerPool = validatedPool != null;
  validatePreferWindow(
    options.preferPartitions ?? (base.hasRawPreferPartitions ? true : undefined),
    options.preferWindowMs,
    options.preferStates ?? (base.hasRawPreferStates ? true : undefined),
    hasWorkerPool
  );
  const preferPartitions = options.preferPartitions == null || typeof options.preferPartitions === "function"
    ? options.preferPartitions
    : snapshotPreferredPartitions(options.preferPartitions);
  const preferStates = options.preferStates == null || typeof options.preferStates === "function"
    ? options.preferStates
    : snapshotPreferredStates(options.preferStates);
  if (Array.isArray(preferPartitions) || Array.isArray(preferStates)) {
    validatePreferenceBounds(
      Array.isArray(preferPartitions) ? preferPartitions : [],
      Array.isArray(preferStates) ? preferStates : [],
      base.claimState,
      base.claimStates
    );
  }
  const managed = options.preferPartitions != null
    || options.preferStates != null
    || options.preferWindowMs != null
    || hasWorkerPool;
  const state: PushPreferenceState = {
    base,
    rawCommand: [...options.claimCommand],
    hasWorkerPool,
    managed,
    ...(preferPartitions == null ? {} : { preferPartitions }),
    ...(preferStates == null ? {} : { preferStates }),
    ...(options.preferWindowMs == null ? {} : { preferWindowMs: options.preferWindowMs })
  };
  const defaultWorkerName = base.workerPrefix ?? "push";
  return { state, ...(validatedPool == null ? {} : { validatedPool }), defaultWorkerName };
}

/** Apply an explicit preference update onto an open push subscription's config. */
export function applyPushPreferenceUpdate(
  state: PushPreferenceState,
  update: FlowPushPreferenceUpdate
): void {
  if (update.preferPartitions !== undefined && update.preferPartitions !== null && state.hasWorkerPool) {
    throw new TypeError("workerPool and preferPartitions are mutually exclusive");
  }
  const nextPartitions = update.preferPartitions === undefined
    ? state.preferPartitions
    : update.preferPartitions === null
      ? undefined
      : typeof update.preferPartitions === "function"
        ? update.preferPartitions
        : snapshotPreferredPartitions(update.preferPartitions);
  const nextStates = update.preferStates === undefined
    ? state.preferStates
    : update.preferStates === null
      ? undefined
      : typeof update.preferStates === "function"
        ? update.preferStates
        : snapshotPreferredStates(update.preferStates);
  const nextWindow = update.preferWindowMs === null
    ? undefined
    : (update.preferWindowMs ?? state.preferWindowMs);
  validatePreferWindow(nextPartitions, nextWindow, nextStates, state.hasWorkerPool);
  if (Array.isArray(nextPartitions) || Array.isArray(nextStates)) {
    validatePreferenceBounds(
      Array.isArray(nextPartitions) ? nextPartitions : [],
      Array.isArray(nextStates) ? nextStates : [],
      state.base.claimState,
      state.base.claimStates
    );
  }
  state.managed = true;
  state.preferPartitions = nextPartitions;
  state.preferStates = nextStates;
  state.preferWindowMs = nextWindow;
}

/** Build the effective `FLOW.CLAIM_DUE` command and deterministic change key. */
export function buildEffectivePushClaimCommand(
  state: PushPreferenceState,
  poolPartitions?: readonly string[]
): { readonly command: Command; readonly key: string } {
  if (!state.managed) {
    return { command: [...state.rawCommand], key: "raw" };
  }
  const rawStates = typeof state.preferStates === "function" ? state.preferStates() : state.preferStates;
  const states = rawStates == null
    ? []
    : typeof state.preferStates === "function"
      ? snapshotPreferredStates(rawStates)
      : rawStates;

  const scopePartitions = state.base.scopePartitions;
  let partitions: readonly string[];
  if (state.hasWorkerPool) {
    const assigned = poolPartitions ?? [];
    const scoped = scopePartitions == null
      ? assigned
      : assigned.filter((partition) => scopePartitions.includes(partition));
    partitions = scoped.slice(0, maxPreferredPartitionsForStates(states.length));
  } else {
    const rawPartitions = typeof state.preferPartitions === "function"
      ? state.preferPartitions()
      : state.preferPartitions;
    const validated = rawPartitions == null
      ? []
      : typeof state.preferPartitions === "function"
        ? snapshotPreferredPartitions(rawPartitions)
        : rawPartitions;
    partitions = scopePartitions == null
      ? validated
      : validated.filter((partition) => scopePartitions.includes(partition));
  }

  validatePreferenceBounds(partitions, states, state.base.claimState, state.base.claimStates);
  const command: CommandArgument[] = [...state.base.strippedCommand];
  if (partitions.length > 0) command.push("PREFER_PARTITIONS", partitions.length, ...partitions);
  if (states.length > 0) command.push("PREFER_STATES", states.length, ...states);
  if ((partitions.length > 0 || states.length > 0) && state.preferWindowMs != null) {
    command.push("PREFER_WINDOW_MS", state.preferWindowMs);
  }
  const key = JSON.stringify([partitions, states, state.preferWindowMs ?? null]);
  return { command, key };
}

/** Whether dynamic provider functions are configured on this push subscription. */
export function hasDynamicPushPreferences(state: PushPreferenceState): boolean {
  return typeof state.preferPartitions === "function" || typeof state.preferStates === "function";
}

/**
 * Whether a failed `FLOW.PUSH.SUBSCRIBE` had an unknown server outcome (timeout or abort where the
 * request may have reached the server on a still-open connection), so a best-effort
 * `FLOW.PUSH.UNSUBSCRIBE` must be dispatched to prevent leaking a connection subscription slot.
 */
export function shouldUnsubscribeUnknownSubscribeOutcome(
  error: unknown,
  isUnavailable: () => boolean
): boolean {
  if (isUnavailable()) return false;
  if (error instanceof ConnectionClosedError || error instanceof RequestNotSentError) {
    return false;
  }
  if (error instanceof RequestTimeoutError) {
    return error.requestDisposition !== "unsent";
  }
  if (error instanceof Error && (error.name === "AbortError" || error.name === "TimeoutError")) {
    return true;
  }
  return false;
}

/**
 * Open a replacement push subscription with `0` initial credits and install it as `active` so all
 * subsequent `grantCredits` go to it. Keep the old subscription open in `draining` while it still
 * has `credits > 0` or `inFlightGrants > 0`; unsubscribe it immediately only when both are `0`.
 */
export async function executePushPreferenceSwap(
  ctx: PushSwapContext,
  mode: PushSwapMode
): Promise<PushSwapOutcome> {
  const rethrow = mode === "explicit";
  if (ctx.isClosed()) {
    if (rethrow) throw new FerricStoreError("flow push subscription is closed");
    return "closed";
  }

  let next = evaluateNextPreference(ctx, rethrow);
  if (next == null) return "failed";
  if (next.key === ctx.getPreferenceKey()) {
    ctx.onSwapNoopOrSucceeded();
    return "noop";
  }

  while (!ctx.isClosed() && ctx.needsDrainingSlot()) {
    if (mode === "background") {
      // Never block background pool heartbeats or the swap queue when draining slots are full.
      ctx.markBackgroundSwapDeferred();
      return "deferred";
    }
    const ready = await ctx.waitForDrainingSlot();
    if (ctx.isClosed()) {
      throw new FerricStoreError("flow push subscription is closed");
    }
    next = evaluateNextPreference(ctx, rethrow);
    if (next == null) return "failed";
    if (next.key === ctx.getPreferenceKey()) {
      ctx.onSwapNoopOrSucceeded();
      return "noop";
    }
    if (!ready && ctx.needsDrainingSlot()) {
      throw new FerricStoreError("timed out waiting for a draining push subscription slot to free");
    }
  }

  if (ctx.isClosed()) {
    if (rethrow) throw new FerricStoreError("flow push subscription is closed");
    return "closed";
  }

  const newSub = ctx.allocateAndRegister();
  try {
    const subscribeCmd = buildFlowPushSubscribeCommand(
      newSub.id,
      0,
      ctx.maxBatch,
      next.command,
      ctx.maxFrameBytes,
      ctx.capabilities
    );
    await ctx.executeProtocolCommand(subscribeCmd, ctx.laneId);
  } catch (error) {
    ctx.forgetSub(newSub.id);
    if (shouldUnsubscribeUnknownSubscribeOutcome(error, ctx.isClosed)) {
      ctx.unsubscribeUnknownOutcome(newSub.id);
    }
    if (rethrow) throw error;
    ctx.emitBackgroundSwapWarningOnce(
      "push subscription preference swap failed; keeping current subscription",
      error
    );
    return "failed";
  }

  if (ctx.isClosed()) {
    ctx.forgetSub(newSub.id);
    try {
      await ctx.executeProtocolCommand(buildFlowPushUnsubscribeCommand(newSub.id), ctx.laneId);
    } catch {
      // Best-effort cleanup after concurrent close.
    }
    return "closed";
  }

  const oldSub = ctx.swapActive(newSub, next.key);
  ctx.onSwapNoopOrSucceeded();
  if (oldSub.closedByServer || oldSub.unsubscribing) return "swapped";

  if (oldSub.inFlightGrants === 0 && oldSub.credits <= 0) {
    // Old subscription already has zero credits and no in-flight grants; unsubscribe immediately.
    await ctx.unsubscribeImmediately(oldSub);
    return "swapped";
  }

  ctx.keepDraining(oldSub);
  return "swapped";
}

function evaluateNextPreference(
  ctx: PushSwapContext,
  rethrow: boolean
): { readonly command: Command; readonly key: string } | undefined {
  try {
    return buildEffectivePushClaimCommand(ctx.preferenceState, ctx.workerPool?.assignedPartitions);
  } catch (error) {
    if (rethrow) throw error;
    ctx.emitBackgroundSwapWarningOnce(
      "push subscription preference evaluation failed; keeping current subscription",
      error
    );
    return undefined;
  }
}

function parseCount(value: CommandArgument | undefined): number | undefined {
  if (value == null) return undefined;
  const parsed = Number(asText(value));
  return Number.isInteger(parsed) && parsed >= 0 ? parsed : undefined;
}
