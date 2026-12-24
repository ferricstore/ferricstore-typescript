import type { ChildSpec, ClaimedItem, MaxActiveMs, StateMeta } from "./types.js";
import type { CommandArgument } from "./internal.js";

const OUTCOME_BRAND = Symbol("ferricstore.outcome");
const ALREADY_APPLIED_BRAND = Symbol("ferricstore.alreadyApplied");
const REPLAYED_STEP_BRAND = Symbol("ferricstore.replayedStep");
const WAIT_FOR_CHILDREN_BRAND = Symbol("ferricstore.waitForChildren");

/**
 * What a handler decides about its Flow: {@link transition}, {@link complete}, {@link retry},
 * {@link fail} or {@link release}.
 *
 * @example One handler, three ends
 * ```ts
 * async function send(job: QueueJob): Promise<Outcome> {
 *   if (!job.payload) return fail({ error: "no address" });
 *   await sendEmail(job.id, "Hello");
 *   return complete({ result: "sent" });
 * }
 * await queue.worker().runOnce(send);
 * ```
 */
export type Outcome = TransitionOutcome | CompleteOutcome | RetryOutcome | FailOutcome | ReleaseOutcome;

/**
 * Tells the worker that the handler has already moved the Flow, so there is nothing left to do.
 *
 * {@link WorkflowContext.advance} returns it; return it from the handler.
 *
 * @example Move on, then let go
 * ```ts
 * new WorkflowClient(client).workflow({ type: "order" })
 *   .state("queued", async (ctx) => await ctx.advance("pack"));
 * ```
 */
export interface AlreadyAppliedOutcome {
  /** The Flow with its new tokens. */
  readonly job: ClaimedItem;
  /** Always `"already_applied"`. */
  readonly kind: "already_applied";
}

/**
 * A step that ran now: its result is stored and the Flow is at the next step.
 *
 * Returning it from the handler ends this turn; the worker goes on with the next step's handler.
 *
 * @typeParam TResult - The type of the step's result.
 *
 * @example Charge, then let the next state's handler go on
 * ```ts
 * new WorkflowClient(client).workflow({ type: "order" }).state("queued", async (ctx) => {
 *   const step = await ctx.step({ name: "charge", toState: "pack", run: () => chargeCard(ctx.id, 1_999) });
 *   return step.applied ? step : transition("pack");
 * });
 * ```
 */
export interface AppliedStepOutcome<TResult> extends AlreadyAppliedOutcome {
  /** Always `true`. A stored result has `false`. */
  readonly applied: true;
  /** What the work returned. */
  readonly result: TResult;
}

/**
 * A step that had run before: its stored result, and the work was not done again.
 *
 * The Flow did not move now, so go on in the handler.
 *
 * @typeParam TResult - The type of the step's result.
 *
 * @example Notice a repeated attempt
 * ```ts
 * new WorkflowClient(client).workflow({ type: "order" }).state("queued", async (ctx) => {
 *   const step = await ctx.step({ name: "charge", toState: "pack", run: () => chargeCard(ctx.id, 1_999) });
 *   if (!step.applied) console.log("was charged before", step.result.id);
 *   return transition("ship");
 * });
 * ```
 */
export interface ReplayedStepResult<TResult> {
  /** Always `false`. */
  readonly applied: false;
  /** The Flow with its current tokens. */
  readonly job: ClaimedItem;
  /** What the work returned the first time. */
  readonly result: TResult;
}

/**
 * What {@link WorkflowContext.step} gives back: a step that ran now, or the stored result of an
 * earlier one. `applied` tells which.
 *
 * @typeParam TResult - The type of the step's result.
 *
 * @example Use the result either way
 * ```ts
 * new WorkflowClient(client).workflow({ type: "order" }).state("queued", async (ctx) => {
 *   const charge: WorkflowStepResult<{ id: string }> = await ctx.step({
 *     name: "charge",
 *     toState: "pack",
 *     run: () => chargeCard(ctx.id, 1_999)
 *   });
 *   return transition("ship", { values: { chargeId: charge.result.id } });
 * });
 * ```
 */
export type WorkflowStepResult<TResult> = AppliedStepOutcome<TResult> | ReplayedStepResult<TResult>;

/**
 * What a handler can store with its Flow while it moves on. Part of most outcomes.
 *
 * @example Leave a result for the next step
 * ```ts
 * const stored: NamedValueMutation = {
 *   values: { chargeId: "ch_123" },
 *   attributesMerge: { paid: true }
 * };
 * const next = transition("ship", stored);
 * ```
 */
export interface NamedValueMutation {
  /** Named values to store, each encoded by the codec. */
  values?: Record<string, unknown>;
  /** Named values that point at bytes stored in the same partition: name to reference. */
  valueRefs?: Record<string, string>;
  /** Names of values to take away. */
  dropValues?: string[];
  /**
   * Names that may replace a value that is there. Without it, a name that is already set refuses
   * the change.
   */
  overrideValues?: string[];
  /** Attributes to set. Others stay as they are. */
  attributesMerge?: Record<string, CommandArgument>;
  /** Names of attributes to remove. */
  attributesDelete?: string[];
  /** Facts about the state the Flow goes to. */
  stateMeta?: StateMeta;
}

/**
 * "Move the Flow to another state." Made by {@link transition}.
 *
 * @example Look at a decision in a test
 * ```ts
 * const outcome: TransitionOutcome = transition("ship", { runAtMs: Date.now() + 3_600_000 });
 * console.log(outcome.toState); // "ship"
 * ```
 */
export interface TransitionOutcome extends NamedValueMutation {
  /** Always `"transition"`. */
  readonly kind: "transition";
  /** The state it goes to. */
  readonly toState: string;
  /** A new payload for the next step. Unchanged by default. */
  readonly payload?: unknown;
  /** A new priority: 0, 1 or 2. Unchanged by default. */
  readonly priority?: number;
  /** Not before this time, in milliseconds since 1970. Now by default. */
  readonly runAtMs?: number;
}

/**
 * "The Flow is done." Made by {@link complete}.
 *
 * @example Look at a decision in a test
 * ```ts
 * const outcome: CompleteOutcome = complete({ result: { sent: true } });
 * console.log(outcome.result);
 * ```
 */
export interface CompleteOutcome extends NamedValueMutation {
  /** Always `"complete"`. */
  readonly kind: "complete";
  /** A new payload. Unchanged by default. */
  readonly payload?: unknown;
  /** What came out, encoded by the codec. */
  readonly result?: unknown;
  /** Keep the finished Flow this long, in milliseconds, in place of its retention. */
  readonly ttlMs?: number;
}

/**
 * "This attempt failed, try again later." Made by {@link retry}.
 *
 * @example Look at a decision in a test
 * ```ts
 * const outcome: RetryOutcome = retry({ error: "mail server is busy" });
 * console.log(outcome.kind); // "retry"
 * ```
 */
export interface RetryOutcome extends NamedValueMutation {
  /** Always `"retry"`. */
  readonly kind: "retry";
  /** What went wrong, encoded by the codec. */
  readonly error?: unknown;
  /** A new payload for the next attempt. Unchanged by default. */
  readonly payload?: unknown;
  /** Try again at this time, in milliseconds since 1970, in place of the policy's wait. */
  readonly runAtMs?: number;
}

/**
 * "The Flow cannot be done." Made by {@link fail}.
 *
 * @example Look at a decision in a test
 * ```ts
 * const outcome: FailOutcome = fail({ error: "unknown address" });
 * console.log(outcome.error);
 * ```
 */
export interface FailOutcome extends NamedValueMutation {
  /** Always `"fail"`. */
  readonly kind: "fail";
  /** What went wrong, encoded by the codec. */
  readonly error?: unknown;
  /** A new payload. Unchanged by default. */
  readonly payload?: unknown;
  /** Keep the failed Flow this long, in milliseconds, in place of its retention. */
  readonly ttlMs?: number;
}

/**
 * "Somebody else should do this." Made by {@link release}. Counts as no attempt. Needs ferricstore2
 * 0.2.11 or newer.
 *
 * @example Look at a decision in a test
 * ```ts
 * const outcome: ReleaseOutcome = release({ reason: "needs a GPU" });
 * console.log(outcome.reason);
 * ```
 */
export interface ReleaseOutcome {
  /** Always `"release"`. */
  readonly kind: "release";
  /** Why the worker hands the Flow back: 1 to 64 bytes, kept in the history. */
  readonly reason?: string;
  /** When the Flow is due again. At once by default. */
  readonly runAtMs?: number;
}

/**
 * "Start these Flows, and wait for them." Made by {@link waitForChildren}.
 *
 * @example Look at a decision in a test
 * ```ts
 * const outcome: WaitForChildrenOutcome = waitForChildren(
 *   [{ id: "film-7:480p", type: "encode" }],
 *   { waitState: "waiting-for-sizes", success: "publish", failure: "clean-up" }
 * );
 * console.log(outcome.children.length); // 1
 * ```
 */
export interface WaitForChildrenOutcome {
  /** Always `"wait_for_children"`. */
  readonly kind: "wait_for_children";
  /** The Flows to start. */
  readonly children: readonly ChildSpec[];
  /** The state the parent waits in. Choose one without a handler, so that no worker claims it. */
  readonly waitState: string;
  /** The state the parent goes to when it need not wait any longer. */
  readonly success: string;
  /** The state it goes to when a child fails and that counts. */
  readonly failure: string;
  /**
   * A name for this group of children. `"default"` by default; give one when a parent starts
   * several groups.
   */
  readonly groupId?: string;
  /** `"all"`, the default: until every child has ended. `"any"`: until one has completed. */
  readonly wait?: "all" | "any";
  /**
   * `"fail_parent"`, the default: one failed child sends the parent to `failure`. `"ignore"`: a
   * failed child counts as ended.
   */
  readonly onChildFailed?: "fail_parent" | "ignore";
  /**
   * What happens when the parent ends first. `"cancel_children"`, the default, or
   * `"abandon_children"`, which lets them go on.
   */
  readonly onParentClosed?: "cancel_children" | "abandon_children";
  /** Give up on each child this long after it was made, in milliseconds, or `"infinity"`. */
  readonly maxActiveMs?: MaxActiveMs;
  /** Named values to give to every child, each encoded by the codec. */
  readonly values?: Record<string, unknown>;
  /**
   * Named values for every child that point at bytes stored in the same partition. Store a large
   * input once and share it this way.
   */
  readonly valueRefs?: Record<string, string>;
}

/**
 * Return this from a workflow handler to move the Flow to another state.
 *
 * Whichever worker handles that state takes it from there. In a queue there are no states to go to:
 * a queue handler that returns it causes an error.
 *
 * @param toState - The next state.
 * @param options - What to store, and when the Flow is due there.
 * @returns The outcome to return from the handler.
 *
 * @example Charge first, then pack
 * ```ts
 * new WorkflowClient(client).workflow({ type: "order" }).state("queued", async (ctx) => {
 *   const charge = await chargeCard(ctx.id, 1_999);
 *   return transition("pack", { values: { chargeId: charge.id } });
 * });
 * ```
 */
export function transition(
  toState: string,
  options: Omit<TransitionOutcome, "kind" | "toState"> = {}
): TransitionOutcome {
  return brandOutcome({ ...options, kind: "transition", toState });
}

/**
 * Return this from a handler to finish the Flow with success.
 *
 * Returning a plain value does the same with that value as the result. Use this form to store more,
 * or to say how long the Flow is kept.
 *
 * @param options - The result, and what else to store.
 * @returns The outcome to return from the handler.
 *
 * @example Finish, and keep the record for a day only
 * ```ts
 * await queue.worker().runOnce(async (job) => {
 *   await sendEmail(job.id, "Hello");
 *   return complete({ result: { sent: true }, ttlMs: 86_400_000 });
 * });
 * ```
 */
export function complete(options: Omit<CompleteOutcome, "kind"> = {}): CompleteOutcome {
  return brandOutcome({ ...options, kind: "complete" });
}

/**
 * Return this from a handler to say that the attempt failed and may work later.
 *
 * Throwing an error does the same by default. Use this form to choose the time, or to store more
 * than the error.
 *
 * @param options - What went wrong, and when to try again. The type's policy decides the time by
 *   default.
 * @returns The outcome to return from the handler.
 *
 * @example The other service asks for a pause
 * ```ts
 * await queue.worker().runOnce(async () => (
 *   retry({ error: "too many requests", runAtMs: Date.now() + 60_000 })
 * ));
 * ```
 */
export function retry(options: Omit<RetryOutcome, "kind"> = {}): RetryOutcome {
  return brandOutcome({ ...options, kind: "retry" });
}

/**
 * Return this from a handler to end the Flow without success, because trying again would not help.
 *
 * @param options - What went wrong.
 * @returns The outcome to return from the handler.
 *
 * @example An address that cannot be right
 * ```ts
 * await queue.worker().runOnce(async (job) => {
 *   const { to } = job.payload as { to: string };
 *   if (!to.includes("@")) return fail({ error: { code: "bad-address", to } });
 *   await sendEmail(to, "Hello");
 *   return complete();
 * });
 * ```
 */
export function fail(options: Omit<FailOutcome, "kind"> = {}): FailOutcome {
  return brandOutcome({ ...options, kind: "fail" });
}

/**
 * Return this from a handler to hand the Flow back undone, for a reason that is the worker's and
 * not the Flow's.
 *
 * It counts as no attempt, and another worker can take it at once. Needs ferricstore2 0.2.11 or
 * newer.
 *
 * @param options - Why, and when the Flow is due again.
 * @returns The outcome to return from the handler.
 *
 * @example This machine's disk is full
 * ```ts
 * await queue.worker().runOnce(async () => release({ reason: "disk full", runAtMs: Date.now() + 5_000 }));
 * ```
 */
export function release(options: Omit<ReleaseOutcome, "kind"> = {}): ReleaseOutcome {
  return brandOutcome({ ...options, kind: "release" });
}

/**
 * Return this from a workflow handler to start smaller Flows and wait until they are done.
 *
 * Nobody is kept busy meanwhile. When the children are done, the server moves the Flow to `success`
 * or `failure`, and that state's handler reads the results with
 * {@link WorkflowFlowCommands.childResults}.
 *
 * @param children - The Flows to start, up to 100,000. Make their ids from the parent's id, so that
 *   a repeated attempt starts nothing twice.
 * @param options - Where to wait, and where to go afterwards.
 * @returns The outcome to return from the handler.
 *
 * @example Encode a film in three sizes, then publish it
 * ```ts
 * const films = new WorkflowClient(client).workflow({ type: "film", initialState: "split" });
 * films.state("split", async (ctx) => waitForChildren(
 *   ["480p", "720p", "1080p"].map((size) => ({ id: `${ctx.id}:${size}`, type: "encode", payload: { size } })),
 *   { waitState: "waiting-for-sizes", success: "publish", failure: "clean-up" }
 * ));
 * films.state("publish", async (ctx) => {
 *   const { children } = await ctx.flow.childResults<{ url: string }>();
 *   return complete({ result: children.map((child) => child.result?.url) });
 * });
 * ```
 */
export function waitForChildren(
  children: readonly ChildSpec[],
  options: Omit<WaitForChildrenOutcome, "kind" | "children">
): WaitForChildrenOutcome {
  if (children.length === 0) {
    throw new TypeError("waitForChildren children must be non-empty");
  }
  for (let index = 0; index < children.length; index += 1) {
    if (!Object.hasOwn(children, index) || children[index] == null) {
      throw new TypeError("waitForChildren children must be dense");
    }
  }
  for (const name of ["waitState", "success", "failure"] as const) {
    const state = options[name];
    if (typeof state !== "string" || state.length === 0) {
      throw new TypeError(`waitForChildren ${name} must be a non-empty string`);
    }
  }
  if (options.wait != null && options.wait !== "all" && options.wait !== "any") {
    throw new TypeError("waitForChildren wait must be 'all' or 'any'");
  }
  const outcome: WaitForChildrenOutcome = { ...options, children: Array.from(children), kind: "wait_for_children" };
  Object.defineProperty(outcome, "kind", {
    configurable: false,
    enumerable: true,
    value: "wait_for_children",
    writable: false
  });
  Object.defineProperty(outcome, WAIT_FOR_CHILDREN_BRAND, {
    configurable: false,
    enumerable: false,
    value: true,
    writable: false
  });
  return outcome;
}

/** @internal Create a marker only after the corresponding mutation commits. */
export function alreadyApplied(job: ClaimedItem): AlreadyAppliedOutcome {
  return brandAlreadyApplied({ job, kind: "already_applied" });
}

/** @internal Create a durable result marker only after a new commit. */
export function appliedStep<TResult>(job: ClaimedItem, result: TResult): AppliedStepOutcome<TResult> {
  return brandAlreadyApplied({ applied: true, job, kind: "already_applied", result });
}

/** @internal Create a replay result that must not suppress the handler's next outcome. */
export function replayedStep<TResult>(job: ClaimedItem, result: TResult): ReplayedStepResult<TResult> {
  const replayed: ReplayedStepResult<TResult> = { applied: false, job, result };
  Object.defineProperty(replayed, REPLAYED_STEP_BRAND, {
    configurable: false,
    enumerable: false,
    value: true,
    writable: false
  });
  return replayed;
}

/**
 * Tells whether a value is one of the outcomes a handler can return: {@link transition},
 * {@link complete}, {@link retry}, {@link fail} or {@link release}.
 *
 * For code that wraps handlers, for example to measure them.
 *
 * @param value - What the handler returned.
 * @returns `true` for an outcome, `false` for a plain value.
 *
 * @example Count failures in a wrapper
 * ```ts
 * const handler: QueueHandler = async () => fail({ error: "unknown address" });
 * const measured: QueueHandler = async (job) => {
 *   const value = await handler(job);
 *   if (isOutcome(value) && value.kind === "fail") console.warn("failed", job.id);
 *   return value;
 * };
 * ```
 */
export function isOutcome(value: unknown): value is Outcome {
  if (
    typeof value !== "object" ||
    value == null ||
    !Object.hasOwn(value, OUTCOME_BRAND) ||
    (value as Record<PropertyKey, unknown>)[OUTCOME_BRAND] !== true
  ) {
    return false;
  }
  const outcome = value as Partial<Outcome>;
  if (outcome.kind === "transition") {
    return typeof outcome.toState === "string";
  }
  return outcome.kind === "complete" || outcome.kind === "retry" || outcome.kind === "fail" ||
    outcome.kind === "release";
}

/**
 * Tells whether a value is what {@link waitForChildren} returns.
 *
 * @param value - What the handler returned.
 * @returns `true` for that outcome.
 *
 * @example In a test of a handler
 * ```ts
 * const outcome: unknown = waitForChildren(
 *   [{ id: "film-7:480p", type: "encode" }],
 *   { waitState: "waiting", success: "publish", failure: "clean-up" }
 * );
 * if (isWaitForChildrenOutcome(outcome)) console.log(outcome.children.length); // 1
 * ```
 */
export function isWaitForChildrenOutcome(value: unknown): value is WaitForChildrenOutcome {
  return typeof value === "object" && value != null &&
    Object.hasOwn(value, WAIT_FOR_CHILDREN_BRAND) &&
    (value as Record<PropertyKey, unknown>)[WAIT_FOR_CHILDREN_BRAND] === true &&
    (value as Partial<WaitForChildrenOutcome>).kind === "wait_for_children";
}

/**
 * Tells whether a value says that the handler has moved the Flow itself, with
 * {@link WorkflowContext.advance} or `step`.
 *
 * @param value - What the handler returned.
 * @returns `true` for that outcome.
 *
 * @example In a wrapper around a workflow handler
 * ```ts
 * const wrapped: WorkflowHandler = async (ctx) => {
 *   const value: unknown = await ctx.advance("ship");
 *   if (isAlreadyAppliedOutcome(value)) console.log(ctx.id, "is now at", value.job.runState);
 *   return value;
 * };
 * new WorkflowClient(client).workflow({ type: "order" }).state("queued", wrapped);
 * ```
 */
export function isAlreadyAppliedOutcome(value: unknown): value is AlreadyAppliedOutcome {
  return typeof value === "object" && value != null &&
    Object.hasOwn(value, ALREADY_APPLIED_BRAND) &&
    (value as Record<PropertyKey, unknown>)[ALREADY_APPLIED_BRAND] === true &&
    (value as Partial<AlreadyAppliedOutcome>).kind === "already_applied";
}

/** @internal */
export function isReplayedStepResult(value: unknown): value is ReplayedStepResult<unknown> {
  return typeof value === "object" && value != null &&
    Object.hasOwn(value, REPLAYED_STEP_BRAND) &&
    (value as Record<PropertyKey, unknown>)[REPLAYED_STEP_BRAND] === true &&
    (value as Partial<ReplayedStepResult<unknown>>).applied === false;
}

function brandOutcome<T extends Outcome>(outcome: T): T {
  Object.defineProperty(outcome, "kind", {
    configurable: false,
    enumerable: true,
    value: outcome.kind,
    writable: false
  });
  if (outcome.kind === "transition") {
    Object.defineProperty(outcome, "toState", {
      configurable: false,
      enumerable: true,
      value: outcome.toState,
      writable: false
    });
  }
  Object.defineProperty(outcome, OUTCOME_BRAND, {
    configurable: false,
    enumerable: false,
    value: true,
    writable: false
  });
  return outcome;
}

function brandAlreadyApplied<T extends AlreadyAppliedOutcome>(outcome: T): T {
  Object.defineProperty(outcome, "kind", {
    configurable: false,
    enumerable: true,
    value: "already_applied",
    writable: false
  });
  Object.defineProperty(outcome, ALREADY_APPLIED_BRAND, {
    configurable: false,
    enumerable: false,
    value: true,
    writable: false
  });
  return outcome;
}
