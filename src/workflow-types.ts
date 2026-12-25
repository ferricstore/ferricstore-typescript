import type { FlowStateMode } from "./client.js";
import type { Outcome } from "./outcomes.js";
import type {
  ExceptionPolicy,
  RetryPolicy,
  ValueConfig
} from "./types.js";
import type { WorkflowContext } from "./workflow-context.js";

/**
 * Your function for one state of a workflow.
 *
 * What it returns decides where the Flow goes: {@link transition}, {@link complete}, {@link retry},
 * {@link fail}, {@link release} or {@link waitForChildren}. A plain value, or nothing, completes
 * the Flow. A thrown error counts as a failed attempt.
 *
 * @example The state "pack" of an order
 * ```ts
 * const pack: WorkflowHandler = async (ctx) => {
 *   console.log("packing", ctx.id, ctx.payload);
 *   return transition("ship");
 * };
 * new WorkflowClient(client).workflow({ type: "order" }).state("pack", pack);
 * ```
 */
export type WorkflowHandler = (
  ctx: WorkflowContext
) => Promise<Outcome | void | unknown> | Outcome | void | unknown;

/**
 * How the Flows of one state are claimed and retried. The last argument of {@link Workflow.state}.
 *
 * @example Charging: one at a time per customer, with five patient retries
 * ```ts
 * const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
 * orders.state("charge", async (ctx) => {
 *   await chargeCard(ctx.id, 1_999);
 *   return transition("pack");
 * }, {
 *   mode: "fifo",
 *   leaseMs: 60_000,
 *   retryPolicy: { maxRetries: 5, baseMs: 2_000, maxMs: 60_000 }
 * });
 * await orders.installPolicy();
 * ```
 */
export interface StateOptions {
  /**
   * `"fifo"` gives Flows out one at a time in each partition. Takes effect with
   * {@link Workflow.installPolicy}.
   */
  mode?: FlowStateMode;
  /** How long a Flow of this state is held, in milliseconds. 30,000 by default. */
  leaseMs?: number;
  /** Whether to bring the payload. `true` by default. */
  claimPayload?: boolean;
  /**
   * Whether to bring the whole Flow with version, family and state facts. `true` by default.
   * `false` with `claimPayload: false` is faster for handlers that need only the id.
   */
  claimRecord?: boolean;
  /** The named values to bring along, by name. Others are read when the handler asks for them. */
  claimValues?: readonly string[];
  /** Leave out a named value larger than this, in bytes. */
  valueMaxBytes?: number;
  /** What to do when this handler throws. See {@link ExceptionPolicy}. `"retry"` by default. */
  exceptionPolicy?: ExceptionPolicy;
  /**
   * How failed attempts in this state are repeated. Takes effect with
   * {@link Workflow.installPolicy}.
   */
  retryPolicy?: RetryPolicy;
  /** Read the Flow back after every change. `false` by default; it costs a request each time. */
  returnRecord?: boolean;
}

/**
 * What a workflow is called and where its Flows begin. For {@link WorkflowClient.workflow}.
 *
 * @example Orders that begin with the payment
 * ```ts
 * const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
 * ```
 */
export interface WorkflowOptions {
  /** What kind of work it is. Workers of the same type share it. */
  type: string;
  /** The state a new Flow starts in. `queued` by default. */
  initialState?: string;
  /** How named values are read. See {@link ValueConfig}. */
  valueConfig?: ValueConfig;
  /** The name of workers that give none themselves. `<type>-<random id>` by default. */
  worker?: string;
}

/**
 * What one round of a workflow worker did.
 *
 * @example Work until nothing is due
 * ```ts
 * const orders = new WorkflowClient(client).workflow({ type: "order" });
 * orders.state("queued", async () => complete());
 * const worker = orders.worker();
 * let round: WorkflowWorkerResult;
 * do round = await worker.runOnce(); while (round.claimed > 0);
 * ```
 */
export interface WorkflowWorkerResult {
  /** How many Flows were taken. */
  claimed: number;
  /** How many were moved on or finished. Those put back for a worker of another state do not count. */
  applied: number;
  /** How many claims were sent. There is one for each state, or one for all with `blockMs`. */
  claimCalls: number;
  /** How many of them brought nothing. */
  emptyClaims: number;
  /**
   * How many another worker had taken over when this one was done with them. Their work is done
   * twice.
   */
  lost: number;
}

/**
 * One state of a workflow as it was registered, with the defaults filled in. From
 * {@link Workflow.stateRegistration}.
 *
 * @example How long is a lease of "charge"?
 * ```ts
 * const orders = new WorkflowClient(client).workflow({ type: "order" });
 * orders.state("charge", async () => transition("pack"), { leaseMs: 60_000 });
 * const registration: StateRegistration | undefined = orders.stateRegistration("charge");
 * console.log(registration?.leaseMs); // 60000
 * ```
 */
export interface StateRegistration {
  /** The named values that come with a claim. */
  readonly claimValues?: readonly string[];
  /** Whether the payload comes with a claim. */
  readonly claimPayload: boolean;
  /** Whether the whole Flow comes with a claim. */
  readonly claimRecord: boolean;
  /** What happens when the handler throws. */
  readonly exceptionPolicy: ExceptionPolicy;
  /** Your function for this state. */
  readonly handler: WorkflowHandler;
  /** How long a Flow is held, in milliseconds. */
  readonly leaseMs: number;
  /** How Flows are given out, when it was set. */
  readonly mode?: FlowStateMode;
  /** The state's name. */
  readonly name: string;
  /** Whether the Flow is read back after every change. */
  readonly returnRecord: boolean;
  /** How failed attempts are repeated, when it was set. */
  readonly retryPolicy?: Readonly<RetryPolicy>;
  /** The largest named value to bring along, in bytes, when it was set. */
  readonly valueMaxBytes?: number;
}
