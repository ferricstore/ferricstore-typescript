import type { Codec } from "./codecs.js";
import type { NativeClientOptions, ReconnectOptions } from "./adapters.js";
import type { HTTPAdapterOptions } from "./http-options.js";
import type { CommandArgument } from "./internal.js";
import type {
  BackpressurePolicy,
  ClaimedItem,
  FencingToken,
  FlowRecord,
  MaxActiveMs,
  RetryPolicy,
  StateMeta
} from "./types.js";
export type {
  AdminListOptions,
  ApprovalListOptions,
  ApprovalRequestOptions,
  AttributeQueryOptions,
  BudgetCommitOptions,
  BudgetReserveOptions,
  CircuitOpenOptions,
  EffectCompensateOptions,
  EffectConfirmOptions,
  EffectFailOptions,
  EffectReserveOptions,
  EffectStatusOptions,
  FlowAdminRecord,
  FlowStatsOptions,
  GovernanceLedgerOptions,
  LimitAmountOptions,
  LimitLeaseOptions,
  LimitListOptions,
  LimitReleaseOptions,
  ScheduleFireDueOptions,
  ScheduleFireOptions,
  ScheduleFireDueResult,
  ScheduleFireResult,
  ScheduleListOptions,
  ScheduleOptions,
  ScheduleRecord,
  ScheduleCatchupPolicy,
  ScheduleKind,
  ScheduleOverlapPolicy,
  ScheduleState
} from "./client-admin-options.js";

export interface FlowBatchCompletedItem {
  readonly index: number;
  readonly value: unknown;
}

export interface ClaimHydrationItem {
  readonly index: number;
  readonly record: FlowRecord;
}

/** A legacy compact claim leased jobs successfully, but one or more fallback reads failed. */

export interface AutoBatchOptions {
  enabled?: boolean;
  maxCommands?: number;
  maxDelayMs?: number;
  mode?: "safe" | "all";
}

export interface FerricStoreClientOptions {
  autoBatch?: boolean | AutoBatchOptions;
  codec?: Codec;
  backpressure?: BackpressurePolicy;
  /** Maximum items per Flow `*_MANY` server request. Must match `flow_max_batch_items`; defaults to 1,000. */
  flowManyBatchLimit?: number;
  /** Maximum concurrent FLOW.GET fallbacks for legacy compact full-claim responses. Defaults to 16. */
  legacyClaimHydrationConcurrency?: number;
}

export interface FerricStoreClientFromUrlOptions extends FerricStoreClientOptions {
  httpOptions?: HTTPAdapterOptions;
  nativeOptions?: NativeClientOptions;
  reconnect?: boolean | ReconnectOptions;
}

export interface CreateOptions {
  type: string;
  state?: string;
  payload?: unknown;
  partitionKey?: string;
  parentFlowId?: string;
  rootFlowId?: string;
  correlationId?: string;
  runAtMs?: number;
  nowMs?: number;
  priority?: number;
  idempotent?: boolean;
  retentionTtlMs?: number;
  /** Maximum active lifetime from creation, or "infinity" to disable a type policy timeout. */
  maxActiveMs?: MaxActiveMs;
  /** Attribute values stored on the Flow and available to configured attribute indexes. */
  attributes?: Record<string, CommandArgument>;
  values?: Record<string, unknown>;
  valueRefs?: Record<string, string>;
  stateMeta?: StateMeta;
  returnRecord?: boolean;
}

export interface CreateManyOptions extends Omit<CreateOptions, "payload" | "partitionKey" | "returnRecord"> {
  partitionKey?: string;
  independent?: boolean;
  /** Maximum unpartitioned (`AUTO` or per-partition) requests sent concurrently. Defaults to 8. */
  autoPartitionConcurrency?: number;
  /**
   * Maximum items per unpartitioned request, capped by the client's
   * `flowManyBatchLimit`; a single endpoint also closes a request at 4 MiB of values.
   */
  autoPartitionBatchSize?: number;
}

export interface StartAndClaimOptions {
  type: string;
  initialState: string;
  worker: string;
  leaseMs?: number;
  payload?: unknown;
  partitionKey?: string;
  parentFlowId?: string;
  rootFlowId?: string;
  correlationId?: string;
  nowMs?: number;
  priority?: number;
  retentionTtlMs?: number;
  /** Maximum active lifetime from creation, or "infinity" to disable a type policy timeout. */
  maxActiveMs?: MaxActiveMs;
  attributes?: Record<string, CommandArgument>;
  stateMeta?: StateMeta;
  values?: Record<string, unknown>;
  valueRefs?: Record<string, string>;
}

export interface ClaimDueOptions {
  state?: string;
  states?: string[];
  worker: string;
  partitionKey?: string;
  partitionKeys?: string[];
  leaseMs?: number;
  limit?: number;
  priority?: number;
  nowMs?: number;
  /** FLOW.CLAIM_DUE server block interval in integer milliseconds, from 0 through 4_294_967_295. */ blockMs?: number;
  reclaimExpired?: boolean;
  reclaimRatio?: number;
  jobOnly?: boolean;
  payload?: boolean;
  payloadMaxBytes?: number;
  values?: readonly string[];
  valueMaxBytes?: number;
  includeState?: boolean;
  /** Include Flow attributes in compact job-only claims. Defaults to false to minimize wire size. */
  includeAttributes?: boolean;
  /** Claim one arm of a fork group (server 0.12.25+); set with forkArm and without a partition. */
  forkGroup?: string;
  /** The fork arm to claim; set with forkGroup. */
  forkArm?: string;
  /**
   * Partitions to take Flows from first, best first; the others follow once
   * those have none due. At most 16, each one the claim takes from (ferricstore2
   * 0.2.12+). An empty list prefers nothing.
   */
  preferPartitions?: readonly string[];
  /**
   * No Flow is passed over for a preferred one that fell due this many
   * milliseconds or more after it. The server's default is 60,000.
   */
  preferWindowMs?: number;
}

export interface CompleteManyOptions {
  result?: unknown;
  payload?: unknown;
  values?: Record<string, unknown>;
  valueRefs?: Record<string, string>;
  dropValues?: string[];
  overrideValues?: string[];
  attributesMerge?: Record<string, CommandArgument>;
  attributesDelete?: string[];
  stateMeta?: StateMeta;
  ttlMs?: number;
  nowMs?: number;
  independent?: boolean;
  returnOkOnSuccess?: boolean;
}

export interface CompleteJobsAndClaimJobsResult {
  /** Raw FLOW.COMPLETE_MANY result, retained even when an item failed. */
  readonly completion: unknown;
  /** Any replacement leases returned by the claim half of the operation. */
  readonly claimed: (FlowRecord | ClaimedItem)[];
  /** Completion validation failure; replacement leases must still be handled. */
  readonly completionError?: Error;
  /** Claim command failure after the completion command was submitted. */
  readonly claimError?: Error;
  /** True when both commands shared one ordered transport pipeline. */
  readonly fused: boolean;
}

export interface ReclaimOptions extends Omit<ClaimDueOptions, "state" | "states" | "blockMs" | "reclaimExpired" | "reclaimRatio" | "includeState"> {
  state?: "running";
}

export type FlowStateMode = "fifo" | "parallel";

export interface FlowStatePolicy {
  mode?: FlowStateMode;
  retry?: RetryPolicy;
}

export type FlowStatePolicyLike = FlowStatePolicy | RetryPolicy;

export interface FlowPolicyOptions {
  /** Replace the complete stored policy instead of applying the default deep patch. */
  replace?: boolean;
  /** Compare-and-swap generation. Must be a nonnegative JavaScript safe integer. */
  expectedGeneration?: number;
  state?: string;
  mode?: FlowStateMode;
  retry?: RetryPolicy;
  states?: Record<string, FlowStatePolicyLike>;
  retentionTtlMs?: number;
  /** Type-level maximum active lifetime for newly created Flows. */
  maxActiveMs?: MaxActiveMs;
  /**
   * How often a Flow may be released before it moves on, 0 to 1,000,000
   * (100 when unset). A release past it counts as a retry. ferricstore2 0.2.11+.
   */
  maxReleases?: number;
  /** Type-level attribute names projected for Flow queries. An empty array clears the index list. */
  indexedAttributes?: readonly string[];
  indexedStateMeta?: string;
}

export interface RequestContext {
  subject?: string;
  tenant?: string;
  scopes?: string | readonly string[];
}

export interface RequestContextOptions {
  requestContext?: RequestContext;
}

export interface InvocationCreateOptions extends RequestContextOptions {
  context?: Record<string, unknown>;
  idempotencyKey?: string;
}

export interface MutateOptions {
  partitionKey?: string;
  payload?: unknown;
  values?: Record<string, unknown>;
  valueRefs?: Record<string, string>;
  dropValues?: string[];
  overrideValues?: string[];
  attributesMerge?: Record<string, CommandArgument>;
  attributesDelete?: string[];
  stateMeta?: StateMeta;
  /**
   * Explicit client-supplied command timestamp. Omit in production so each
   * request samples the current client wall clock; primarily useful for tests.
   * This is not the server response time or the client transport deadline.
   */
  nowMs?: number;
  returnRecord?: boolean;
}

export interface LeaseMutationOptions extends MutateOptions {
  leaseToken: Buffer;
  fencingToken: FencingToken;
}

export interface ExtendLeaseOptions {
  leaseToken: Buffer;
  fencingToken: FencingToken;
  leaseMs: number;
  partitionKey?: string;
  /** See {@link MutateOptions.nowMs}; this is a client timestamp override. */
  nowMs?: number;
  returnOkOnSuccess?: boolean;
}

export interface TransitionOptions extends LeaseMutationOptions {
  fromState: string;
  toState: string;
  runAtMs?: number;
  priority?: number;
}

export interface StepContinueOptions extends Omit<LeaseMutationOptions, "returnRecord"> {
  fromState: string;
  toState: string;
  leaseMs?: number;
  worker?: string;
  returnJob?: boolean;
  /** Flow type to retain when returnJob requests a compact response. */
  type?: string;
}

/** Options for advancing an already-claimed Flow to its next logical state. */
export interface AdvanceOptions extends Omit<MutateOptions, "returnRecord"> {
  toState: string;
  leaseMs?: number;
}

/** Options for a closure whose result is journaled with its state transition. */
export interface StepOptions<TResult> extends AdvanceOptions {
  /** Stable operation identity. Keep this unchanged across retries. */
  name: string;
  /**
   * Runs directly in the caller or worker's JavaScript execution context. The
   * SDK awaits its result and does not submit it to a global thread pool.
   */
  run: () => TResult | PromiseLike<TResult>;
}

/** The renewed claim and durable result returned by a durable `step()` call. */
export interface StepResult<TResult> {
  readonly job: ClaimedItem;
  readonly result: TResult;
}

export interface RunStepsItem {
  id: string;
  partitionKey?: string;
}

export interface RunStepsManyOptions {
  type: string;
  states?: readonly string[];
  steps?: number;
  worker: string;
  leaseMs?: number;
  nowMs?: number;
  payload?: unknown;
  result?: unknown;
  partitionKey?: string;
  retentionTtlMs?: number;
}

export interface CompleteOptions extends LeaseMutationOptions {
  result?: unknown;
  ttlMs?: number;
}

export interface RetryOptions extends LeaseMutationOptions {
  error?: unknown;
  runAtMs?: number;
}

export interface ReleaseOptions {
  fencingToken: FencingToken;
  leaseToken: Buffer;
  nowMs?: number;
  partitionKey?: string;
  /** Why the worker hands the Flow back: 1 to 64 bytes, kept in the history. */
  reason?: string;
  returnRecord?: boolean;
  /** When the Flow is due again. At once by default. */
  runAtMs?: number;
}

export interface ReleaseManyOptions {
  independent?: boolean;
  nowMs?: number;
  /** Why the worker hands the Flows back: 1 to 64 bytes, kept in the history. */
  reason?: string;
  /** When the Flows are due again. At once by default. */
  runAtMs?: number;
}

export interface FailOptions extends LeaseMutationOptions {
  error?: unknown;
  ttlMs?: number;
}

export interface CancelOptions extends Omit<MutateOptions, "payload"> {
  fencingToken: FencingToken;
  leaseToken?: Buffer;
  reason?: unknown;
  ttlMs?: number;
}

export interface ReadOptions {
  partitionKey: string;
  count?: number;
  fromMs?: number;
  toMs?: number;
  /** Newest-first when true. Flow query conveniences default to true. */
  rev?: boolean;
  state?: string;
  terminalOnly?: boolean;
  includeCold?: boolean;
  consistentProjection?: boolean;
  attributes?: Record<string, CommandArgument>;
}

export interface HistoryOptions {
  partitionKey?: string;
  count?: number;
  fromEvent?: string;
  toEvent?: string;
  fromMs?: number;
  toMs?: number;
  fromVersion?: number;
  toVersion?: number;
  rev?: boolean;
  event?: string;
  worker?: string;
  includeCold?: boolean;
  consistentProjection?: boolean;
  values?: boolean;
  payloadMaxBytes?: number;
}

export type SearchStateMeta = StateMeta | Record<string, StateMeta>;

export interface SearchOptions extends ReadOptions {
  attributes?: Record<string, CommandArgument>;
  stateMeta?: SearchStateMeta;
}

export type ManagementPairs = Record<string, CommandArgument>;
