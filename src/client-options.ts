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

/**
 * One item of an independent batch that worked before another item failed.
 *
 * Read it from {@link FlowBatchError.completedItems} to know what is already done, so that only the
 * rest is sent again.
 *
 * @example Send only the orders that are still missing
 * ```ts
 * try {
 *   await client.createMany(undefined, orders, { type: "order", independent: true });
 * } catch (error) {
 *   if (!(error instanceof FlowBatchError)) throw error;
 *   const stored = new Set(error.completedItems.map((item) => item.index));
 *   const missing = orders.filter((_, index) => !stored.has(index));
 *   await client.createMany(undefined, missing, { type: "order", independent: true });
 * }
 * ```
 */
export interface FlowBatchCompletedItem {
  /** The item's position in the list you passed, counted from 0. */
  readonly index: number;
  /** The server's answer for this item, usually the bytes `OK`. */
  readonly value: unknown;
}

/**
 * A claimed Flow that was read in full, although reading another one of the same claim failed.
 *
 * You hold its lease: work on it, or hand it back. See {@link ClaimHydrationError}.
 *
 * @example Hand back what a broken claim did deliver
 * ```ts
 * try {
 *   await client.claimDue("order", { worker: "worker-1", limit: 50 });
 * } catch (error) {
 *   if (!(error instanceof ClaimHydrationError)) throw error;
 *   await client.releaseMany(undefined, [...error.claimed], { reason: "claim incomplete" });
 * }
 * ```
 */
export interface ClaimHydrationItem {
  /** The Flow's position in the claim's answer, counted from 0. */
  readonly index: number;
  /** The whole Flow, with its lease and fencing token. */
  readonly record: FlowRecord;
}

/**
 * How the client puts separate calls that are made at the same moment into one request.
 *
 * A program that handles many requests at once makes many small calls. Sending them together saves
 * round trips, without changing your code. Every call still gets its own answer or its own error.
 *
 * @example Wait up to 2 ms to fill larger requests
 * ```ts
 * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
 *   autoBatch: { maxCommands: 256, maxDelayMs: 2 }
 * });
 * await Promise.all(orders.map((order) => client.create(order.id, { type: "order" })));
 * ```
 */
export interface AutoBatchOptions {
  /**
   * `false` turns batching off, for example from a setting. On by default when you pass this
   * object.
   */
  enabled?: boolean;
  /** The most calls to put into one request. 512 by default. */
  maxCommands?: number;
  /**
   * How long a call may wait for others to join it, in milliseconds. 0, the default, adds no wait:
   * only calls made in the same moment go together.
   */
  maxDelayMs?: number;
  /**
   * Which calls may be put together. `"safe"`, the default, takes only calls that cannot affect
   * each other. `"all"` takes every call that does not block or belong to one connection; two
   * writes to the same key still keep their order.
   */
  mode?: "safe" | "all";
}

/**
 * Settings of a client that do not depend on how it is connected.
 *
 * @example Store objects as JSON and join calls into batches
 * ```ts
 * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
 *   codec: new JsonCodec(),
 *   autoBatch: true
 * });
 * await client.create("order-1001", { type: "order", payload: { sku: "book-7", quantity: 2 } });
 * ```
 */
export interface FerricStoreClientOptions {
  /**
   * Puts calls made at the same moment into one request. `true` uses the defaults of
   * {@link AutoBatchOptions}. Off by default.
   */
  autoBatch?: boolean | AutoBatchOptions;
  /**
   * Turns your values into bytes and back. {@link RawCodec} by default, which gives you `Buffer`s;
   * use {@link JsonCodec} for objects. Every program that shares the data must use the same one.
   */
  codec?: Codec;
  /**
   * How often and how long to wait and try again when the server says it is overloaded. See
   * {@link BackpressurePolicy} for the defaults. Only `create` and `createMany` repeat by
   * themselves.
   */
  backpressure?: BackpressurePolicy;
  /**
   * The most items in one batch request. 1,000 by default. Set it to the server's
   * `flow_max_batch_items` when that was changed: a larger batch is refused.
   */
  flowManyBatchLimit?: number;
  /**
   * How many Flows a claim reads at the same time when an old server answers with ids only. 16 by
   * default. Current servers send whole Flows, so this has no effect with them.
   */
  legacyClaimHydrationConcurrency?: number;
}

/**
 * Settings for {@link FerricStoreClient.fromUrl}: those of every client, and those of its
 * connection.
 *
 * Which connection settings count depends on the URL: `ferric://` and `ferrics://` use
 * `nativeOptions`, `http://` and `https://` use `httpOptions`.
 *
 * @example Sign in, and give up on a command after five seconds
 * ```ts
 * const client = await FerricStoreClient.fromUrl("ferrics://db.example.com:6389", {
 *   codec: new JsonCodec(),
 *   nativeOptions: {
 *     username: "orders-service",
 *     password: process.env.FERRICSTORE_PASSWORD,
 *     timeoutMs: 5_000
 *   }
 * });
 * ```
 */
export interface FerricStoreClientFromUrlOptions extends FerricStoreClientOptions {
  /**
   * Settings for an `http://` or `https://` URL: headers, timeouts, pool and retries. See
   * {@link HTTPAdapterOptions}.
   */
  httpOptions?: HTTPAdapterOptions;
  /**
   * Settings for a `ferric://` or `ferrics://` URL: sign-in, TLS, timeouts and cluster routing. See
   * {@link NativeClientOptions}. With an HTTP URL they are refused with a `TypeError`.
   */
  nativeOptions?: NativeClientOptions;
  /**
   * Whether to connect again after the connection is lost. On by default; `false` turns it off, and
   * {@link ReconnectOptions} sets how often and how long it tries. Wins over
   * `nativeOptions.autoReconnect`.
   */
  reconnect?: boolean | ReconnectOptions;
}

/**
 * What a new Flow is and what it carries. For {@link FerricStoreClient.create} and
 * {@link FerricStoreClient.enqueue}.
 *
 * @example An order that starts in ten minutes, in its customer's partition
 * ```ts
 * await client.create("order-1001", {
 *   type: "order",
 *   state: "awaiting-payment",
 *   partitionKey: "customer-42",
 *   payload: { sku: "book-7", quantity: 2 },
 *   runAtMs: Date.now() + 10 * 60_000,
 *   attributes: { region: "eu" }
 * });
 * ```
 */
export interface CreateOptions {
  /** What kind of work it is, such as `order`. Workers claim by type. Up to 128 bytes. */
  type: string;
  /**
   * The state it starts in, up to 64 bytes. `queued` by default. `running` is refused: only a claim
   * gives it.
   */
  state?: string;
  /**
   * The work's input, turned into bytes by the client's codec. Up to 64 KiB comes back with a claim
   * directly; a larger one is fetched when needed. Left out: no payload.
   */
  payload?: unknown;
  /**
   * The group the Flow belongs to, such as a customer. Give the same key in every later call about
   * this Flow: it is not found without it. Left out, the server chooses one from the id, and later
   * calls need none.
   */
  partitionKey?: string;
  /**
   * A note of the Flow this one came from. It ties nothing together: for children that report back
   * use {@link FerricStoreClient.spawnChildren}.
   */
  parentFlowId?: string;
  /**
   * A note of the first Flow of a family, to find them all with {@link FerricStoreClient.byRoot}.
   * Its own id by default.
   */
  rootFlowId?: string;
  /**
   * An id of your own, such as a request or trace id. Find its Flows with
   * {@link FerricStoreClient.byCorrelation}. Up to 256 bytes.
   */
  correlationId?: string;
  /** No worker gets the Flow before this time, in milliseconds since 1970. Now by default. */
  runAtMs?: number;
  /**
   * A time to use in place of the current one, in milliseconds since 1970. For tests; ferricstore2
   * ignores it unless the node runs with `--client-clock true`.
   */
  nowMs?: number;
  /**
   * `0`, `1` or `2`; among Flows that are due, a higher one is claimed first. `0` by default. Not
   * allowed in a `fifo` state.
   */
  priority?: number;
  /**
   * `true` accepts that the same Flow is already there with the same content, so a repeated request
   * is safe. With other content under the same id the call still fails. `false` by default: a
   * second create throws {@link FlowAlreadyExistsError}.
   */
  idempotent?: boolean;
  /**
   * How long the server keeps the Flow after it ends, in milliseconds. By default what the type's
   * policy says, else 7 days.
   */
  retentionTtlMs?: number;
  /**
   * Give up on the Flow this long after it was made: no change is accepted any more. It ends as
   * `failed` when a worker next claims its type, or within ten minutes. `"infinity"` lifts the
   * limit of the type's policy for this Flow. Left out, the policy decides.
   */
  maxActiveMs?: MaxActiveMs;
  /**
   * Facts to filter and count by, such as `{ region: "eu" }`. Up to 16, names up to 64 bytes,
   * values up to 256. They are readable by the server, so put nothing secret there.
   */
  attributes?: Record<string, CommandArgument>;
  /**
   * Named values to store beside the payload, each encoded by the codec. Later steps read them one
   * by one.
   */
  values?: Record<string, unknown>;
  /**
   * Named values that point at bytes already stored with {@link FerricStoreClient.valuePut}, in the
   * same partition: name to reference.
   */
  valueRefs?: Record<string, string>;
  /**
   * Facts about the state it starts in, such as `{ reviewer: "team-a" }`. Kept per state, so the
   * next state does not overwrite them. Up to 16.
   */
  stateMeta?: StateMeta;
  /**
   * `true` reads the Flow back and returns it, for one more request. By default you get the
   * server's short `OK`.
   */
  returnRecord?: boolean;
}

/**
 * What the Flows of one batch have in common. For {@link FerricStoreClient.createMany} and
 * {@link FerricStoreClient.enqueueMany}.
 *
 * @example Ten thousand e-mails, each stored or refused on its own
 * ```ts
 * await client.enqueueMany(emails, {
 *   type: "email",
 *   attributes: { campaign: "spring" },
 *   independent: true
 * });
 * ```
 */
export interface CreateManyOptions extends Omit<CreateOptions, "payload" | "partitionKey" | "returnRecord"> {
  /**
   * One partition for all of them. Left out, either every item names its own, or none does and the
   * server chooses one from each id.
   */
  partitionKey?: string;
  /**
   * `true` decides every Flow on its own: one id that is taken does not stop the others. `false`
   * stores all of them or none, which only one `partitionKey` for the whole batch can promise, and
   * then the batch may not be larger than `flowManyBatchLimit`. The default is `false` for
   * `createMany` and `true` for `enqueueMany`.
   */
  independent?: boolean;
  /**
   * How many requests run at the same time when the Flows have no partition and are spread over
   * several. 8 by default.
   */
  autoPartitionConcurrency?: number;
  /**
   * The most Flows in one request when they have no partition. At most, and by default, the
   * client's `flowManyBatchLimit`. A request is also closed once it holds 4 MiB of values.
   */
  autoPartitionBatchSize?: number;
}

/**
 * A new Flow that the caller works on at once. For {@link FerricStoreClient.startAndClaim}.
 *
 * It saves the round trip of creating a Flow and then claiming it, and no other worker can take it
 * in between.
 *
 * @example Take a payment while the customer waits, and let a worker finish if this process stops
 * ```ts
 * const job = await client.startAndClaim("payment-88", {
 *   type: "payment",
 *   initialState: "charge",
 *   worker: "checkout-1",
 *   leaseMs: 15_000,
 *   payload: { amount: 1_999, currency: "EUR" }
 * });
 * ```
 */
export interface StartAndClaimOptions {
  /** What kind of work it is. A worker of this type takes over if you stop. */
  type: string;
  /** The first step. If your lease runs out, the Flow is due in this state. */
  initialState: string;
  /** Your name, up to 256 bytes. Shown as the holder of the lease. */
  worker: string;
  /**
   * How long you hold it, in milliseconds. 30,000 by default. Choose more than the first step
   * usually takes.
   */
  leaseMs?: number;
  /** The work's input, encoded by the client's codec. */
  payload?: unknown;
  /** The group it belongs to, such as a customer. Left out, the server chooses one from the id. */
  partitionKey?: string;
  /** A note of the Flow this one came from. It does not make the other Flow wait. */
  parentFlowId?: string;
  /** A note of the first Flow of a family, for {@link FerricStoreClient.byRoot}. */
  rootFlowId?: string;
  /** An id of your own, such as a request id, for {@link FerricStoreClient.byCorrelation}. */
  correlationId?: string;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
  /** `0`, `1` or `2`. It counts once the Flow has to be claimed again. */
  priority?: number;
  /**
   * How long to keep the Flow after it ends, in milliseconds. The policy's time by default, else 7
   * days.
   */
  retentionTtlMs?: number;
  /**
   * Give up on the Flow this long after it was made, or `"infinity"` for no limit. The policy
   * decides by default.
   */
  maxActiveMs?: MaxActiveMs;
  /** Facts to filter and count by, such as `{ region: "eu" }`. */
  attributes?: Record<string, CommandArgument>;
  /** Facts about the first state. */
  stateMeta?: StateMeta;
  /** Named values to store beside the payload, each encoded by the codec. */
  values?: Record<string, unknown>;
  /** Named values that point at bytes stored in the same partition: name to reference. */
  valueRefs?: Record<string, string>;
}

/**
 * Which Flows to take, how many, and for how long. For {@link FerricStoreClient.claimDue} and
 * {@link FerricStoreClient.claimJobs}.
 *
 * @example Take up to 20 reviews, waiting five seconds for work to arrive
 * ```ts
 * const jobs = await client.claimDue("order", {
 *   state: "review",
 *   worker: "reviewer-3",
 *   limit: 20,
 *   leaseMs: 60_000,
 *   blockMs: 5_000
 * });
 * ```
 */
export interface ClaimDueOptions {
  /**
   * Only Flows that wait in this state. Every state by default. Not together with `states`. Flows
   * whose lease ran out come from any state all the same: look at `runState` before you work on
   * one, or set `reclaimExpired: false`.
   */
  state?: string;
  /** Only Flows that wait in one of these states. States times partitions may come to 64. */
  states?: string[];
  /** Your name, up to 256 bytes. Shown as the holder of the lease, and in the history. */
  worker: string;
  /**
   * Only Flows of this partition, or `"ANY"` for all of them. Left out, the claim finds only Flows
   * that were made without a partition.
   */
  partitionKey?: string;
  /** Only Flows of these partitions. Not together with `partitionKey`. */
  partitionKeys?: string[];
  /**
   * How long you hold them, in milliseconds. 30,000 by default. Afterwards another worker may take
   * them, so choose more than the work usually takes, or call {@link FerricStoreClient.extendLease}
   * in time.
   */
  leaseMs?: number;
  /**
   * The most Flows to take, up to 10,000. 1 by default, 100 for `claimJobs`. Take only what you can
   * finish within the lease.
   */
  limit?: number;
  /** Only Flows of this priority: 0, 1 or 2. All by default, higher ones first. */
  priority?: number;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
  /**
   * If nothing is due, wait this long for something, in milliseconds, and answer as soon as there
   * is. Up to 4,294,967,295. Left out, or `0`, an empty claim answers at once.
   */
  blockMs?: number;
  /**
   * Whether to take Flows whose worker let the lease run out. `true` by default; with `false` they
   * stay `running` until somebody claims them.
   */
  reclaimExpired?: boolean;
  /** How much of `limit` goes to those abandoned Flows first, in percent. 25 by default. */
  reclaimRatio?: number;
  /**
   * `true` brings only what is needed to work and finish: id, partition and tokens, as
   * {@link ClaimedItem}. That is smaller and faster. Ignored when you ask for the payload or for
   * values.
   */
  jobOnly?: boolean;
  /** Whether to bring the payload. `true` unless `jobOnly` is set. */
  payload?: boolean;
  /**
   * Leave out a payload larger than this and say its size, in bytes. When this is not set,
   * `claimDue` fetches larger payloads by itself.
   */
  payloadMaxBytes?: number;
  /** The named values to bring along, by name. None by default. */
  values?: readonly string[];
  /** Leave out a named value larger than this, in bytes. */
  valueMaxBytes?: number;
  /**
   * With `jobOnly`: also bring the state each Flow was claimed from. `claimJobs` asks for it by
   * default unless `state` is set with `reclaimExpired: false`, because reclaimed expired Flows can
   * come from another state.
   */
  includeState?: boolean;
  /**
   * With `jobOnly`: also bring the attributes. `false` by default, to keep the answer small.
   * ferricstore2 up to 0.2.13 answers this with empty attributes on a native connection; claim
   * whole Flows there when you need them.
   */
  includeAttributes?: boolean;
  /**
   * Take only copies made by {@link FerricStoreClient.fork} in this group. Set `forkArm` too, and
   * no partition.
   */
  forkGroup?: string;
  /** The variant whose copies to take. Goes with `forkGroup`. */
  forkArm?: string;
  /**
   * Partitions to take from first, best first; the others follow when those have nothing due.
   * Useful when this worker has the data of some partitions in memory. At most 16, and each must be
   * one the claim takes from. An empty list prefers nothing. ferricstore2 0.2.12 or newer.
   */
  preferPartitions?: readonly string[];
  /**
   * States to take from first, best first; other due states follow when those have nothing due.
   * When combined with `preferPartitions`, partitions rank first and states second. At most 16
   * unique non-empty names (excluding `"running"` and `"any"`), and `max(1, preferPartitions.length)
   * * max(1, preferStates.length) <= 64`. `ferricstore2 0.2.18` or newer.
   */
  preferStates?: readonly string[];
  /**
   * How long a Flow may be passed over for a preferred one, in milliseconds. 60,000 by default.
   * Shared by `preferPartitions` and `preferStates`.
   */
  preferWindowMs?: number;
}

/**
 * What to store with every Flow of a finished batch. For {@link FerricStoreClient.completeMany} and
 * {@link FerricStoreClient.completeJobs}.
 *
 * All Flows get the same result. When each has its own, use {@link FerricStoreClient.complete}.
 *
 * @example Finish a batch of sent e-mails, and keep them for one day only
 * ```ts
 * const jobs = await client.claimJobs("email", { worker: "mailer-1", limit: 100 });
 * await client.completeJobs(jobs, { result: { sent: true }, ttlMs: 86_400_000 });
 * ```
 */
export interface CompleteManyOptions {
  /** What came out, stored with every Flow of the batch. */
  result?: unknown;
  /** A new payload for all of them. Unchanged by default. */
  payload?: unknown;
  /** Named values to store with all of them. */
  values?: Record<string, unknown>;
  /** Named values that point at bytes stored in the same partition: name to reference. */
  valueRefs?: Record<string, string>;
  /** Names of values to take away. */
  dropValues?: string[];
  /**
   * Names in `values` or `valueRefs` that may replace what is there. Without it, a name that is
   * already set refuses the change.
   */
  overrideValues?: string[];
  /** Attributes to set. Others stay as they are. */
  attributesMerge?: Record<string, CommandArgument>;
  /** Names of attributes to remove. */
  attributesDelete?: string[];
  /** Facts about the finished state. */
  stateMeta?: StateMeta;
  /** Keep the finished Flows this long from now, in milliseconds, in place of their retention. */
  ttlMs?: number;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
  /**
   * `true` finishes each Flow on its own, so one lost lease does not hold up the others. `false`
   * finishes all or none, for a batch with one `partitionKey`. `completeJobs` uses `true` by
   * default, `completeMany` `false`.
   */
  independent?: boolean;
  /**
   * `true` answers one short `OK` when every Flow worked, in place of a list. Default of
   * `completeJobs`.
   */
  returnOkOnSuccess?: boolean;
}

/**
 * What came of finishing one batch and claiming the next in one go.
 *
 * Check both errors. The two halves are separate: new Flows may have been claimed although
 * finishing the old ones failed, and you hold their leases either way.
 *
 * @example Finish a batch, then work on what came back
 * ```ts
 * const next = await client.completeJobsAndClaimJobs(doneJobs, "email", { worker: "mailer-1", limit: 100 });
 * if (next.completionError) console.error("some e-mails were not marked as sent", next.completionError);
 * if (next.claimError) throw next.claimError;
 * console.log(`${next.claimed.length} more to send`);
 * ```
 */
export interface CompleteJobsAndClaimJobsResult {
  /** The server's answer to finishing the batch, also when one of the Flows failed. */
  readonly completion: unknown;
  /** The newly claimed Flows. You hold their leases, also when `completionError` is set. */
  readonly claimed: (FlowRecord | ClaimedItem)[];
  /** Why at least one Flow was not finished. Absent when all of them were. */
  readonly completionError?: Error;
  /** Why no new Flows were claimed. The old ones may still have been finished. */
  readonly claimError?: Error;
  /** Whether both went to the server in one request. */
  readonly fused: boolean;
}

/**
 * Which abandoned Flows to take over. For {@link FerricStoreClient.reclaim}.
 *
 * Its fields are those of {@link ClaimDueOptions} that make sense for Flows that a worker has left
 * behind.
 *
 * @example After a crash, take over what the lost worker was doing
 * ```ts
 * const abandoned = await client.reclaim("video", { worker: "encoder-2", limit: 10 });
 * console.log(abandoned.map((flow) => flow.id));
 * ```
 */
export interface ReclaimOptions extends Omit<ClaimDueOptions, "state" | "states" | "blockMs" | "reclaimExpired" | "reclaimRatio" | "includeState" | "preferStates"> {
  /** Only `"running"`, which is what a Flow with a lost worker is in. You can leave it out. */
  state?: "running";
}

/**
 * How Flows of one state are given out. `"parallel"`, the default: every Flow that is due, to as
 * many workers as ask. `"fifo"`: one at a time in each partition, oldest first; the next waits
 * until the one before has left the state, retries included.
 *
 * @example Apply the changes of one account strictly in order
 * ```ts
 * const mode: FlowStateMode = "fifo";
 * await client.installPolicy("account-change", { state: "queued", mode });
 * ```
 */
export type FlowStateMode = "fifo" | "parallel";

/**
 * The rules for one state of a type: how its Flows are given out, and how failures are retried.
 *
 * @example One payment at a time per customer, with five patient retries
 * ```ts
 * const charge: FlowStatePolicy = {
 *   mode: "fifo",
 *   retry: { maxRetries: 5, backoff: "exponential", baseMs: 2_000, maxMs: 60_000 }
 * };
 * await client.installPolicy("payment", { states: { charge } });
 * ```
 *
 * @example No more than three exports at once, in the whole company
 * ```ts
 * await client.installPolicy("report", { states: { export: { maxRunning: 3 } } });
 * ```
 */
export interface FlowStatePolicy {
  /**
   * `"parallel"` or `"fifo"`. Unchanged when left out; a new policy starts as `"parallel"`. A
   * `fifo` state needs Flows with a partition and without a priority.
   */
  mode?: FlowStateMode;
  /** How failed attempts in this state are repeated. Left out, the type's own rule holds. */
  retry?: RetryPolicy;
  /** How long a Flow that ended from this state is kept, in milliseconds. */
  retentionTtlMs?: number;
  /** How many events of its history are kept. */
  historyMaxEvents?: number;
  /**
   * At most this many Flows of the state run at once, over all workers and partitions. A claim that
   * asks for more than there is room for is refused as a whole with {@link GovernanceError}; the
   * workers of this SDK then ask for fewer, or wait.
   */
  maxRunning?: number;
}

/**
 * The rules for one state, or in short form only its retry rule.
 *
 * @example Both ways of writing it
 * ```ts
 * const states: Record<string, FlowStatePolicyLike> = {
 *   charge: { mode: "fifo", retry: { maxRetries: 5 } },
 *   "send-receipt": { maxRetries: 10, backoff: "fixed", baseMs: 60_000 }
 * };
 * await client.installPolicy("order", { states });
 * ```
 */
export type FlowStatePolicyLike = FlowStatePolicy | RetryPolicy;

/**
 * The rules for all Flows of one type. For {@link FerricStoreClient.installPolicy}.
 *
 * A policy lives in the server, so every worker follows it, whatever language it is written in. By
 * default only what you name is changed.
 *
 * @example Retries for the whole type, a stricter state, and a week of history
 * ```ts
 * await client.installPolicy("order", {
 *   retry: { maxRetries: 3 },
 *   states: { charge: { mode: "fifo" } },
 *   retentionTtlMs: 7 * 86_400_000,
 *   indexedAttributes: ["region"]
 * });
 * ```
 */
export interface FlowPolicyOptions {
  /** `true` puts everything you do not name back to its default. `false`, the default, keeps it. */
  replace?: boolean;
  /**
   * Change the policy only if its `generation` is still this number, so that two deploys cannot
   * overwrite each other; otherwise the call throws {@link StalePolicyGenerationError}. `0` means:
   * only if there is no policy yet. Left out, it is not checked.
   */
  expectedGeneration?: number;
  /**
   * The one state that `mode` and `retry` are for. Left out, `retry` is for the whole type. Use
   * `states` for several.
   */
  state?: string;
  /** How Flows of `state` are given out. Needs `state`. */
  mode?: FlowStateMode;
  /** How failed attempts are repeated: for `state` when it is given, else for the whole type. */
  retry?: RetryPolicy;
  /** Rules for several states: state name to rule. */
  states?: Record<string, FlowStatePolicyLike>;
  /**
   * How long Flows are kept after they end, in milliseconds, up to a year. 7 days unless set. With
   * `state`, only those that end from it.
   */
  retentionTtlMs?: number;
  /** How many events of a Flow's history are kept. 100,000 unless set. With `state`, only there. */
  historyMaxEvents?: number;
  /** At most this many Flows of `state` run at once. Needs `state`. See {@link FlowStatePolicy}. */
  maxRunning?: number;
  /**
   * Give up on a Flow this long after it was made; it then ends as `failed`. `"infinity"` means no
   * limit. Holds for Flows made from now on.
   */
  maxActiveMs?: MaxActiveMs;
  /**
   * How often a Flow may be handed back, 0 to 1,000,000, before a release counts as a failed
   * attempt. 100 unless set. This stops a Flow that no worker can handle from going round for ever.
   * ferricstore2 0.2.11 or newer.
   */
  maxReleases?: number;
  /**
   * S3 archive class name (1 to 32 lowercase letters, digits, or hyphens, not `"none"`) to keep
   * finished Flows in when their retention ends, `null` to clear archiving for this type, or
   * `undefined` to leave unchanged. Type-level only; `ferricstore2 0.2.18` or newer.
   */
  archive?: string | null;
  /**
   * Attribute names, up to 3, that {@link FerricStoreClient.attributes},
   * {@link FerricStoreClient.attributeValues} and {@link FerricStoreClient.stats} can list and
   * count. An empty list removes them all.
   */
  indexedAttributes?: readonly string[];
  /**
   * Optional state-fact key name kept in the policy metadata. `ferricstore2` can filter by any
   * state fact directly.
   */
  indexedStateMeta?: string;
}

/**
 * Legacy request-context metadata retained for compatibility; `ferricstore2` does not implement
 * invocation commands that consume it.
 *
 * @example Look something up for one signed-in customer
 * ```ts
 * const requestContext: RequestContext = { subject: "user-42", tenant: "acme", scopes: ["invocation:create:*"] };
 * const invocation = await client.invocationGet("inv-1001", { requestContext });
 * ```
 */
export interface RequestContext {
  /** The person or service the call is for, such as a user id. Up to 4 KiB. */
  subject?: string;
  /** The customer or organisation it belongs to. Up to 4 KiB. */
  tenant?: string;
  /** What the caller may do: a list of up to 64 names, or one text with spaces between them. */
  scopes?: string | readonly string[];
}

/**
 * For calls that can be made on behalf of somebody else.
 *
 * @example Read an invocation for a tenant
 * ```ts
 * const options: RequestContextOptions = { requestContext: { tenant: "acme" } };
 * await client.invocationGet("inv-1001", options);
 * ```
 */
export interface RequestContextOptions {
  /** Who the call is made for. Left out, it is made for the account the client signed in with. */
  requestContext?: RequestContext;
}

/**
 * What to send along when an invocation is created. Legacy compatibility API; not supported by
 * `ferricstore2`.
 *
 * @example Start one, safely repeatable
 * ```ts
 * await client.invocationCreate("resize-photo", { photo: "cat.jpg" }, {
 *   idempotencyKey: "upload-77",
 *   context: { requestId: "req-9" }
 * });
 * ```
 */
export interface InvocationCreateOptions extends RequestContextOptions {
  /** Facts of your own to store with the invocation, such as a trace id. */
  context?: Record<string, unknown>;
  /** A name for this request. Sending it again with the same key does not start a second one. */
  idempotencyKey?: string;
}

/**
 * What can be changed on a Flow in the same write that moves it.
 *
 * A step can store what it found out and move the Flow on together, or not at all. The options of
 * `transition`, `complete`, `retry`, `fail` and `cancel` all contain these fields.
 *
 * @example Move an order on, and record who approved it
 * ```ts
 * await client.transition(job.id, {
 *   fromState: "running",
 *   toState: "ship",
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   attributesMerge: { approved: true },
 *   stateMeta: { approver: "team-a" },
 *   values: { approval: { by: "team-a", at: Date.now() } }
 * });
 * ```
 */
export interface MutateOptions {
  /** The Flow's partition, when it was made with one. */
  partitionKey?: string;
  /** A new payload for the next step, encoded by the codec. Unchanged by default. */
  payload?: unknown;
  /** Named values to store, each encoded by the codec. */
  values?: Record<string, unknown>;
  /** Named values that point at bytes stored in the same partition: name to reference. */
  valueRefs?: Record<string, string>;
  /** Names of values to take away. */
  dropValues?: string[];
  /**
   * Names in `values` or `valueRefs` that may replace what is there. Without it, a name that is
   * already set refuses the change, so two workers cannot overwrite each other unseen.
   */
  overrideValues?: string[];
  /** Attributes to set. Others stay as they are. */
  attributesMerge?: Record<string, CommandArgument>;
  /** Names of attributes to remove. */
  attributesDelete?: string[];
  /** Facts about the state the Flow goes to. Those of earlier states are kept. */
  stateMeta?: StateMeta;
  /**
   * A time to use in place of the current one, in milliseconds since 1970. For tests: leave it out
   * in production, so that each call uses the real time. It is neither the server's answer time nor
   * a timeout. ferricstore2 ignores it unless the node runs with `--client-clock true`.
   */
  nowMs?: number;
  /**
   * `true` reads the changed Flow back and returns it, for one more request. By default you get the
   * server's short `OK`.
   */
  returnRecord?: boolean;
}

/**
 * A change that only the worker holding the Flow may make.
 *
 * The two tokens prove it. They come with the claim, and change with every new claim, so a worker
 * that was too slow cannot overwrite the work of the one that took over: its call throws
 * {@link StaleLeaseError}.
 *
 * A job from {@link FerricStoreClient.claimJobs} can be spread into the options, as in
 * `{ ...job, result }`. Do not spread a whole {@link FlowRecord}: its payload and values would be
 * written again.
 *
 * @example Pass both tokens of the claimed job on
 * ```ts
 * const held: LeaseMutationOptions = {
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   partitionKey: job.partitionKey
 * };
 * await client.complete(job.id, { ...held, result: { shipped: true } });
 * ```
 */
export interface LeaseMutationOptions extends MutateOptions {
  /** The claim's lease token. */
  leaseToken: Buffer;
  /** The claim's fencing token. Goes up whenever the Flow is claimed again. */
  fencingToken: FencingToken;
}

/**
 * For how long a worker wants to keep a Flow it holds. For {@link FerricStoreClient.extendLease}.
 *
 * @example Keep a long video job for two more minutes
 * ```ts
 * await client.extendLease(job.id, {
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   partitionKey: job.partitionKey,
 *   leaseMs: 120_000
 * });
 * ```
 */
export interface ExtendLeaseOptions {
  /** The claim's lease token. */
  leaseToken: Buffer;
  /** The claim's fencing token. */
  fencingToken: FencingToken;
  /** Hold it this long, in milliseconds, counted from now and not from the old end. */
  leaseMs: number;
  /** The Flow's partition, when it was made with one. */
  partitionKey?: string;
  /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
  nowMs?: number;
  /**
   * `true` answers only whether it worked, in place of the whole Flow. Cheaper for a lease that is
   * renewed often.
   */
  returnOkOnSuccess?: boolean;
}

/**
 * Where a Flow goes next. For {@link FerricStoreClient.transition}.
 *
 * @example Packed: now it can be shipped, but not before tomorrow
 * ```ts
 * await client.transition(job.id, {
 *   fromState: "running",
 *   toState: "ship",
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   partitionKey: job.partitionKey,
 *   runAtMs: Date.now() + 86_400_000
 * });
 * ```
 */
export interface TransitionOptions extends LeaseMutationOptions {
  /**
   * The state it must be in now. For a Flow you hold that is `running`, whatever state you claimed
   * it from. Otherwise the call throws {@link FlowWrongStateError}.
   */
  fromState: string;
  /**
   * The state it goes to, up to 64 bytes. Neither `running` nor an end: finish with `complete`,
   * `fail` or `cancel`.
   */
  toState: string;
  /**
   * No worker gets it in the new state before this time, in milliseconds since 1970. Now by
   * default.
   */
  runAtMs?: number;
  /** A new priority: 0, 1 or 2. Unchanged by default. */
  priority?: number;
}

/**
 * Where a held Flow goes next while the same worker keeps it. For
 * {@link FerricStoreClient.stepContinue}.
 *
 * {@link FerricStoreClient.advance} does the same with a claimed job and needs fewer options.
 * Prefer it in new code.
 *
 * @example Go from checking to charging without giving the Flow back
 * ```ts
 * const next = await client.stepContinue(job.id, {
 *   fromState: "check",
 *   toState: "charge",
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   partitionKey: job.partitionKey,
 *   type: "order",
 *   returnJob: true
 * });
 * ```
 */
export interface StepContinueOptions extends Omit<LeaseMutationOptions, "returnRecord"> {
  /**
   * The step it is at: the state you claimed it from, not `running`. A wrong one throws
   * {@link FlowWrongStateError}.
   */
  fromState: string;
  /** The next step. If your lease runs out, the Flow is due in this state. */
  toState: string;
  /** Hold it this long from now, in milliseconds. 30,000 by default. */
  leaseMs?: number;
  /** A new name for the holder. Unchanged by default. */
  worker?: string;
  /**
   * `true` returns the renewed job with its new tokens, ready for the next call. `false`, the
   * default, returns the whole Flow.
   */
  returnJob?: boolean;
  /** The Flow's type, to put into the returned job. The server's short answer does not contain it. */
  type?: string;
}

/**
 * Where a held Flow goes next while you keep working on it. For {@link FerricStoreClient.advance}.
 *
 * @example The card was accepted: keep the charge id and go on to the receipt
 * ```ts
 * const next = await client.advance(job, {
 *   toState: "send-receipt",
 *   values: { chargeId: "ch_123" },
 *   leaseMs: 30_000
 * });
 * ```
 */
export interface AdvanceOptions extends Omit<MutateOptions, "returnRecord"> {
  /** The next step. If your lease runs out, another worker starts there and not at the beginning. */
  toState: string;
  /**
   * Hold the Flow this long from now, in milliseconds. In a handler, as long as the worker holds it
   * by default; elsewhere 30,000.
   */
  leaseMs?: number;
}

/**
 * A piece of work whose result is stored, so that it is not done again after a crash. For
 * {@link FerricStoreClient.step}.
 *
 * @example Charge the card once, also when the worker is restarted right after
 * ```ts
 * const { job: next, result: charge } = await client.step(job, {
 *   name: "charge-card",
 *   toState: "send-receipt",
 *   run: () => chargeCard(job.id, 1_999)
 * });
 * ```
 */
export interface StepOptions<TResult> extends AdvanceOptions {
  /**
   * The step's own name in this Flow. A result stored under it is returned in place of running
   * again. Keep it the same in every attempt and every release of your program, and use another one
   * for each step.
   */
  name: string;
  /**
   * The work. It runs in this process and is awaited; a thrown error stores nothing, and the Flow
   * stays where it is. If the process stops after the work but before the result is stored, it runs
   * again: give other systems an idempotency key made from the Flow's id.
   */
  run: () => TResult | PromiseLike<TResult>;
}

/**
 * What a stored step gives back: its result, and the job to go on with.
 *
 * @example Go on with the returned job, not the old one
 * ```ts
 * const step = await client.step(job, {
 *   name: "charge-card",
 *   toState: "send-receipt",
 *   run: () => chargeCard(job.id, 1_999)
 * });
 * await client.complete(step.job.id, { ...step.job, result: step.result });
 * ```
 */
export interface StepResult<TResult> {
  /** The Flow with its new tokens. The old job's tokens no longer work. */
  readonly job: ClaimedItem;
  /**
   * What `run` returned, now or in an earlier attempt. It went through the client's codec, so with
   * {@link JsonCodec} a `Date` comes back as text.
   */
  readonly result: TResult;
}

/**
 * One Flow to make and run through its steps. For {@link FerricStoreClient.runStepsMany}.
 *
 * @example Two imports of the same customer
 * ```ts
 * const items: RunStepsItem[] = [
 *   { id: "import-1", partitionKey: "customer-42" },
 *   { id: "import-2", partitionKey: "customer-42" }
 * ];
 * await client.runStepsMany(items, { type: "import", states: ["read", "store"], worker: "importer-1" });
 * ```
 */
export interface RunStepsItem {
  /** The new Flow's id. */
  id: string;
  /**
   * The group it belongs to. The `partitionKey` of the options by default, else one is chosen from
   * the id.
   */
  partitionKey?: string;
}

/**
 * Which steps to write for a batch of new Flows, from the first to `completed`. For
 * {@link FerricStoreClient.runStepsMany}.
 *
 * Meant for work that is already done and should be on record, and for load tests. The server runs
 * none of your code.
 *
 * @example Record finished imports with their three steps
 * ```ts
 * await client.runStepsMany([{ id: "import-1" }, { id: "import-2" }], {
 *   type: "import",
 *   states: ["read", "check", "store"],
 *   worker: "importer-1",
 *   result: { rows: 1_200 }
 * });
 * ```
 */
export interface RunStepsManyOptions {
  /** What kind of work it was. */
  type: string;
  /** The steps, in order. Give this or `steps`, not both. */
  states?: readonly string[];
  /**
   * A number of steps, up to 1,000, that are named `step_1`, `step_2` and so on. Give this or
   * `states`.
   */
  steps?: number;
  /** The name to record as the worker. */
  worker: string;
  /** How long the lease of each step is, in milliseconds. 30,000 by default. */
  leaseMs?: number;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
  /** The input, the same for every Flow. */
  payload?: unknown;
  /** The result, the same for every Flow. */
  result?: unknown;
  /** The partition for items that name none. */
  partitionKey?: string;
  /** How long to keep the Flows, in milliseconds. The policy's time by default, else 7 days. */
  retentionTtlMs?: number;
}

/**
 * What came out of a finished Flow. For {@link FerricStoreClient.complete}.
 *
 * @example Finish an order and keep it for 30 days
 * ```ts
 * await client.complete(job.id, {
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   partitionKey: job.partitionKey,
 *   result: { trackingNumber: "1Z999" },
 *   ttlMs: 30 * 86_400_000
 * });
 * ```
 */
export interface CompleteOptions extends LeaseMutationOptions {
  /**
   * What came out, encoded by the codec. Read it later with `client.get(id, { payload: true })`.
   * None by default.
   */
  result?: unknown;
  /** Keep the Flow this long from now, in milliseconds, in place of its retention. */
  ttlMs?: number;
}

/**
 * Why an attempt failed and when to try again. For {@link FerricStoreClient.retry}.
 *
 * @example The payment service asked to come back in a minute
 * ```ts
 * await client.retry(job.id, {
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   partitionKey: job.partitionKey,
 *   error: { message: "too many requests" },
 *   runAtMs: Date.now() + 60_000
 * });
 * ```
 */
export interface RetryOptions extends LeaseMutationOptions {
  /** What went wrong, encoded by the codec and kept with the Flow. */
  error?: unknown;
  /**
   * Try again at this time, in milliseconds since 1970, in place of the wait the policy would
   * choose.
   */
  runAtMs?: number;
}

/**
 * How to hand a Flow back undone. For {@link FerricStoreClient.release}.
 *
 * @example This worker has no graphics card: leave the video to another one
 * ```ts
 * await client.release(job.id, {
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   partitionKey: job.partitionKey,
 *   reason: "needs a GPU"
 * });
 * ```
 */
export interface ReleaseOptions {
  /** The claim's fencing token. */
  fencingToken: FencingToken;
  /** The claim's lease token. */
  leaseToken: Buffer;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
  /** The Flow's partition, when it was made with one. */
  partitionKey?: string;
  /** Why it is handed back, in 1 to 64 bytes. Kept in the history. */
  reason?: string;
  /** `true` reads the Flow back and returns it, for one more request. */
  returnRecord?: boolean;
  /** No worker gets it again before this time, in milliseconds since 1970. At once by default. */
  runAtMs?: number;
}

/**
 * How to hand several Flows back undone. For {@link FerricStoreClient.releaseMany}.
 *
 * @example The process stops: give the rest of the batch to others
 * ```ts
 * await client.releaseMany(undefined, remaining, { reason: "shutdown", independent: true });
 * ```
 */
export interface ReleaseManyOptions {
  /**
   * `true` hands each back on its own, so one lost lease does not hold up the others. `false`, the
   * default, hands back all or none, for a batch with one `partitionKey`.
   */
  independent?: boolean;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
  /** Why they are handed back, in 1 to 64 bytes. Kept in the history of each. */
  reason?: string;
  /** No worker gets them again before this time, in milliseconds since 1970. At once by default. */
  runAtMs?: number;
}

/**
 * Why a Flow ends without success. For {@link FerricStoreClient.fail}.
 *
 * @example The address does not exist, so trying again would not help
 * ```ts
 * await client.fail(job.id, {
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   partitionKey: job.partitionKey,
 *   error: { code: "unknown-address" }
 * });
 * ```
 */
export interface FailOptions extends LeaseMutationOptions {
  /** What went wrong, encoded by the codec and kept with the Flow. */
  error?: unknown;
  /** Keep the failed Flow this long from now, in milliseconds, in place of its retention. */
  ttlMs?: number;
}

/**
 * How to call a Flow off. For {@link FerricStoreClient.cancel}.
 *
 * You need no lease for a Flow that waits, only its current fencing token. One that a worker holds
 * needs both tokens.
 *
 * @example The customer cancelled the order
 * ```ts
 * const order = await client.get("order-1001");
 * if (order) {
 *   await client.cancel(order.id, {
 *     fencingToken: order.fencingToken,
 *     leaseToken: order.state === "running" ? order.leaseToken : undefined,
 *     reason: "customer request"
 *   });
 * }
 * ```
 */
export interface CancelOptions extends Omit<MutateOptions, "payload"> {
  /**
   * The Flow's current fencing token, from {@link FerricStoreClient.get}. `0` before the first
   * claim. An old one throws {@link StaleLeaseError}.
   */
  fencingToken: FencingToken;
  /**
   * The current lease token, needed only while a worker holds the Flow. Leave it out for a Flow
   * that waits: its record has an empty token, and the server refuses that.
   */
  leaseToken?: Buffer;
  /** Why, encoded by the codec. Read back as the Flow's `error`. */
  reason?: unknown;
  /** Keep the cancelled Flow this long from now, in milliseconds, in place of its retention. */
  ttlMs?: number;
}

/**
 * Which Flows of one partition to list. For {@link FerricStoreClient.list},
 * {@link FerricStoreClient.byRoot} and the other list methods.
 *
 * @example The last 20 orders of a customer that wait for review
 * ```ts
 * const waiting = await client.list("order", {
 *   partitionKey: "customer-42",
 *   state: "review",
 *   count: 20
 * });
 * ```
 */
export interface ReadOptions {
  /** The partition to look in. Required: a list never goes over all partitions. */
  partitionKey: string;
  /** The most Flows to return, 1 to 100. 100 by default. */
  count?: number;
  /** Only Flows changed at or after this time, in milliseconds since 1970. */
  fromMs?: number;
  /** Only Flows changed at or before this time, in milliseconds since 1970. */
  toMs?: number;
  /** `true`, the default: the newest first. `false`: the oldest first. */
  rev?: boolean;
  /** Only Flows in this state. `list` takes `queued` when it is left out; `"any"` lists every state. */
  state?: string;
  /** `true` lists only Flows that have ended: completed, failed or cancelled. */
  terminalOnly?: boolean;
  /**
   * Not available: these lists are queries, and `true` throws a `TypeError`. Old Flows are included
   * anyway.
   */
  includeCold?: boolean;
  /** Not available: these lists are queries, and `true` throws a `TypeError`. */
  consistentProjection?: boolean;
  /**
   * Only Flows with all these attributes. A number and a text are different: `5` does not find
   * `"5"`.
   */
  attributes?: Record<string, CommandArgument>;
}

/**
 * Which events of a Flow's history to read. For {@link FerricStoreClient.history}.
 *
 * @example The last five failed attempts, with their errors
 * ```ts
 * const attempts = await client.history("order-1001", {
 *   event: "retry",
 *   count: 5,
 *   values: true
 * });
 * ```
 */
export interface HistoryOptions {
  /** The Flow's partition, when it was made with one. */
  partitionKey?: string;
  /** The most events, the newest ones. 10,000 by default, which is also the most. */
  count?: number;
  /** Start at this event id, included. */
  fromEvent?: string;
  /** End at this event id, included. */
  toEvent?: string;
  /** Only events at or after this time, in milliseconds since 1970. */
  fromMs?: number;
  /** Only events at or before this time, in milliseconds since 1970. */
  toMs?: number;
  /** Only events from this version of the Flow on. The version goes up by one with every change. */
  fromVersion?: number;
  /** Only events up to this version of the Flow. */
  toVersion?: number;
  /** `true`: the newest first. `false`, the default: in the order they happened. */
  rev?: boolean;
  /** Only events of this kind, such as `claimed`, `retry` or `completed`. */
  event?: string;
  /** Only what this worker did. */
  worker?: string;
  /**
   * On FerricStore: `true` also reads events that were moved out of memory. ferricstore2 always
   * reads all of them and ignores this.
   */
  includeCold?: boolean;
  /**
   * On FerricStore: `true` waits until the newest events are readable. ferricstore2 always shows
   * them and ignores this.
   */
  consistentProjection?: boolean;
  /** `true` also brings the payload, result and error of each event. `false` by default. */
  values?: boolean;
  /** Leave out values larger than this, in bytes. 65,536 by default, which is also the most. */
  payloadMaxBytes?: number;
}

/**
 * State facts to search for: a plain map for the state that is searched, or one map for each state.
 *
 * @example Orders that Ann reviewed, whatever state they are in now
 * ```ts
 * const stateMeta: SearchStateMeta = { review: { reviewer: "Ann" } };
 * const reviewed = await client.search("order", { partitionKey: "customer-42", state: "any", stateMeta });
 * ```
 */
export type SearchStateMeta = StateMeta | Record<string, StateMeta>;

/**
 * What to search Flows by. For {@link FerricStoreClient.search}; give at least one attribute or
 * state fact.
 *
 * @example Failed orders from one region
 * ```ts
 * const failed = await client.search("order", {
 *   partitionKey: "customer-42",
 *   state: "failed",
 *   attributes: { region: "eu" }
 * });
 * ```
 */
export interface SearchOptions extends ReadOptions {
  /** Only Flows with all these attributes. */
  attributes?: Record<string, CommandArgument>;
  /** Only Flows with all these state facts. See {@link SearchStateMeta}. */
  stateMeta?: SearchStateMeta;
}

/**
 * Settings by name, for the management calls that pass them to the server as they are.
 *
 * Which names count depends on the server, so this is not checked here.
 *
 * @example The settings of a namespace
 * ```ts
 * const settings: ManagementPairs = { owner: "billing" };
 * await client.ensureNamespace("customer-42", settings);
 * ```
 */
export type ManagementPairs = Record<string, CommandArgument>;
