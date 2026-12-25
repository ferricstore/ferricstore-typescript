import type { CommandArgument } from "./internal.js";
import type { FencingToken } from "./types.js";

/**
 * An answer of a management command: fields by their server names, such as `created_at_ms`.
 *
 * Fields that a newer server adds are there too. The text values can be bytes: compare them with
 * `String(value)`.
 *
 * @example Read a field the SDK has no type for
 * ```ts
 * const budget: FlowAdminRecord | null = await client.budgetGet("tokens:customer-42");
 * console.log(String(budget?.scope), budget?.used);
 * ```
 */
export type FlowAdminRecord = Record<string, unknown>;

/**
 * What an `everyMs` schedule does after the server was down: `"fire_once"` makes one Flow for all
 * the times that were missed.
 *
 * @example Say it in so many words
 * ```ts
 * const catchupPolicy: ScheduleCatchupPolicy = "fire_once";
 * await client.scheduleCreate("refresh-prices", { everyMs: 60_000, catchupPolicy, target: { type: "refresh-prices" } });
 * ```
 */
export type ScheduleCatchupPolicy = "fire_once";
/**
 * When a schedule fires: `"cron"` at times of the calendar, `"interval"` again and again, `"delay"`
 * once after a wait, and `"one_shot"` once at a given time.
 *
 * You rarely write it: the field you set (`cron`, `everyMs`, `delayMs` or `atMs`) decides.
 *
 * @example List only the calendar schedules
 * ```ts
 * const kind: ScheduleKind = "cron";
 * const nightly = await client.scheduleList({ kind });
 * ```
 */
export type ScheduleKind = "one_shot" | "delay" | "interval" | "cron";
/**
 * Where a schedule is: `"active"`, `"paused"`, `"running"` (making a Flow at this moment), or at
 * its end: `"completed"`, `"failed"` or `"cancelled"`.
 *
 * @example Find schedules that stopped with an error
 * ```ts
 * const state: ScheduleState = "failed";
 * for (const schedule of await client.scheduleList({ state })) {
 *   console.warn(schedule.id, schedule.end_reason, schedule.last_planning_error);
 * }
 * ```
 */
export type ScheduleState = "active" | "paused" | "running" | "completed" | "failed" | "cancelled";
/**
 * What a schedule does when it is time again and the Flow it made last has not ended yet.
 *
 * - `"allow"`, the default: make the next one all the same.
 * - `"skip"`: leave this time out.
 * - `"queue_after_previous"`: make it once the last one has ended.
 * - `"fail_schedule"`: stop the schedule in the state `failed`, for a person to look at.
 *
 * @example Never run two backups at once
 * ```ts
 * const overlapPolicy: ScheduleOverlapPolicy = "skip";
 * await client.scheduleCreate("backup", { cron: "0 2 * * *", overlapPolicy, target: { type: "backup" } });
 * ```
 */
export type ScheduleOverlapPolicy = "allow" | "skip" | "queue_after_previous" | "fail_schedule";

/**
 * One schedule as the server keeps it. Returned by `scheduleCreate`, `scheduleGet`,
 * `schedulePause`, `scheduleResume` and `scheduleList`.
 *
 * @example See when the next report is due
 * ```ts
 * const schedule: ScheduleRecord | null = await client.scheduleGet("daily-report");
 * if (schedule?.next_run_at_ms) console.log(new Date(schedule.next_run_at_ms), schedule.fire_count);
 * ```
 */
export type ScheduleRecord = FlowAdminRecord & {
  /** The schedule's name. */
  id: string;
  /** When it fires. See {@link ScheduleKind}. */
  kind: ScheduleKind;
  /** Where it is. See {@link ScheduleState}. */
  state: ScheduleState;
  /** The Flow it makes: type, state, id prefix and so on. */
  target: Record<string, unknown>;
  /** When the schedule was made, in milliseconds since 1970. */
  created_at_ms: number;
  /** The time between two Flows, in milliseconds. `null` unless it is an interval. */
  every_ms: number | null;
  /** The cron expression. `null` unless it is a cron schedule. */
  cron: string | null;
  /** The zone the cron hours are in, such as `Europe/Rome`. `null` unless it is a cron schedule. */
  timezone: string | null;
  /** What it does about missed times: `fire_once` for an interval, `null` for the other kinds. */
  catchup_policy: ScheduleCatchupPolicy | null;
  /** How many missed times have been made up for by a single Flow, since the schedule was made. */
  coalesced_count: number;
  /** When it last made up for missed times, in milliseconds since 1970. */
  last_catchup_at_ms?: number | null;
  /** How many missed times that last Flow stood for. */
  last_coalesced_count: number;
  /** Why the next time could not be found, when the schedule failed for that reason. */
  last_planning_error?: string | null;
  /** What it does when the last Flow has not ended yet. See {@link ScheduleOverlapPolicy}. */
  overlap_policy: ScheduleOverlapPolicy;
  /**
   * With `queue_after_previous`: how long it waits before looking again, in milliseconds. `null`
   * when it was not set.
   */
  overlap_retry_ms: number | null;
  /** When it is next due, in milliseconds since 1970. Empty once it has ended. */
  next_run_at_ms?: number | null;
  /** How many Flows it has made. */
  fire_count: number;
  /** How many times in a row the server has tried to make the current Flow. */
  attempts: number;
  /** How many times were left out because of its overlap policy. */
  skipped_count: number;
};

/**
 * What came of one round of firing due schedules. For {@link FerricStoreClient.scheduleFireDue}.
 *
 * @example Check the round in a test
 * ```ts
 * const round: ScheduleFireDueResult = await client.scheduleFireDue({ limit: 10 });
 * console.log(`${round.fired} fired, ${round.skipped} skipped`);
 * for (const [id, message] of round.errors) console.error(id, message);
 * ```
 */
export type ScheduleFireDueResult = FlowAdminRecord & {
  /** How many due schedules were taken. */
  claimed: number;
  /** How many Flows were made. */
  fired: number;
  /** How many times were left out because of an overlap policy. */
  skipped: number;
  /** How many missed times were made up for by another Flow. */
  coalesced: number;
  /** The schedules that failed: pairs of schedule id and message. */
  errors: [string, string][];
  /** Why the round ended early. Empty when it did not; the numbers above still count. */
  claim_error?: string | null;
  /** The id of the last Flow that was made. */
  last_target_id?: string;
  /** Why the last skipped time was skipped. */
  last_skip_reason?: string;
};

/**
 * What came of firing one schedule by hand. For {@link FerricStoreClient.scheduleFire}.
 *
 * @example Run the report now
 * ```ts
 * const run: ScheduleFireResult = await client.scheduleFire("daily-report");
 * if (run.fired) console.log("made", run.target_id);
 * else console.log("not made:", run.reason);
 * ```
 */
export type ScheduleFireResult = FlowAdminRecord & {
  /** 1 when a Flow was made, else 0. */
  fired: 0 | 1;
  /** 1 when the overlap policy left it out, else 0. */
  skipped: 0 | 1;
  /** The id of the Flow that was made. */
  target_id?: string;
  /** Why none was made. */
  reason?: string;
  /** The schedule as it is now. */
  schedule: ScheduleRecord;
};

/**
 * Which Flows to count. For {@link FerricStoreClient.stats}.
 *
 * @example How many failed orders from the EU does this customer have?
 * ```ts
 * const { count } = await client.stats("order", {
 *   state: "failed",
 *   partitionKey: "customer-42",
 *   attributes: { region: "eu" }
 * }) as { count: number };
 * ```
 */
export interface FlowStatsOptions {
  /**
   * The state to count. `queued` by default. `"any"` counts every state and needs an attribute that
   * the type's policy lists in `indexedAttributes`.
   */
  state?: string;
  /** Only this partition. Left out, only Flows that were made without one. */
  partitionKey?: string;
  /** Sent as `COUNT`. A count is one number whatever you give here, so leave it out. */
  count?: number;
  /** Only Flows with these attributes. */
  attributes?: Record<string, CommandArgument>;
  /**
   * On FerricStore: `true` waits until the newest changes are counted. ferricstore2 always counts
   * them and ignores this.
   */
  consistentProjection?: boolean;
}

/**
 * Which attribute names or values to list. For {@link FerricStoreClient.attributes} and
 * {@link FerricStoreClient.attributeValues}.
 *
 * @example The regions with failed orders
 * ```ts
 * const regions = await client.attributeValues("order", "region", { state: "failed", count: 20 });
 * ```
 */
export interface AttributeQueryOptions {
  /** Only Flows in this state. `queued` by default; `"any"` looks at every state. */
  state?: string;
  /** Only this partition. Left out, only Flows that were made without one. */
  partitionKey?: string;
  /** The most names or values, up to 1,000. 100 by default. */
  count?: number;
  /**
   * On FerricStore: `true` waits until the newest changes are listed. ferricstore2 always shows
   * them and ignores this.
   */
  consistentProjection?: boolean;
}

/**
 * When a schedule fires and which Flow it makes. For {@link FerricStoreClient.scheduleCreate}.
 *
 * Give exactly one of `cron`, `everyMs`, `delayMs` and `atMs`.
 *
 * @example A report every weekday at nine, Roman time
 * ```ts
 * await client.scheduleCreate("daily-report", {
 *   cron: "0 9 * * MON-FRI",
 *   timezone: "Europe/Rome",
 *   target: { type: "report", id_prefix: "report", payload: { kind: "daily" } },
 *   overlapPolicy: "skip"
 * });
 * ```
 */
export interface ScheduleOptions {
  /**
   * The Flow to make, with the server's field names: `type` (required), `state`, `id_prefix`,
   * `partition_key`, `priority`, `payload`, `values`, `payload_ref`, `value_refs`,
   * `correlation_id`. Its ids are `<id_prefix>:<time>:<count>`; a schedule that fires once may name
   * the `id` itself. Payload and values together may have 8 KiB. An object as payload is stored as
   * JSON; a text is stored as it is and not passed through your codec, so for {@link JsonCodec}
   * workers give an object or `JSON.stringify(text)`.
   */
  target: Record<string, unknown>;
  /** Which of the four kinds it is. Follows from the field you set, so you can leave it out. */
  kind?: ScheduleKind;
  /** Fire once, at this time, in milliseconds since 1970. */
  atMs?: number;
  /** Fire once, this many milliseconds from now. */
  delayMs?: number;
  /** Do not fire before this time, in milliseconds since 1970. An interval starts now by default. */
  startAtMs?: number;
  /** Fire again and again, with this many milliseconds in between. */
  everyMs?: number;
  /**
   * Fire at times of the calendar. Five fields: minute, hour, day of month, month, day of week.
   * `0 9 * * MON-FRI` is nine o'clock on weekdays.
   */
  cron?: string;
  /**
   * The zone that `cron` hours are in, such as `Europe/Rome`; it follows summer time. `Etc/UTC` by
   * default.
   */
  timezone?: string;
  /**
   * Only with `everyMs`: what to do about times missed while the server was down. `fire_once`, the
   * default and only choice, makes one Flow for all of them.
   */
  catchupPolicy?: ScheduleCatchupPolicy;
  /**
   * What to do when the last Flow has not ended yet. `allow` by default. See
   * {@link ScheduleOverlapPolicy}.
   */
  overlapPolicy?: ScheduleOverlapPolicy;
  /**
   * With `queue_after_previous`: how long to wait before looking whether the last Flow has ended,
   * in milliseconds. 1,000 by default; it doubles up to 30 seconds.
   */
  overlapRetryMs?: number;
  /** End the schedule after this many Flows. No limit by default. */
  maxFires?: number;
  /** Do not fire after this time, in milliseconds since 1970. */
  endAtMs?: number;
  /**
   * `true` replaces a schedule of the same name. `false`, the default, throws
   * {@link FlowAlreadyExistsError} when there is one.
   */
  overwrite?: boolean;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
  /**
   * Further fields by their server names, such as `{ expected_version: 3 }` to overwrite only what
   * you have read.
   */
  extraOptions?: Record<string, CommandArgument>;
}

/**
 * Which schedules to list. For {@link FerricStoreClient.scheduleList}.
 *
 * @example Everything that fires within the next hour
 * ```ts
 * const soon = await client.scheduleList({ fromMs: Date.now(), toMs: Date.now() + 3_600_000 });
 * ```
 */
export interface ScheduleListOptions {
  /** Only schedules of this kind. */
  kind?: ScheduleKind;
  /**
   * Only schedules in this state, or `"all"`. `active` by default, so paused ones are not in the
   * list unless you ask.
   */
  state?: ScheduleState | "all";
  /** Only cron schedules in this zone. */
  timezone?: string;
  /** Only schedules that make Flows of this type. */
  targetType?: string;
  /** Only those due at or after this time, in milliseconds since 1970. */
  fromMs?: number;
  /** Only those due at or before this time, in milliseconds since 1970. */
  toMs?: number;
  /** The most schedules, up to 1,000. 100 by default. */
  count?: number;
  /** `true`: the latest due first. `false`, the default: the next one first. */
  rev?: boolean;
}

/**
 * How many due schedules to fire. For {@link FerricStoreClient.scheduleFireDue}, which only tests
 * need: the server fires by itself.
 *
 * @example Fire what is due, in a test
 * ```ts
 * await client.scheduleFireDue({ limit: 10, worker: "schedule-test" });
 * ```
 */
export interface ScheduleFireDueOptions {
  /**
   * Fire as if it were this time, in milliseconds since 1970. ferricstore2 ignores it unless the
   * node runs with `--client-clock true`.
   */
  nowMs?: number;
  /** The name to do it under. The node's own by default. */
  worker?: string;
  /** How long one schedule may take to make its Flow, in milliseconds. 30,000 by default. */
  leaseMs?: number;
  /** Wait this long for a schedule to become due, in milliseconds. Do not wait by default. */
  blockMs?: number;
  /** The most schedules to fire. 100 by default. */
  limit?: number;
}

/**
 * The time to fire a schedule for. For {@link FerricStoreClient.scheduleFire}.
 *
 * @example Fire at a fixed time, in a test on a node that takes its clock from the client
 * ```ts
 * await client.scheduleFire("daily-report", { nowMs: 1_770_000_000_000 });
 * ```
 */
export interface ScheduleFireOptions {
  /**
   * Make the Flow as if it were this time, in milliseconds since 1970. Now by default.
   */
  fireAtMs?: number;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
}

/**
 * What you are about to do in another system. For {@link FerricStoreClient.effectReserve}.
 *
 * @example Reserve a charge before you call the payment service
 * ```ts
 * await client.effectReserve(job.id, "charge", "payment", {
 *   partitionKey: job.partitionKey,
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   operationDigest: "sha256:amount=1999;currency=EUR",
 *   idempotencyKey: `${job.id}:charge`
 * });
 * ```
 */
export interface EffectReserveOptions {
  /** The Flow's partition, when it was made with one. */
  partitionKey?: string;
  /** The claim's lease token. The server refuses the call without it. */
  leaseToken?: Buffer;
  /** The claim's fencing token. The server refuses the call without it. */
  fencingToken?: FencingToken;
  /**
   * A hash of what will be done, such as the amount and the address. The same effect with another
   * digest is refused, which catches a changed order.
   */
  operationDigest: string;
  /** The key you give the other system. The server requires one. */
  idempotencyKey?: string;
  /**
   * The group this effect is counted under in {@link FerricStoreClient.governanceOverview}, such as
   * `payments`.
   */
  governanceScope?: string;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
}

/**
 * Which Flow an effect belongs to, and the proof that you hold it.
 *
 * @example Read an effect of a Flow in a partition
 * ```ts
 * const effect = await client.effectGet("order-1001", "charge", { partitionKey: "customer-42" });
 * ```
 */
export interface EffectStatusOptions {
  /** The Flow's partition, when it was made with one. */
  partitionKey?: string;
  /** The claim's lease token. Needed to change an effect, not to read it. */
  leaseToken?: Buffer;
  /** The claim's fencing token. Needed to change an effect, not to read it. */
  fencingToken?: FencingToken;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
}

/**
 * What the other system answered. For {@link FerricStoreClient.effectConfirm}.
 *
 * @example Note the charge's id
 * ```ts
 * await client.effectConfirm(job.id, "charge", {
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   partitionKey: job.partitionKey,
 *   externalId: "ch_123",
 *   latencyMs: 340
 * });
 * ```
 */
export interface EffectConfirmOptions extends EffectStatusOptions {
  /** What the other system calls it, such as the charge's id. */
  externalId?: string;
  /** How long it took, in milliseconds. Shown in the ledger. */
  latencyMs?: number;
}

/**
 * Why the effect did not happen. For {@link FerricStoreClient.effectFail}.
 *
 * @example The card was declined
 * ```ts
 * await client.effectFail(job.id, "charge", {
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   partitionKey: job.partitionKey,
 *   error: "card_declined"
 * });
 * ```
 */
export interface EffectFailOptions extends EffectStatusOptions {
  /** The other system's error. */
  error?: string;
  /** A note of your own. */
  reason?: string;
  /** How long it took to fail, in milliseconds. */
  latencyMs?: number;
}

/**
 * How a reserved effect was undone. For {@link FerricStoreClient.effectCompensate}.
 *
 * @example The booking was taken back before it was confirmed
 * ```ts
 * await client.effectCompensate(job.id, "book-courier", {
 *   leaseToken: job.leaseToken,
 *   fencingToken: job.fencingToken,
 *   partitionKey: job.partitionKey,
 *   reason: "customer changed the address"
 * });
 * ```
 */
export interface EffectCompensateOptions extends EffectStatusOptions {
  /** What the other system calls the undoing, such as a refund's id. */
  externalId?: string;
  /** Why it was undone. */
  reason?: string;
}

/**
 * What a person should decide. For {@link FerricStoreClient.approvalRequest}.
 *
 * @example Ask before a large refund, with a day to answer
 * ```ts
 * await client.approvalRequest("refund-1001", {
 *   flowId: "order-1001",
 *   scope: "refunds",
 *   reason: "refund of 900 EUR",
 *   requestedBy: "support-bot",
 *   timeoutMs: 86_400_000
 * });
 * ```
 */
export interface ApprovalRequestOptions {
  /** The Flow that asks. The answer does not move it: send it a signal when you record the decision. */
  flowId: string;
  /** What it is about, such as `refunds`. You can list approvals by it. */
  scope: string;
  /** Why you ask. Show it to the person who decides. */
  reason?: string;
  /** Who asks. */
  requestedBy?: string;
  /** Who may decide. For your own screens: the server does not check it. */
  assignees?: readonly string[];
  /** A note on the rule that made you ask, such as the hash of its text. */
  policyHash?: string;
  /** A note on the version of that rule. */
  policyVersion?: string | number;
  /**
   * How long there is to answer, in milliseconds. Afterwards the approval counts as expired. No
   * limit by default.
   */
  timeoutMs?: number;
  /** The same as a time, in milliseconds since 1970. Give one of the two. */
  expiresAtMs?: number;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
}

/**
 * Which approvals to list. For {@link FerricStoreClient.approvalList}.
 *
 * @example What waits for a decision
 * ```ts
 * const open = await client.approvalList({ status: "pending", scope: "refunds" });
 * ```
 */
export interface ApprovalListOptions {
  /** Only `pending`, `approved`, `rejected` or `expired` ones. */
  status?: string;
  /** Only those about this. */
  scope?: string;
  /** Only this partition. */
  partitionKey?: string;
  /** Only those of this Flow. */
  flowId?: string;
  /** The most approvals, up to 1,000. 100 by default. */
  limit?: number;
}

/**
 * How long workers should leave a broken service alone. For {@link FerricStoreClient.circuitOpen}.
 *
 * @example Stop calling the payment service for a minute
 * ```ts
 * await client.circuitOpen("payments", { openMs: 60_000 });
 * ```
 */
export interface CircuitOpenOptions {
  /** How long until a worker may try the service again, in milliseconds. 30,000 by default. */
  openMs?: number;
  /**
   * Your own rule for opening it, such as 5 failures. The server stores it so that every worker
   * reads the same number; it does not count for you. 5 by default.
   */
  failureThreshold?: number;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
}

/**
 * How large a budget is, and the name of a reservation. For
 * {@link FerricStoreClient.budgetReserve}.
 *
 * @example Up to a million tokens a day for one customer
 * ```ts
 * await client.budgetReserve("tokens:customer-42", 2_000, {
 *   limit: 1_000_000,
 *   windowMs: 86_400_000,
 *   reservationId: `${job.id}:summary`
 * });
 * ```
 */
export interface BudgetReserveOptions {
  /** How much there is in one window. Needed the first time, and then remembered. */
  limit?: number;
  /**
   * How long a window lasts, in milliseconds; afterwards the budget is full again. Needed the first
   * time.
   */
  windowMs?: number;
  /**
   * Your name for this reservation. Using it again reserves nothing more, so a repeated request is
   * safe. The server makes one up by default.
   */
  reservationId?: string;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
}

/**
 * Notes to store with what was spent. For {@link FerricStoreClient.budgetCommit}.
 *
 * @example Which model used the tokens
 * ```ts
 * await client.budgetCommit("tokens:customer-42", `${job.id}:summary`, 1_730, {
 *   usage: { model: "small", calls: 3 }
 * });
 * ```
 */
export interface BudgetCommitOptions {
  /** Notes of your own, such as the model. */
  usage?: Record<string, unknown>;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
}

/**
 * Which budgets to list. For {@link FerricStoreClient.budgetList}; {@link LimitListOptions} has the
 * same fields for limits.
 *
 * @example The first 20 budgets
 * ```ts
 * const budgets = await client.budgetList({ limit: 20 });
 * ```
 */
export interface AdminListOptions {
  /** Only this one, by its name. */
  scope?: string;
  /** Only this partition. */
  partitionKey?: string;
  /** The most entries, up to 1,000. 100 by default. */
  limit?: number;
}

/**
 * Which limits to list. For {@link FerricStoreClient.limitList}.
 *
 * @example All limits
 * ```ts
 * const limits = await client.limitList({ limit: 1_000 });
 * ```
 */
export interface LimitListOptions extends AdminListOptions {
  /**
   * Show what is in use at this time, in milliseconds since 1970. Now by default; ferricstore2
   * ignores it unless the node runs with `--client-clock true`.
   */
  nowMs?: number;
}

/**
 * How many credits to take from a limit, and for how long. For
 * {@link FerricStoreClient.limitLease}.
 *
 * @example This worker may make up to 10 of the 50 allowed calls
 * ```ts
 * await client.limitLease("openai-calls", { shardId: 3, amount: 10, ttlMs: 60_000, limit: 50 });
 * ```
 */
export interface LimitLeaseOptions {
  /**
   * Who is asking: a number that this worker keeps, from 0. On ferricstore2 it must be lower than
   * the node's number of shards, 16 by default.
   */
  shardId: number;
  /** How many credits you want, 1 to 1,000. You can get fewer: read the answer. */
  amount: number;
  /** How long they are yours, in milliseconds. Afterwards they go back, unless you ask again. */
  ttlMs: number;
  /** How many credits there are for everybody. Needed the first time, and then remembered. */
  limit?: number;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
}

/**
 * How many of your credits to use. For {@link FerricStoreClient.limitSpend}.
 *
 * @example Use one credit for one call
 * ```ts
 * const spent = await client.limitSpend("openai-calls", { shardId: 3, amount: 1 });
 * ```
 */
export interface LimitAmountOptions {
  /** The number you leased the credits with. */
  shardId: number;
  /** How many credits to use. */
  amount: number;
  /**
   * Keep all credits of this lease for at least this long from now, in milliseconds. Left out, their
   * time stays as it is; it never gets shorter.
   */
  ttlMs?: number;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
}

/**
 * Which used credits to give back. For {@link FerricStoreClient.limitRelease}.
 *
 * @example The call is over
 * ```ts
 * const spent = await client.limitSpend("openai-calls", { shardId: 3, amount: 1 });
 * const reservationIds = (spent.reservation_ids as unknown[]).map(String);
 * await client.limitRelease("openai-calls", { shardId: 3, reservationIds });
 * ```
 */
export interface LimitReleaseOptions {
  /** The number you leased the credits with. */
  shardId: number;
  /** The ids that {@link FerricStoreClient.limitSpend} returned as `reservation_ids`. */
  reservationIds: readonly string[];
  /** How many credits these are. Counted from the ids by default. */
  amount?: number;
}

/**
 * Which entries of a Flow's ledger to read. For {@link FerricStoreClient.governanceLedger}.
 *
 * @example The last ten things this order did outside
 * ```ts
 * const entries = await client.governanceLedger("order-1001", { rev: true, limit: 10 });
 * ```
 */
export interface GovernanceLedgerOptions {
  /** The Flow's partition, when it was made with one. */
  partitionKey?: string;
  /** The most entries, up to 1,000. 100 by default. */
  limit?: number;
  /** Only entries at or after this time, in milliseconds since 1970. */
  fromMs?: number;
  /** Only entries at or before this time, in milliseconds since 1970. */
  toMs?: number;
  /** `true`: the newest first. `false`, the default: in the order they happened. */
  rev?: boolean;
}
