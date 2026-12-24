import { FerricStoreError } from "./errors.js";

/**
 * A value for one `@name` in a query: a text, bytes, a number or a boolean.
 *
 * The kind must fit the field: `5` and `"5"` are different, and a state or an id is a text.
 *
 * @example Three kinds
 * ```ts
 * const values: FlowQueryParameter[] = ["customer-42", 1_770_000_000_000, true];
 * ```
 */
export type FlowQueryParameter = string | Buffer | boolean | number | bigint;
/**
 * The values for all `@names` in a query. Every name in the query must be there, and no other.
 *
 * @example The values of one query
 * ```ts
 * const params: FlowQueryParameters = { customer: "customer-42", state: "failed" };
 * const { kind } = await client.query(
 *   "FROM runs WHERE partition_key = @customer AND state = @state RETURN COUNT",
 *   params
 * );
 * ```
 */
export type FlowQueryParameters = Readonly<Record<string, FlowQueryParameter>>;
/**
 * One found Flow or event, by field name.
 *
 * A Flow's id is `id`, also when the query says `run_id`. Texts are bytes: use `String(value)`. A
 * field that the Flow does not have is absent.
 *
 * @example Read two fields
 * ```ts
 * const page = await client.query(
 *   "FROM runs WHERE partition_key = @customer ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS",
 *   { customer: "customer-42" }
 * );
 * const rows: readonly FlowQueryRecord[] = page.kind === "records" ? page.records : [];
 * for (const row of rows) console.log(String(row.id), String(row.state));
 * ```
 */
export type FlowQueryRecord = Readonly<Record<string, unknown>>;
/**
 * A whole number from the server: a `number`, or a `bigint` when it is too large for one.
 *
 * @example Show a count
 * ```ts
 * const result = await client.query(
 *   "FROM runs WHERE partition_key = @customer RETURN COUNT",
 *   { customer: "customer-42" }
 * );
 * const total: FlowQueryInteger = result.kind === "count" ? result.count : 0;
 * console.log(total.toLocaleString());
 * ```
 */
export type FlowQueryInteger = number | bigint;

/**
 * Whether there are more results, and how to get them.
 *
 * @example Read all pages
 * ```ts
 * const text = `FROM runs WHERE partition_key = @customer ORDER BY updated_at_ms DESC LIMIT 100`;
 * let next: FlowQueryPage | undefined;
 * do {
 *   const result = await client.query(
 *     `${text} ${next?.cursor ? "CURSOR @cursor " : ""}RETURN RECORDS`,
 *     { customer: "customer-42", ...next?.cursor ? { cursor: next.cursor } : {} }
 *   );
 *   if (result.kind !== "records") break;
 *   console.log(result.records.length);
 *   next = result.page;
 * } while (next.hasMore);
 * ```
 */
export interface FlowQueryPage {
  /** Whether there is another page. */
  readonly hasMore: boolean;
  /**
   * Where the next page starts. Send the same query with `CURSOR @cursor` and this value within
   * five minutes. Do not store or change it.
   */
  readonly cursor?: string;
}

/**
 * How exact and how fresh an answer is.
 *
 * @example Does it include the change of a moment ago?
 * ```ts
 * const result = await client.query(
 *   "FROM runs WHERE partition_key = @customer RETURN COUNT",
 *   { customer: "customer-42" }
 * );
 * const quality: FlowQueryQuality = result.quality;
 * if (quality.freshness !== "current") console.log("the newest changes may be missing");
 * ```
 */
export interface FlowQueryQuality {
  /**
   * `authoritative`: read from the Flows themselves. `projected_exact`: read from an index that is
   * exact up to a moment ago. `exact`: known without reading.
   */
  readonly exactness: "authoritative" | "projected_exact" | "exact" | "not_applicable";
  /** `current`: with all changes so far. `projection_watermark`: the index may be a moment behind. */
  readonly freshness: "current" | "projection_watermark" | "not_applicable";
  /** `complete`, or `unavailable` for a plan that was refused. */
  readonly coverage: "complete" | "unavailable";
  /**
   * `none`: there are no pages. `complete`: this was the last one. The two `seek` values: more
   * pages follow, and changes in between can show in them.
   */
  readonly pagination: "none" | "complete" | "authenticated_seek" | "live_seek";
}

/**
 * What a query cost the server.
 *
 * @example Watch a query that is run often
 * ```ts
 * const { usage } = await client.query(
 *   "FROM runs WHERE partition_key = @customer AND state = @state RETURN COUNT",
 *   { customer: "customer-42", state: "failed" }
 * );
 * const cost: FlowQueryUsage = usage;
 * console.log(`${cost.scannedEntries} entries in ${cost.wallTimeUs} µs`);
 * ```
 */
export interface FlowQueryUsage {
  /** How many index ranges were opened. */
  readonly rangeSeeks: number;
  /** How many pages were read from them. */
  readonly rangePages: number;
  /**
   * How many index entries were looked at. Far more than `resultRecords` means that no index fits
   * well.
   */
  readonly scannedEntries: number;
  /** How many bytes of index were looked at. */
  readonly scannedBytes: number;
  /** How many whole Flows had to be read. */
  readonly hydratedRecords: number;
  /** How many times a condition was checked that no index covers. */
  readonly residualChecks: number;
  /** How many entries were found twice and dropped. */
  readonly duplicateEntries: number;
  /** How many records came back; 1 for a count. */
  readonly resultRecords: number;
  /** The size of the answer in bytes. */
  readonly responseBytes: number;
  /** The most memory the query used, in bytes. */
  readonly memoryHighWaterBytes: number;
  /** How long the server took, in microseconds. */
  readonly wallTimeUs: number;
}

/**
 * @internal
 *
 * What every answer to a query has.
 */
interface FlowQueryResultBase {
  /** The format of the answer. */
  readonly version: "ferric.flow.query.result/v1";
  /** How exact and how fresh the answer is. */
  readonly quality: FlowQueryQuality;
  /** What the query cost the server. */
  readonly usage: FlowQueryUsage;
  /** The server's answer as it came, for fields the SDK does not know. */
  readonly raw: Readonly<Record<string, unknown>>;
}

/**
 * A page of Flows or events. The answer to a query with `RETURN RECORDS` or `RETURN RECORD`.
 *
 * @example One Flow by its id
 * ```ts
 * const result = await client.query(
 *   "FROM runs WHERE run_id = @id RETURN RECORD (run_id, state)",
 *   { id: "order-1001" }
 * );
 * const found: FlowQueryRecordsResult | undefined = result.kind === "records" ? result : undefined;
 * console.log(String(found?.records[0]?.state));
 * ```
 */
export interface FlowQueryRecordsResult extends FlowQueryResultBase {
  /** Always `"records"`. */
  readonly kind: "records";
  /** The Flows or events. Empty when none match. */
  readonly records: readonly FlowQueryRecord[];
  /** Whether there are more. */
  readonly page: FlowQueryPage;
}

/**
 * A number of Flows. The answer to a query with `RETURN COUNT`.
 *
 * @example How many orders failed?
 * ```ts
 * const result = await client.query(
 *   "FROM runs WHERE partition_key = @customer AND state = @state RETURN COUNT",
 *   { customer: "customer-42", state: "failed" }
 * );
 * const failed: FlowQueryCountResult | undefined = result.kind === "count" ? result : undefined;
 * console.log(failed?.count);
 * ```
 */
export interface FlowQueryCountResult extends FlowQueryResultBase {
  /** Always `"count"`. */
  readonly kind: "count";
  /** How many Flows match. */
  readonly count: FlowQueryInteger;
}

/**
 * The answer to a query: records or a count. `kind` tells which.
 *
 * @example Handle both
 * ```ts
 * const result: FlowQueryResult = await client.query(
 *   "FROM runs WHERE partition_key = @customer RETURN COUNT",
 *   { customer: "customer-42" }
 * );
 * console.log(result.kind === "count" ? result.count : result.records.length);
 * ```
 */
export type FlowQueryResult = FlowQueryRecordsResult | FlowQueryCountResult;

/**
 * Where in the query an error is.
 *
 * @example Point at it
 * ```ts
 * const query = "FROM runs WERE state = 'failed' RETURN COUNT";
 * try {
 *   await client.query(query);
 * } catch (error) {
 *   if (!(error instanceof FlowQueryError)) throw error;
 *   const at: FlowQueryErrorPosition | undefined = error.position;
 *   if (at) console.log(`${query}\n${" ".repeat(at.column - 1)}^ ${error.serverMessage}`);
 * }
 * ```
 */
export interface FlowQueryErrorPosition {
  /** The position in bytes from the start of the query, counted from 1. */
  readonly byte: number;
  /** The line, counted from 1. */
  readonly line: number;
  /** The column in that line, counted from 1. */
  readonly column: number;
}

/**
 * The parts of a query error. For {@link formatFlowQueryErrorMessage}.
 *
 * @example The parts by hand
 * ```ts
 * const parts: FlowQueryErrorFormatOptions = {
 *   code: "unsupported_field",
 *   message: "unknown field",
 *   hint: "use updated_at_ms"
 * };
 * console.log(formatFlowQueryErrorMessage(parts));
 * ```
 */
export interface FlowQueryErrorFormatOptions {
  /** The server's code, such as `invalid_syntax`. */
  readonly code: string;
  /** The server's message. */
  readonly message: string;
  /** What exactly is wrong. */
  readonly detail?: string;
  /** What to do about it. */
  readonly hint?: string;
  /** Where in the query it is. */
  readonly position?: FlowQueryErrorPosition;
}

/**
 * Puts the parts of a query error into one line for a log or a screen.
 *
 * {@link FlowQueryError} has done this already in its `message`; use it for errors you have stored
 * in parts.
 *
 * @param options - The parts. Only `code` and `message` are required.
 * @returns The message, then code, position, detail and hint as far as they are given.
 *
 * @example One line
 * ```ts
 * console.log(formatFlowQueryErrorMessage({
 *   code: "invalid_syntax",
 *   message: "query is not valid",
 *   position: { byte: 11, line: 1, column: 11 },
 *   hint: "did you mean WHERE?"
 * }));
 * ```
 */
export function formatFlowQueryErrorMessage(
  options: FlowQueryErrorFormatOptions
): string {
  let header = options.message;
  const code = options.code.trim();
  if (code.length > 0) {
    header += ` [${code}]`;
  }
  if (options.position != null) {
    header += ` (line ${options.position.line}, column ${options.position.column}, byte ${options.position.byte})`;
  }
  const detail = options.detail?.trim();
  const hint = options.hint?.trim();
  const hasDetail = detail != null && detail.length > 0;
  const hasHint = hint != null && hint.length > 0;
  if (hasDetail && hasHint) {
    const separator = /[.!?]$/u.test(detail) ? " " : ". ";
    return `${header} — ${detail}${separator}Hint: ${hint}`;
  }
  if (hasDetail) {
    return `${header} — ${detail}`;
  }
  if (hasHint) {
    return `${header} — Hint: ${hint}`;
  }
  return header;
}

/**
 * The server refused a query, or could not finish it.
 *
 * `message` says everything in one line. `code` is the part to compare in a program; `detail` and
 * `hint` say what to change. A query that is refused as too costly often needs only one more
 * condition: see {@link FerricStoreClient.explain}.
 *
 * @example Tell a wrong query from an expired page
 * ```ts
 * try {
 *   await client.query("FROM runs WHERE state = 'failed' RETURN COUNT");
 * } catch (error) {
 *   if (!(error instanceof FlowQueryError)) throw error;
 *   if (error.code === "query_cursor_expired") console.log("start again at the first page");
 *   else console.error(error.code, error.hint);
 * }
 * ```
 */
export class FlowQueryError extends FerricStoreError {
  /**
   * What kind of error it is, such as `invalid_syntax`, `unsupported_field`, `missing_parameter` or
   * `query_cursor_expired`.
   */
  override readonly code: string;
  /** The server's message alone, without code, position and hint. */
  readonly serverMessage: string;
  /** What exactly is wrong. */
  readonly detail?: string;
  /** What to do about it. */
  readonly hint?: string;
  /** Where in the query it is, when the server says so. */
  readonly position?: FlowQueryErrorPosition;
  /** Further facts by name, such as the limit that was exceeded. */
  readonly context?: Readonly<Record<string, unknown>>;

  /**
   * Made by the SDK from the server's answer.
   *
   * @param options - The parts of the error.
   */
  constructor(options: {
    readonly code: string;
    readonly message: string;
    readonly detail?: string;
    readonly hint?: string;
    readonly retryable: boolean;
    readonly safeToRetry: boolean;
    readonly retryAfterMs: number;
    readonly position?: FlowQueryErrorPosition;
    readonly context?: Readonly<Record<string, unknown>>;
    readonly raw: unknown;
    readonly cause?: unknown;
  }) {
    super(formatFlowQueryErrorMessage(options), {
      cause: options.cause,
      raw: options.raw,
      retryable: options.retryable,
      safeToRetry: options.safeToRetry,
      retryAfterMs: options.retryAfterMs
    });
    this.code = options.code;
    this.serverMessage = options.message;
    this.detail = options.detail;
    this.hint = options.hint;
    this.position = options.position;
    this.context = options.context;
  }
}

/**
 * Which optional abilities a query asks for, and whether the server has them.
 *
 * @example What is missing?
 * ```ts
 * const plan = await client.explain(
 *   "FROM runs WHERE partition_key = @customer RETURN COUNT",
 *   { customer: "customer-42" }
 * );
 * const capabilities: FlowExplainCapabilities | undefined = plan.capabilities;
 * if (capabilities?.missing.length) console.log("upgrade the server for", capabilities.missing);
 * ```
 */
export interface FlowExplainCapabilities {
  /** What the query asks for. */
  readonly requested: readonly string[];
  /** What the server has. */
  readonly available: readonly string[];
  /** What the server does not have. */
  readonly missing: readonly string[];
  /** The server's answer as it came. */
  readonly raw: Readonly<Record<string, unknown>>;
}

/**
 * How the server answers a query: which index it takes, and what that costs. From
 * {@link FerricStoreClient.explain}.
 *
 * @example Does it use an index range?
 * ```ts
 * const plan: FlowExplainResult = await client.explain(
 *   "FROM runs WHERE partition_key = @customer AND state = @state ORDER BY updated_at_ms DESC LIMIT 20 RETURN RECORDS",
 *   { customer: "customer-42", state: "failed" }
 * );
 * console.log(plan.status, String(plan.plan.path), plan.estimate);
 * ```
 */
export interface FlowExplainResult {
  /** The format of the answer. */
  readonly version: "ferric.flow.explain/v1";
  /** The same for queries that differ only in their values. Good for grouping them in a log. */
  readonly queryFingerprint: string;
  /**
   * `planned`: it would run. `executed`: it ran, for {@link FerricStoreClient.explainAnalyze}.
   * `rejected`: it would be refused, see `diagnostic`.
   */
  readonly status: "planned" | "rejected" | "executed";
  /**
   * The chosen way: its `path`, index, and which conditions the index covers. In the server's field
   * names.
   */
  readonly plan: Readonly<Record<string, unknown>>;
  /** How much work is expected, and at most possible. */
  readonly estimate: Readonly<Record<string, unknown>>;
  /** How old and how sure the numbers behind the estimate are. */
  readonly stats?: Readonly<Record<string, unknown>>;
  /** How exact and how fresh the answer will be. */
  readonly quality?: FlowQueryQuality;
  /** The limits that no query may exceed. */
  readonly bounds: Readonly<Record<string, unknown>>;
  /** How much of each limit the query uses, in millionths: `500000` is half. */
  readonly pressure?: Readonly<Record<string, unknown>>;
  /** Why this way was chosen. */
  readonly decision?: Readonly<Record<string, unknown>>;
  /** Other ways, and why they lost. */
  readonly alternatives: readonly Readonly<Record<string, unknown>>[];
  /** Which optional abilities the query asks for. */
  readonly capabilities?: FlowExplainCapabilities;
  /** What it really cost. Only after {@link FerricStoreClient.explainAnalyze}. */
  readonly actual?: FlowQueryUsage;
  /** Why the query would be refused, and what to change. */
  readonly diagnostic?: FlowQueryError;
  /** The server's answer as it came. */
  readonly raw: Readonly<Record<string, unknown>>;
}

/**
 * Which version of the index list a server has.
 *
 * @example Do two servers agree?
 * ```ts
 * const registry: FlowQueryIndexRegistry = (await client.queryIndexes()).registry;
 * console.log(registry.catalogVersion, registry.epoch);
 * ```
 */
export interface FlowQueryIndexRegistry {
  /** Goes up whenever the list changes. */
  readonly epoch: FlowQueryInteger;
  /** The version of the built-in list, which comes with the server's release. */
  readonly catalogVersion: FlowQueryInteger;
}

/**
 * Whether one part of the index machinery works: `"ready"` or `"unavailable"`.
 *
 * @example Warn when something is down
 * ```ts
 * const state: FlowQueryIndexServiceState = (await client.queryIndexes()).services.lifecycleWorker;
 * if (state !== "ready") console.warn("indexes are not being built");
 * ```
 */
export type FlowQueryIndexServiceState = "ready" | "unavailable";

/**
 * The parts of the server that keep the indexes, and whether they work.
 *
 * @example Is everything ready?
 * ```ts
 * const services: FlowQueryIndexServices = (await client.queryIndexes()).services;
 * console.log(services.registry, services.lifecycleWorker, services.statisticsWorker);
 * ```
 */
export interface FlowQueryIndexServices {
  /** The list of indexes. */
  readonly registry: FlowQueryIndexServiceState;
  /** What builds and removes indexes. Without it a new index never gets ready. */
  readonly lifecycleWorker: FlowQueryIndexServiceState;
  /** Where the numbers for the estimates are kept. */
  readonly statisticsStore: FlowQueryIndexServiceState;
  /** What collects them. Without it plans are more careful, not wrong. */
  readonly statisticsWorker: FlowQueryIndexServiceState;
  /** The server's answer as it came. */
  readonly raw: Readonly<Record<string, unknown>>;
}

/**
 * One field of an index.
 *
 * @example The order an index is good for
 * ```ts
 * const [index] = (await client.queryIndexes()).indexes;
 * const fields: readonly FlowQueryIndexField[] = index?.fields ?? [];
 * console.log(fields.map((field) => `${field.name} ${field.direction}`).join(", "));
 * ```
 */
export interface FlowQueryIndexField {
  /** The field's name as in a query. */
  readonly name: string;
  /** The order in which it is stored: `asc` or `desc`. */
  readonly direction: "asc" | "desc";
  /** `hashed`: only good for "equals". `ordered`: also for ranges and sorting. */
  readonly encoding: "hashed" | "ordered";
  /** The server's answer as it came. */
  readonly raw: Readonly<Record<string, unknown>>;
}

/**
 * The storage formats of an index. Names to compare between servers, nothing to interpret.
 *
 * @example Compare after an upgrade
 * ```ts
 * const [index] = (await client.queryIndexes()).indexes;
 * const format: FlowQueryIndexFormat | undefined = index?.format;
 * console.log(format?.queryRow, format?.entry);
 * ```
 */
export interface FlowQueryIndexFormat {
  /** The format of the short copy of a Flow that queries read. */
  readonly queryRow: string;
  /** The format of the index keys. */
  readonly key: string;
  /** The format of the index entries. */
  readonly entry: string;
  /** The format of the notes that lead from a Flow to its entries. */
  readonly reverse: string;
  /** The format of the exact counters, when the index has any. */
  readonly counter?: string;
  /** The server's answer as it came. */
  readonly raw: Readonly<Record<string, unknown>>;
}

/**
 * How much of the data an index covers.
 *
 * @example Is it complete?
 * ```ts
 * const [index] = (await client.queryIndexes()).indexes;
 * const coverage: FlowQueryIndexCoverage | undefined = index?.coverage;
 * console.log(`${coverage?.completeShards} of ${coverage?.totalShards} parts`);
 * ```
 */
export interface FlowQueryIndexCoverage {
  /** How many parts of the data are covered. Must equal `totalShards` before queries use the index. */
  readonly completeShards: FlowQueryInteger;
  /** How many parts there are. */
  readonly totalShards: FlowQueryInteger;
  /** Whether the finished index was checked: `pending`, `passed` or `failed`. */
  readonly validation: "pending" | "passed" | "failed";
  /** The server's answer as it came. */
  readonly raw: Readonly<Record<string, unknown>>;
}

/**
 * How far a piece of work on an index is. Part of {@link FlowQueryIndexBuild} and
 * {@link FlowQueryIndexValidation}.
 *
 * @example In percent
 * ```ts
 * const [index] = (await client.queryIndexes()).indexes;
 * const progress: FlowQueryIndexProgress | undefined = index?.build;
 * if (progress) console.log(100 * Number(progress.completedShards) / Number(progress.totalShards));
 * ```
 */
export interface FlowQueryIndexProgress {
  /** What the numbers are about. */
  readonly scope: "catalog_build";
  /** How many parts of the data are in which phase. */
  readonly phaseCounts: Readonly<Record<string, FlowQueryInteger>>;
  /** The phases that are going on now, from `pending` to `done`. */
  readonly currentPhases: readonly string[];
  /** How many parts are finished. */
  readonly completedShards: FlowQueryInteger;
  /** How many parts there are. */
  readonly totalShards: FlowQueryInteger;
  /** The server's answer as it came. */
  readonly raw: Readonly<Record<string, unknown>>;
}

/**
 * How far the building of an index is.
 *
 * @example Watch a new index
 * ```ts
 * const [index] = (await client.queryIndexes()).indexes;
 * const build: FlowQueryIndexBuild | undefined = index?.build;
 * console.log(build?.currentPhases, build?.scannedRecords);
 * ```
 */
export interface FlowQueryIndexBuild extends FlowQueryIndexProgress {
  /** How many Flows have been read so far. */
  readonly scannedRecords: FlowQueryInteger;
  /** How many index entries have been written. */
  readonly writtenEntries: FlowQueryInteger;
  /** How many bytes that is. */
  readonly writtenBytes: FlowQueryInteger;
}

/**
 * The check that a finished index agrees with the Flows.
 *
 * @example Did it pass?
 * ```ts
 * const [index] = (await client.queryIndexes()).indexes;
 * const validation: FlowQueryIndexValidation | undefined = index?.validation;
 * if (validation?.status === "failed") console.error(validation.failureReason, validation.mismatches);
 * ```
 */
export interface FlowQueryIndexValidation extends FlowQueryIndexProgress {
  /** `pending`, `passed` or `failed`. A failed index is not used. */
  readonly status: "pending" | "passed" | "failed";
  /** How many Flows were compared. */
  readonly checkedRecords: FlowQueryInteger;
  /** How many index entries were compared. */
  readonly checkedEntries: FlowQueryInteger;
  /** How many differences were found. 0 when all is well. */
  readonly mismatches: FlowQueryInteger;
  /** Why it failed. */
  readonly failureReason?: string;
  /** When it was checked, in milliseconds since 1970. */
  readonly validatedAtMs?: FlowQueryInteger;
}

/**
 * How far the removal of an old index is.
 *
 * @example Is an old index still being removed?
 * ```ts
 * const { indexes } = await client.queryIndexes();
 * const retirements: FlowQueryIndexRetirement[] = indexes.map((index) => index.retirement);
 * console.log(retirements.filter((retirement) => retirement.status === "pending").length);
 * ```
 */
export interface FlowQueryIndexRetirement {
  /**
   * `not_applicable` for an index in use, `pending` while it is being removed, `complete`
   * afterwards.
   */
  readonly status: "not_applicable" | "pending" | "complete";
  /** How many parts of the data are in which phase. */
  readonly phaseCounts?: Readonly<Record<string, FlowQueryInteger>>;
  /** The phases that are going on now. */
  readonly currentPhases?: readonly string[];
  /** How many parts are finished. */
  readonly completedShards?: FlowQueryInteger;
  /** How many parts there are. */
  readonly totalShards?: FlowQueryInteger;
  /** How many index entries have been removed. */
  readonly deletedEntries?: FlowQueryInteger;
  /** How many bytes that is. */
  readonly deletedBytes?: FlowQueryInteger;
  /** How many notes that lead from a Flow to its entries were changed. */
  readonly rewrittenReverseRows?: FlowQueryInteger;
  /** The server's answer as it came. */
  readonly raw: Readonly<Record<string, unknown>>;
}

/**
 * How fresh the numbers are that the server's estimates for an index use.
 *
 * @example Are the estimates good?
 * ```ts
 * const [index] = (await client.queryIndexes()).indexes;
 * const statistics: FlowQueryIndexStatistics | undefined = index?.statistics;
 * console.log(statistics?.status, statistics?.oldestAgeMs);
 * ```
 */
export interface FlowQueryIndexStatistics {
  /**
   * `fresh` is best. With `stale`, `future`, `mixed`, `missing` or `unavailable` the server
   * estimates more carefully.
   */
  readonly status: "fresh" | "stale" | "future" | "mixed" | "missing" | "unavailable";
  /** How many samples there are. */
  readonly samples: FlowQueryInteger;
  /** How many of them are new enough. */
  readonly freshSamples: FlowQueryInteger;
  /** How many are too old. */
  readonly staleSamples: FlowQueryInteger;
  /** How many carry a time that has not come yet, because a clock was wrong. */
  readonly futureSamples: FlowQueryInteger;
  /** When the oldest was taken, in milliseconds since 1970. */
  readonly oldestCollectedAtMs?: FlowQueryInteger;
  /** When the newest was taken, in milliseconds since 1970. */
  readonly newestCollectedAtMs?: FlowQueryInteger;
  /** How old the oldest is, in milliseconds. */
  readonly oldestAgeMs?: FlowQueryInteger;
  /** How old the newest is, in milliseconds. */
  readonly newestAgeMs?: FlowQueryInteger;
  /** The server's answer as it came. */
  readonly raw: Readonly<Record<string, unknown>>;
}

/**
 * One index that queries can use: its fields, its state, and how far its building is.
 *
 * @example Which indexes are not ready?
 * ```ts
 * const { indexes } = await client.queryIndexes();
 * const waiting = indexes.filter((index: FlowQueryIndex) => !index.queryable);
 * console.log(waiting.map((index) => `${index.id} is ${index.state}`));
 * ```
 */
export interface FlowQueryIndex {
  /** The index's name. */
  readonly id: string;
  /** The version of its definition. */
  readonly version: FlowQueryInteger;
  /** This one build of it. */
  readonly buildId: string;
  /** What it is an index of: always `runs`. */
  readonly source: "runs";
  /** `building`, `validating`, `active`, `retiring` or `failed`. Only an `active` one is used. */
  readonly state: "building" | "validating" | "active" | "retiring" | "failed";
  /** Whether queries can use it now. */
  readonly queryable: boolean;
  /**
   * Its fields in order. A query is fast when its "equals" conditions fit the first ones and its
   * order the next.
   */
  readonly fields: readonly FlowQueryIndexField[];
  /** The kinds of queries it was made for. */
  readonly workloads: readonly string[];
  /** For how many leading fields it keeps an exact count. */
  readonly countPrefixes: readonly number[];
  /** The fields it can return without reading the Flow. */
  readonly coveringFields: readonly string[];
  /** Its storage formats. */
  readonly format: FlowQueryIndexFormat;
  /** How much of the data it covers. */
  readonly coverage: FlowQueryIndexCoverage;
  /** How far its building is. */
  readonly build: FlowQueryIndexBuild;
  /** Whether it was checked. */
  readonly validation: FlowQueryIndexValidation;
  /** How far its removal is. */
  readonly retirement: FlowQueryIndexRetirement;
  /** How fresh the numbers for the estimates are. */
  readonly statistics: FlowQueryIndexStatistics;
  /** The server's answer as it came. */
  readonly raw: Readonly<Record<string, unknown>>;
}

/**
 * All indexes of a server. From {@link FerricStoreClient.queryIndexes}.
 *
 * @example Wait until all are ready after an upgrade
 * ```ts
 * const status: FlowQueryIndexStatus = await client.queryIndexes();
 * const ready = status.indexes.every((index) => index.state !== "building" && index.state !== "validating");
 * console.log(ready ? "ready" : "still building");
 * ```
 */
export interface FlowQueryIndexStatus {
  /** The format of the answer. */
  readonly contractVersion: "ferric.flow.query.indexes/v1";
  /** When the server looked, in milliseconds since 1970. */
  readonly observedAtMs: FlowQueryInteger;
  /** After how many milliseconds a sample counts as too old. */
  readonly statisticsMaxAgeMs: FlowQueryInteger;
  /** The version of the index list. */
  readonly registry: FlowQueryIndexRegistry;
  /** The parts of the server that keep the indexes. */
  readonly services: FlowQueryIndexServices;
  /** The indexes. */
  readonly indexes: readonly FlowQueryIndex[];
  /** The server's answer as it came. */
  readonly raw: Readonly<Record<string, unknown>>;
}
