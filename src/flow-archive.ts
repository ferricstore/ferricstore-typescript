import { Buffer } from "node:buffer";
import type { Codec } from "./codecs.js";
import {
  append,
  appendBool,
  booleanResponse,
  field,
  integer,
  type CommandArgument
} from "./internal.js";
import { flowRecordFromResp, type FlowRecord } from "./types.js";

/** Maximum history events returned in one `FLOW.ARCHIVE.GET` answer. */
export const MAX_ARCHIVE_HISTORY_EVENTS = 10_000;
/** Maximum Flows returned in one `FLOW.ARCHIVE.LIST` page. */
export const MAX_ARCHIVE_LIST_LIMIT = 1_000;
/** Valid policy archive class pattern: 1 to 32 lowercase ASCII letters, digits, or hyphens. */
const ARCHIVE_CLASS_PATTERN = /^[a-z0-9-]{1,32}$/u;

/**
 * Options for {@link FerricStoreClient.archiveStatus} (`FLOW.ARCHIVE.STATUS`, ADR-068).
 *
 * @example Ask for stored bucket object keys as well
 * ```ts
 * const options: ArchiveStatusOptions = { objects: true };
 * const status = await client.archiveStatus(options);
 * console.log(status.objects?.length ?? 0);
 * ```
 */
export interface ArchiveStatusOptions {
  /** Include the list of stored pack object keys (`true`), or omit them (`false`, default). */
  readonly objects?: boolean;
}

/**
 * Per-class totals and pending backlog reported by {@link FerricStoreClient.archiveStatus}.
 *
 * @example Inspect waiting backlog for one class
 * ```ts
 * const status = await client.archiveStatus();
 * const classes: readonly ArchiveClassStatus[] = status.classes;
 * for (const cls of classes) console.log(cls.archiveClass, cls.packs, cls.waiting);
 * ```
 */
export interface ArchiveClassStatus {
  /** The archive class name (for example `"audit"`). */
  readonly archiveClass: string;
  /** Alias for {@link archiveClass} matching the server's `class` field. */
  readonly class: string;
  /** Number of stored packs in this class. */
  readonly packs: number;
  /** Number of Flows stored across packs in this class. */
  readonly flows: number;
  /** Compressed bytes stored in S3 for this class. */
  readonly bytes: number;
  /** Uncompressed Flow image bytes before compression. */
  readonly rawBytes: number;
  /** Earliest finish timestamp (ms since epoch) in this class, or `null` when empty. */
  readonly finishedFromMs: number | null;
  /** Latest finish timestamp (ms since epoch) in this class, or `null` when empty. */
  readonly finishedToMs: number | null;
  /** Packs currently being uploaded or awaiting unfinished cleanup. */
  readonly begun: number;
  /** Finished Flows waiting on the node to be packed. */
  readonly waiting: number;
  /** Disk bytes occupied by waiting Flows on the node. */
  readonly waitingBytes: number;
  /** When the oldest waiting Flow's retention ended (ms since epoch), or `null` when none wait. */
  readonly waitingSinceMs: number | null;
  /** Waiting Flows whose local files could not be read. */
  readonly unreadable: number;
}

/**
 * Archive health, totals, backlog, and optional object inventory from
 * {@link FerricStoreClient.archiveStatus}.
 *
 * @example Verify the node has an archive configured and no recent errors
 * ```ts
 * const status: ArchiveStatus = await client.archiveStatus();
 * console.log(status.configured, status.lastError, status.classes.length);
 * ```
 */
export interface ArchiveStatus {
  /** Whether this node has an archive bucket configured. */
  readonly configured: boolean;
  /** Error text from the last failed archive attempt, or `null` since one succeeded. */
  readonly lastError: string | null;
  /** Timestamp (ms since epoch) of {@link lastError}, or `null` when none. */
  readonly lastErrorAtMs: number | null;
  /** Per-class archive totals and backlog. */
  readonly classes: readonly ArchiveClassStatus[];
  /** Stored bucket object keys when `objects: true` was requested. */
  readonly objects?: readonly string[];
}

/**
 * A pack that could not be read or whose object was deleted while scanning the archive.
 *
 * @example Log unreadable packs noticed during an archive read
 * ```ts
 * const record = await client.archiveGet("invoice-7", { partitionKey: "acme" });
 * const unreadable: readonly ArchiveUnreadablePack[] = record?.archive.unreadable ?? [];
 * for (const pack of unreadable) console.warn(pack.pack, pack.why);
 * ```
 */
export interface ArchiveUnreadablePack {
  /** The pack UUID that could not be read. */
  readonly pack: string;
  /** Reason reported by the server (damaged, frozen, deleted, and so on). */
  readonly why: string;
}

/**
 * Archive provenance attached to {@link ArchivedFlowRecord}.
 *
 * @example Inspect which class and pack hold an archived Flow
 * ```ts
 * const record = await client.archiveGet("invoice-7", { partitionKey: "acme" });
 * const meta: ArchiveFlowMetadata | undefined = record?.archive;
 * console.log(meta?.archiveClass, meta?.pack);
 * ```
 */
export interface ArchiveFlowMetadata {
  /** The archive class storing this Flow. */
  readonly archiveClass: string;
  /** Alias for {@link archiveClass} matching the server's `class` field. */
  readonly class: string;
  /** The UUIDv7 name of the pack holding this Flow. */
  readonly pack: string;
  /** Newer packs that could not be read or were deleted and may have held a later run. */
  readonly unreadable: readonly ArchiveUnreadablePack[];
}

/**
 * A Flow returned by {@link FerricStoreClient.archiveGet} or
 * {@link FerricStoreClient.archiveRestore}, decoded with the client's codec just like
 * {@link FerricStoreClient.get}.
 *
 * @typeParam TPayload - The decoded payload type.
 *
 * @example Read an archived Flow and its trailing history
 * ```ts
 * const record: ArchivedFlowRecord | null = await client.archiveGet("invoice-7", {
 *   partitionKey: "acme",
 *   history: 10
 * });
 * console.log(record?.state, record?.archive.pack, record?.history?.length);
 * ```
 */
export interface ArchivedFlowRecord<TPayload = unknown> extends FlowRecord<TPayload> {
  /** Archive class, pack UUID, and any unreadable newer packs. */
  readonly archive: ArchiveFlowMetadata;
  /** Trailing history events (`[eventId, fields]`) when `history` was requested on `archiveGet`. */
  readonly history?: readonly unknown[];
}

/**
 * Options for {@link FerricStoreClient.archiveGet} (`FLOW.ARCHIVE.GET`, ADR-068).
 *
 * @example Fetch an archived Flow with its last 20 events
 * ```ts
 * const options: ArchiveGetOptions = { partitionKey: "acme", history: 20, maxBytes: 65_536 };
 * const record = await client.archiveGet("invoice-7", options);
 * console.log(record?.state);
 * ```
 */
export interface ArchiveGetOptions {
  /** The partition the Flow was created with. A Flow made with one is not found without it. */
  readonly partitionKey?: string;
  /** Earliest finish timestamp in ms since epoch (inclusive). */
  readonly fromMs?: number;
  /** Latest finish timestamp in ms since epoch (inclusive). */
  readonly toMs?: number;
  /** Number of trailing history events to include, 0 to 10,000 (default 0). */
  readonly history?: number;
  /** Omit payloads, results, errors, or values larger than this many bytes. */
  readonly maxBytes?: number;
}

/**
 * Options for {@link FerricStoreClient.archiveList} and
 * {@link FerricStoreClient.iterateArchiveList} (`FLOW.ARCHIVE.LIST`, ADR-068).
 *
 * @example List completed invoices for one tenant
 * ```ts
 * const options: ArchiveListOptions = { partitionKey: "acme", state: "completed", limit: 100 };
 * const page = await client.archiveList("invoice", options);
 * console.log(page.flows.length, page.cursor);
 * ```
 */
export interface ArchiveListOptions {
  /** Filter to Flows in this partition. */
  readonly partitionKey?: string;
  /** Filter to Flows that finished in this state (for example `"completed"` or `"failed"`). */
  readonly state?: string;
  /** Earliest finish timestamp in ms since epoch (inclusive). */
  readonly fromMs?: number;
  /** Latest finish timestamp in ms since epoch (inclusive). */
  readonly toMs?: number;
  /** Maximum Flows to return per page, 1 to 1,000 (default 100). */
  readonly limit?: number;
  /** Cursor from a previous {@link ArchiveListPage} to continue scanning. */
  readonly cursor?: string;
}

/**
 * One archived Flow entry from {@link FerricStoreClient.archiveList} or
 * {@link FerricStoreClient.iterateArchiveList}.
 *
 * @example Print id, finish time, and pack of each archived Flow
 * ```ts
 * for await (const summary of client.iterateArchiveList("invoice")) {
 *   const item: ArchivedFlowSummary = summary;
 *   console.log(item.id, item.finishedAtMs, item.pack);
 * }
 * ```
 */
export interface ArchivedFlowSummary {
  /** The Flow's id. */
  readonly id: string;
  /** The Flow's partition key. */
  readonly partitionKey: string;
  /** The Flow's type. */
  readonly type: string;
  /** Terminal state the Flow finished in. */
  readonly state: string;
  /** Creation timestamp in ms since epoch. */
  readonly createdAtMs: number;
  /** Finish timestamp in ms since epoch. */
  readonly finishedAtMs: number;
  /** Flow version when archived. */
  readonly version: number;
  /** Archive class storing this pack. */
  readonly archiveClass: string;
  /** Alias for {@link archiveClass} matching the server's `class` field. */
  readonly class: string;
  /** UUIDv7 pack name. */
  readonly pack: string;
}

/**
 * One page returned by {@link FerricStoreClient.archiveList}.
 *
 * Continue paging until `cursor === null`, even if `flows` is empty on an intermediate page.
 *
 * @example Page manually until cursor is null
 * ```ts
 * let cursor: string | undefined;
 * do {
 *   const page: ArchiveListPage = await client.archiveList("invoice", { cursor });
 *   console.log(page.flows.length);
 *   cursor = page.cursor ?? undefined;
 * } while (cursor != null);
 * ```
 */
export interface ArchiveListPage {
  /** Flows found in the scanned slice of packs, newest pack first. */
  readonly flows: readonly ArchivedFlowSummary[];
  /** Next-page cursor, or `null` once all packs have been scanned. */
  readonly cursor: string | null;
  /** Packs whose indexes could not be read during this page scan. */
  readonly unreadable: readonly ArchiveUnreadablePack[];
}

/**
 * Options for {@link FerricStoreClient.archiveRestore} (`FLOW.ARCHIVE.RESTORE`, ADR-068).
 *
 * @example Restore an archived invoice for 24 hours
 * ```ts
 * const options: ArchiveRestoreOptions = { partitionKey: "acme", retentionTtlMs: 86_400_000 };
 * const restored = await client.archiveRestore("invoice-7", options);
 * console.log(restored.id, restored.archive.pack);
 * ```
 */
export interface ArchiveRestoreOptions {
  /** The partition the Flow was created with. */
  readonly partitionKey?: string;
  /** Earliest finish timestamp in ms since epoch (inclusive). */
  readonly fromMs?: number;
  /** Latest finish timestamp in ms since epoch (inclusive). */
  readonly toMs?: number;
  /** How long the restored Flow stays on the node from now, in ms (positive integer). */
  readonly retentionTtlMs?: number;
}

/**
 * Options for {@link FerricStoreClient.archiveErase} (`FLOW.ARCHIVE.ERASE`, ADR-068).
 *
 * @example Erase all archived runs of a Flow with a 60-second timeout
 * ```ts
 * const options: ArchiveEraseOptions = { partitionKey: "acme", timeoutMs: 60_000 };
 * const erased = await client.archiveErase("invoice-7", options);
 * console.log(erased.flows, erased.packs, erased.node);
 * ```
 */
export interface ArchiveEraseOptions {
  /** The partition the Flow was created with. */
  readonly partitionKey?: string;
  /** Earliest finish timestamp in ms since epoch (inclusive). */
  readonly fromMs?: number;
  /** Latest finish timestamp in ms since epoch (inclusive). */
  readonly toMs?: number;
  /** Request timeout in milliseconds (default 60,000). Errors and timeouts are never silently retried. */
  readonly timeoutMs?: number;
}

/**
 * What the node still holds for an erased id: `"finished"` (marked not to be re-archived),
 * `"running"` (will be archived when it ends unless erased again), or `null` (nothing on node).
 *
 * @example Check whether a live copy is still running on the node
 * ```ts
 * const result = await client.archiveErase("invoice-7", { partitionKey: "acme" });
 * const onNode: ArchiveEraseNodeState = result.node;
 * if (onNode === "running") console.warn("a new run is still active; erase again after it ends");
 * ```
 */
export type ArchiveEraseNodeState = "finished" | "running" | null;

/**
 * Result of {@link FerricStoreClient.archiveErase}.
 *
 * @example Log how many runs and packs were rewritten
 * ```ts
 * const erased: ArchiveEraseResult = await client.archiveErase("invoice-7", { partitionKey: "acme" });
 * console.log(`erased ${erased.flows} runs from ${erased.packs} packs (node=${erased.node})`);
 * ```
 */
export interface ArchiveEraseResult {
  /** Number of archived Flow runs removed. */
  readonly flows: number;
  /** Number of archive packs rewritten or removed. */
  readonly packs: number;
  /** What the node itself still holds for this id. */
  readonly node: ArchiveEraseNodeState;
}

/** Validate `FlowPolicyOptions.archive` (`undefined` = omitted, `null` = clear, string = class name). */
export function validatePolicyArchive(value: unknown): string | null | undefined {
  if (value === undefined) return undefined;
  if (value === null) return null;
  if (typeof value !== "string" || !ARCHIVE_CLASS_PATTERN.test(value) || value === "none") {
    throw new TypeError(
      'policy archive must be null or a class name of 1 to 32 lowercase letters, digits, or hyphens (and not "none")'
    );
  }
  return value;
}

export function archiveStatusArgs(options: ArchiveStatusOptions = {}): CommandArgument[] {
  const args: CommandArgument[] = ["FLOW.ARCHIVE.STATUS"];
  if (options.objects != null) {
    if (typeof options.objects !== "boolean") {
      throw new TypeError("archiveStatus objects must be a boolean");
    }
    appendBool(args, "OBJECTS", options.objects);
  }
  return args;
}

export function archiveGetArgs(id: string, options: ArchiveGetOptions = {}): CommandArgument[] {
  assertNonEmptyString(id, "id");
  const args: CommandArgument[] = ["FLOW.ARCHIVE.GET", id];
  appendOptionalNonEmpty(args, "PARTITION", options.partitionKey, "partitionKey");
  appendTimeRange(args, options.fromMs, options.toMs);
  if (options.history != null) {
    assertNonNegativeSafeInt(options.history, "history");
    if (options.history > MAX_ARCHIVE_HISTORY_EVENTS) {
      throw new RangeError(`history exceeds maximum ${MAX_ARCHIVE_HISTORY_EVENTS}`);
    }
    args.push("HISTORY", options.history);
  }
  if (options.maxBytes != null) {
    assertNonNegativeSafeInt(options.maxBytes, "maxBytes");
    args.push("MAXBYTES", options.maxBytes);
  }
  return args;
}

export function archiveListArgs(type: string, options: ArchiveListOptions = {}): CommandArgument[] {
  assertNonEmptyString(type, "type");
  const args: CommandArgument[] = ["FLOW.ARCHIVE.LIST", type];
  appendOptionalNonEmpty(args, "PARTITION", options.partitionKey, "partitionKey");
  appendOptionalNonEmpty(args, "STATE", options.state, "state");
  appendTimeRange(args, options.fromMs, options.toMs);
  if (options.limit != null) {
    assertPositiveSafeInt(options.limit, "limit");
    if (options.limit > MAX_ARCHIVE_LIST_LIMIT) {
      throw new RangeError(`limit exceeds maximum ${MAX_ARCHIVE_LIST_LIMIT}`);
    }
    args.push("LIMIT", options.limit);
  }
  appendOptionalNonEmpty(args, "CURSOR", options.cursor, "cursor");
  return args;
}

export function archiveRestoreArgs(id: string, options: ArchiveRestoreOptions = {}): CommandArgument[] {
  assertNonEmptyString(id, "id");
  const args: CommandArgument[] = ["FLOW.ARCHIVE.RESTORE", id];
  appendOptionalNonEmpty(args, "PARTITION", options.partitionKey, "partitionKey");
  appendTimeRange(args, options.fromMs, options.toMs);
  if (options.retentionTtlMs != null) {
    assertPositiveSafeInt(options.retentionTtlMs, "retentionTtlMs");
    args.push("RETENTION_TTL_MS", options.retentionTtlMs);
  }
  return args;
}

export function archiveEraseArgs(id: string, options: ArchiveEraseOptions = {}): CommandArgument[] {
  assertNonEmptyString(id, "id");
  if (options.timeoutMs != null) assertPositiveSafeInt(options.timeoutMs, "timeoutMs");
  const args: CommandArgument[] = ["FLOW.ARCHIVE.ERASE", id];
  appendOptionalNonEmpty(args, "PARTITION", options.partitionKey, "partitionKey");
  appendTimeRange(args, options.fromMs, options.toMs);
  return args;
}

export function archiveStatusFromResp(value: unknown): ArchiveStatus {
  assertRecord(value, "FLOW.ARCHIVE.STATUS");
  const rawClasses = field(value, "classes");
  if (!Array.isArray(rawClasses)) {
    throw new TypeError("FLOW.ARCHIVE.STATUS returned invalid classes");
  }
  const classes = rawClasses.map((item, index) => parseArchiveClassStatus(item, index));
  const rawObjects = field(value, "objects");
  let objects: string[] | undefined;
  if (rawObjects != null) {
    if (!Array.isArray(rawObjects)) {
      throw new TypeError("FLOW.ARCHIVE.STATUS returned invalid objects");
    }
    objects = rawObjects.map((item, index) => requiredText(item, `FLOW.ARCHIVE.STATUS objects[${index}]`));
  }
  return {
    classes,
    configured: booleanResponse(field(value, "configured")),
    lastError: optionalNullableText(field(value, "last_error"), "FLOW.ARCHIVE.STATUS last_error"),
    lastErrorAtMs: optionalNullableInteger(field(value, "last_error_at_ms"), "FLOW.ARCHIVE.STATUS last_error_at_ms"),
    ...(objects == null ? {} : { objects })
  };
}

export function archivedFlowRecordFromResp<TPayload = unknown>(
  value: unknown,
  codec: Codec | undefined,
  context: string
): ArchivedFlowRecord<TPayload> {
  assertRecord(value, context);
  const base = flowRecordFromResp<TPayload>(value, codec);
  const rawArchive = field(value, "archive");
  assertRecord(rawArchive, `${context} archive`);
  const archiveClass = requiredText(field(rawArchive, "class"), `${context} archive.class`);
  const pack = requiredText(field(rawArchive, "pack"), `${context} archive.pack`);
  const unreadable = parseUnreadablePacks(field(rawArchive, "unreadable"), `${context} archive.unreadable`);
  const rawHistory = field(value, "history");
  if (rawHistory != null && !Array.isArray(rawHistory)) {
    throw new TypeError(`${context} history returned an unexpected response`);
  }
  return {
    ...base,
    archive: {
      archiveClass,
      class: archiveClass,
      pack,
      unreadable
    },
    ...(rawHistory == null ? {} : { history: rawHistory })
  };
}

export function archiveListPageFromResp(value: unknown): ArchiveListPage {
  assertRecord(value, "FLOW.ARCHIVE.LIST");
  const rawFlows = field(value, "flows");
  if (!Array.isArray(rawFlows)) {
    throw new TypeError("FLOW.ARCHIVE.LIST returned invalid flows");
  }
  const flows = rawFlows.map((item, index) => parseArchivedFlowSummary(item, index));
  const cursor = optionalNullableText(field(value, "cursor"), "FLOW.ARCHIVE.LIST cursor");
  const unreadable = parseUnreadablePacks(field(value, "unreadable"), "FLOW.ARCHIVE.LIST unreadable");
  return { cursor, flows, unreadable };
}

export function archiveEraseResultFromResp(value: unknown): ArchiveEraseResult {
  assertRecord(value, "FLOW.ARCHIVE.ERASE");
  const rawNode = field(value, "node");
  let node: ArchiveEraseNodeState;
  if (rawNode == null) {
    node = null;
  } else {
    const parsed = requiredText(rawNode, "FLOW.ARCHIVE.ERASE node").toLowerCase();
    if (parsed !== "finished" && parsed !== "running") {
      throw new TypeError(`FLOW.ARCHIVE.ERASE returned unexpected node state ${JSON.stringify(parsed)}`);
    }
    node = parsed;
  }
  return {
    flows: nonNegativeInteger(field(value, "flows"), "FLOW.ARCHIVE.ERASE flows"),
    node,
    packs: nonNegativeInteger(field(value, "packs"), "FLOW.ARCHIVE.ERASE packs")
  };
}

function parseArchiveClassStatus(value: unknown, index: number): ArchiveClassStatus {
  const ctx = `FLOW.ARCHIVE.STATUS classes[${index}]`;
  assertRecord(value, ctx);
  const archiveClass = requiredText(field(value, "class"), `${ctx}.class`);
  return {
    archiveClass,
    begun: nonNegativeInteger(field(value, "begun"), `${ctx}.begun`),
    bytes: nonNegativeInteger(field(value, "bytes"), `${ctx}.bytes`),
    class: archiveClass,
    finishedFromMs: optionalNullableInteger(field(value, "finished_from_ms"), `${ctx}.finished_from_ms`),
    finishedToMs: optionalNullableInteger(field(value, "finished_to_ms"), `${ctx}.finished_to_ms`),
    flows: nonNegativeInteger(field(value, "flows"), `${ctx}.flows`),
    packs: nonNegativeInteger(field(value, "packs"), `${ctx}.packs`),
    rawBytes: nonNegativeInteger(field(value, "raw_bytes"), `${ctx}.raw_bytes`),
    unreadable: nonNegativeInteger(field(value, "unreadable"), `${ctx}.unreadable`),
    waiting: nonNegativeInteger(field(value, "waiting"), `${ctx}.waiting`),
    waitingBytes: nonNegativeInteger(field(value, "waiting_bytes"), `${ctx}.waiting_bytes`),
    waitingSinceMs: optionalNullableInteger(field(value, "waiting_since_ms"), `${ctx}.waiting_since_ms`)
  };
}

function parseArchivedFlowSummary(value: unknown, index: number): ArchivedFlowSummary {
  const ctx = `FLOW.ARCHIVE.LIST flows[${index}]`;
  assertRecord(value, ctx);
  const archiveClass = requiredText(field(value, "class"), `${ctx}.class`);
  return {
    archiveClass,
    class: archiveClass,
    createdAtMs: nonNegativeInteger(field(value, "created_at_ms"), `${ctx}.created_at_ms`),
    finishedAtMs: nonNegativeInteger(field(value, "finished_at_ms"), `${ctx}.finished_at_ms`),
    id: requiredText(field(value, "id"), `${ctx}.id`),
    pack: requiredText(field(value, "pack"), `${ctx}.pack`),
    partitionKey: requiredText(field(value, "partition_key"), `${ctx}.partition_key`),
    state: requiredText(field(value, "state"), `${ctx}.state`),
    type: requiredText(field(value, "type"), `${ctx}.type`),
    version: nonNegativeInteger(field(value, "version"), `${ctx}.version`)
  };
}

function parseUnreadablePacks(value: unknown, context: string): ArchiveUnreadablePack[] {
  if (value == null) return [];
  if (!Array.isArray(value)) throw new TypeError(`${context} must be an array`);
  return value.map((item, index) => {
    const ctx = `${context}[${index}]`;
    assertRecord(item, ctx);
    return {
      pack: requiredText(field(item, "pack"), `${ctx}.pack`),
      why: requiredText(field(item, "why"), `${ctx}.why`)
    };
  });
}

function appendOptionalNonEmpty(
  args: CommandArgument[],
  token: string,
  value: string | undefined,
  label: string
): void {
  if (value == null) return;
  assertNonEmptyString(value, label);
  append(args, token, value);
}

function appendTimeRange(
  args: CommandArgument[],
  fromMs: number | undefined,
  toMs: number | undefined
): void {
  if (fromMs != null) assertNonNegativeSafeInt(fromMs, "fromMs");
  if (toMs != null) assertNonNegativeSafeInt(toMs, "toMs");
  if (fromMs != null && toMs != null && fromMs > toMs) {
    throw new RangeError("fromMs must be less than or equal to toMs");
  }
  append(args, "FROM", fromMs);
  append(args, "TO", toMs);
}

function assertNonEmptyString(value: unknown, label: string): void {
  if (typeof value !== "string" || value.length === 0) {
    throw new TypeError(`${label} must be a non-empty string`);
  }
}

function assertNonNegativeSafeInt(value: unknown, label: string): void {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`${label} must be a non-negative safe integer`);
  }
}

function assertPositiveSafeInt(value: unknown, label: string): void {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value <= 0) {
    throw new TypeError(`${label} must be a positive safe integer`);
  }
}

function assertRecord(value: unknown, context: string): void {
  if (value instanceof Map) return;
  if (
    typeof value === "object"
    && value != null
    && !Array.isArray(value)
    && !Buffer.isBuffer(value)
    && !(value instanceof Uint8Array)
  ) return;
  throw new TypeError(`${context} returned an unexpected response`);
}

function requiredText(value: unknown, context: string): string {
  if (typeof value === "string") return value;
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    return Buffer.from(value).toString("utf8");
  }
  throw new TypeError(`${context} must be text`);
}

function optionalNullableText(value: unknown, context: string): string | null {
  return value == null ? null : requiredText(value, context);
}

function nonNegativeInteger(value: unknown, context: string): number {
  let parsed: number;
  try {
    parsed = integer(value);
  } catch {
    throw new TypeError(`${context} must be a non-negative integer`);
  }
  if (parsed < 0) throw new TypeError(`${context} must be a non-negative integer`);
  return parsed;
}

function optionalNullableInteger(value: unknown, context: string): number | null {
  return value == null ? null : nonNegativeInteger(value, context);
}
