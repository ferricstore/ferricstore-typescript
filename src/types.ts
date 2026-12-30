import type { Codec } from "./codecs.js";
import {
  bytes,
  field,
  integer,
  integerReply,
  normalizeRefMeta,
  optionalString,
  setOwnValue,
  text,
  toStringKeyMap,
  type CommandArgument
} from "./internal.js";
import { payloadReference } from "./payload-reference.js";
import { toStringKeyMapPreservingValues } from "./response-map-preservation.js";
import type { ExceptionPolicy } from "./worker-types.js";
export type {
  BackoffKind,
  BackpressurePolicy,
  ExceptionPolicy,
  RetryPolicy,
  ValueConfig,
  WorkerConfig,
  WorkerProfile,
  WorkerRefillStrategy
} from "./worker-types.js";

/**
 * How long a Flow may take from its creation to its end, in milliseconds, or `"infinity"` for no
 * limit.
 *
 * @example Give up on a checkout after ten minutes
 * ```ts
 * const maxActiveMs: MaxActiveMs = 10 * 60_000;
 * await client.create("checkout-5", { type: "checkout", maxActiveMs });
 * ```
 */
export type MaxActiveMs = number | "infinity";
/**
 * A number that goes up with every claim of a Flow. The server refuses changes with an old one, so
 * a slow worker cannot overwrite the work of the one that took over.
 *
 * It is a `bigint` when it is too large for a safe JavaScript number.
 *
 * @example Compare two tokens of the same Flow
 * ```ts
 * const mine: FencingToken = job.fencingToken;
 * const now = (await client.get(job.id, { partitionKey: job.partitionKey }))?.fencingToken ?? 0;
 * if (BigInt(now) > BigInt(mine)) console.log("another worker has it");
 * ```
 */
export type FencingToken = number | bigint;

/**
 * One Flow to start for a parent. For {@link waitForChildren} and
 * {@link FerricStoreClient.spawnChildren}.
 *
 * @example One child for each size of a film
 * ```ts
 * const children: ChildSpec[] = ["480p", "720p"].map((size) => (
 *   { id: `film-7:${size}`, type: "encode", payload: { size } }
 * ));
 * ```
 */
export interface ChildSpec {
  /**
   * The child's id. Make it from the parent's id, so that a repeated step asks for the same
   * children.
   */
  id: string;
  /** What kind of work it is. Workers of this type take it. */
  type: string;
  /** The child's input, encoded by the codec. */
  payload?: unknown;
  /**
   * Its partition. The parent's by default; another one is usually refused with `CROSSSLOT`, because
   * the server keeps a family in one place.
   */
  partitionKey?: string;
  /** Named values for this child only, each encoded by the codec. */
  values?: Record<string, unknown>;
  /** Named values that point at bytes stored in the same partition: name to reference. */
  valueRefs?: Record<string, string>;
}

/**
 * One fact about a state: a text, a number, a boolean or bytes, up to 256 bytes.
 *
 * @example Two facts
 * ```ts
 * const reviewer: StateMetaValue = "team-a";
 * const urgent: StateMetaValue = true;
 * ```
 */
export type StateMetaValue = string | number | boolean | Buffer;
/**
 * Facts about one state of a Flow, by name. Each state keeps its own, so the next state does not
 * overwrite them.
 *
 * @example Note who reviewed an order
 * ```ts
 * const stateMeta: StateMeta = { reviewer: "team-a", minutes: 12 };
 * await client.transition(job.id, { ...job, fromState: "running", toState: "pack", stateMeta });
 * ```
 */
export type StateMeta = Record<string, StateMetaValue>;

/**
 * One Flow of a batch: its id, and what is different from the others.
 *
 * @example Two parcels
 * ```ts
 * const parcels: CreateItem[] = [
 *   { id: "parcel-1", payload: { weight: 2 }, partitionKey: "customer-42" },
 *   { id: "parcel-2", payload: { weight: 5 }, partitionKey: "customer-43" }
 * ];
 * await client.enqueueMany(parcels, { type: "parcel" });
 * ```
 */
export interface CreateItem {
  /** Your name for it, unique within its partition. */
  id: string;
  /** Its input, encoded by the codec. */
  payload?: unknown;
  /**
   * The group it belongs to. In one batch either all items name one or none does. Without any, the
   * batch's partition counts, else one is chosen from each id.
   */
  partitionKey?: string;
  /**
   * Facts to filter by. In one batch they must be the same for every item, so put them into the
   * options.
   */
  attributes?: Record<string, CommandArgument>;
  /** Named values for this Flow, each encoded by the codec. */
  values?: Record<string, unknown>;
  /** Named values that point at bytes stored in the same partition: name to reference. */
  valueRefs?: Record<string, string>;
  /**
   * Facts about its first state. In one batch they must be the same for every item, so put them
   * into the options.
   */
  stateMeta?: StateMeta;
}

/** @internal */
export const CLAIMED_ITEM_WIRE: unique symbol = Symbol("ferricstore.claimedItemWire");

/** @internal */
export interface ClaimedItemWire {
  id: Buffer;
  partitionKey?: Buffer | null;
  leaseToken: Buffer;
  fencingToken: FencingToken;
}

/**
 * A Flow that you hold: what you need to work on it and to finish it.
 *
 * {@link FerricStoreClient.claimJobs}, `step` and `advance` return it. It can be spread into the
 * options of `complete`, `retry`, `fail`, `release` and `transition`.
 *
 * @typeParam TPayload - The payload's type after decoding. It is not checked.
 *
 * @example Claim, work, finish
 * ```ts
 * const [email] = await client.claimJobs("email", { worker: "mailer-1", limit: 1, payload: true });
 * if (email) {
 *   await sendEmail(email.id, "Hello");
 *   await client.complete(email.id, { ...email, result: "sent" });
 * }
 * ```
 */
export interface ClaimedItem<TPayload = unknown> {
  /** The Flow's id. */
  id: string;
  /** Proof that you hold it. A new claim, `step` or `advance` gives a new one. */
  leaseToken: Buffer;
  /** The number of the claim. See {@link FencingToken}. */
  fencingToken: FencingToken;
  /** Its partition. Pass it on in every later call. */
  partitionKey?: string;
  /** What kind of work it is, when the server's answer or the claim says so. */
  type?: string;
  /** `running` as long as you hold it. */
  state: string;
  /**
   * The step it is at: the state you claimed it from, or went on to. Present when you asked for it,
   * or claimed only one state.
   */
  runState?: string;
  /** Its input, when the claim asked for it. */
  payload?: TPayload | null;
  /** Its attributes, when the claim asked for them. Text values are bytes; use `String(value)`. */
  attributes?: Record<string, unknown>;
  /** Server Unix timestamp in milliseconds when the current lease expires, when reported. */
  leaseExpiresAtMs?: number;
  /** @internal */
  [CLAIMED_ITEM_WIRE]?: ClaimedItemWire;
}

/**
 * A Flow to change together with others: its id, and its current tokens. {@link FlowRecord} and
 * {@link ClaimedItem} fit.
 *
 * @example Cancel two Flows you have read
 * ```ts
 * const waiting = await client.list("order", { partitionKey: "customer-42" });
 * const items: FencedItem[] = waiting.map(({ id, fencingToken }) => ({ id, fencingToken }));
 * await client.cancelMany("customer-42", items, { reason: "account closed" });
 * ```
 */
export interface FencedItem {
  /** The Flow's id. */
  id: string;
  /** Its current fencing token. `0` before the first claim. */
  fencingToken: FencingToken;
  /** Its lease token, when a worker holds it. */
  leaseToken?: Buffer;
  /** Its partition, when the batch does not name one. */
  partitionKey?: string;
}

/**
 * Whether an event was within its limit. From {@link FerricStoreClient.rateLimitAdd}.
 *
 * Legacy key-value type retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Tell a caller how long to wait
 * ```ts
 * const limit: RateLimitResult = await client.rateLimitAdd("api:customer-42", { windowMs: 60_000, max: 100 });
 * if (!limit.allowed) console.log(`try again in ${Math.ceil(limit.resetMs / 1000)} s`);
 * ```
 */
export interface RateLimitResult {
  /** `allowed` or `denied`. */
  status: string;
  /** How many events are in the window now. */
  count: number;
  /** How many more fit. */
  remaining: number;
  /** How long until there is room again, in milliseconds. */
  resetMs: number;
  /** Whether this event may go ahead. */
  allowed: boolean;
}

/**
 * What the server knows about one key. From {@link FerricStoreClient.keyInfo}.
 *
 * Legacy key-value type retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Is it large, and is it in memory?
 * ```ts
 * const info: KeyInfo = await client.keyInfo("cart:user-42");
 * console.log(info.valueSize, info.hotCacheStatus);
 * ```
 */
export interface KeyInfo {
  /** What is stored there, such as `string` or `hash`; `none` when the key does not exist. */
  type: string;
  /** The value's size in bytes. */
  valueSize: number;
  /** The time left in milliseconds. `-1` when it never expires, `-2` when the key does not exist. */
  ttlMs: number;
  /** Whether the value is in memory or has to be read from disk. */
  hotCacheStatus: string;
  /** Which part of the server wrote it last. */
  lastWriteShard: number;
  /** The server's answer as it came. */
  raw: Record<string, unknown>;
}

/**
 * A cached value was there, so there is nothing to compute. From
 * {@link FerricStoreClient.fetchOrCompute}.
 *
 * Legacy key-value type retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @typeParam T - The type of the cached value.
 *
 * @example Use it
 * ```ts
 * const cached = await client.fetchOrCompute<string>("page:front", { ttlMs: 60_000 });
 * const hit: FetchOrComputeHitResult<string> | undefined = cached.hit ? cached : undefined;
 * console.log(hit?.value);
 * ```
 */
export interface FetchOrComputeHitResult<T = unknown> {
  /** Always `"hit"`. */
  readonly computeMode: "hit";
  /** Always `true`. */
  readonly hit: true;
  /** Always `false`. */
  readonly shouldCompute: false;
  /** Always `"hit"`. */
  readonly status: "hit";
  /** The cached value, decoded. */
  readonly value: T | null;
}

/**
 * No value was cached, and you are the one to compute it. From
 * {@link FerricStoreClient.fetchOrCompute}.
 *
 * Others wait for you: finish with {@link FerricStoreClient.fetchOrComputeResult} or
 * {@link FerricStoreClient.fetchOrComputeError}. Legacy key-value type retained for semver
 * compatibility; not supported by `ferricstore2`.
 *
 * @example Compute and share
 * ```ts
 * const cached = await client.fetchOrCompute<string>("page:front", { ttlMs: 60_000 });
 * const task: FetchOrComputeComputeResult | undefined = cached.shouldCompute ? cached : undefined;
 * if (task) {
 *   const html = await renderProductPage("front");
 *   await client.fetchOrComputeResult("page:front", html, { ttlMs: 60_000, computeToken: task.computeToken });
 * }
 * ```
 */
export interface FetchOrComputeComputeResult {
  /** The `hint` text the caller gave, as bytes. */
  readonly computeHint: Buffer;
  /** Always `"fenced"`: only the holder of the token may store the result. */
  readonly computeMode: "fenced";
  /** Proof that you compute it. Give it back with the result or the error. */
  readonly computeToken: Buffer;
  /** Always `false`. */
  readonly hit: false;
  /** Always `true`. */
  readonly shouldCompute: true;
  /** Always `"compute"`. */
  readonly status: "compute";
}

/**
 * Another name for {@link FetchOrComputeComputeResult}, kept for older programs.
 *
 * @example The same thing
 * ```ts
 * const cached = await client.fetchOrCompute<string>("page:front", { ttlMs: 60_000 });
 * const task: FetchOrComputeFencedResult | undefined = cached.shouldCompute ? cached : undefined;
 * ```
 */
export type FetchOrComputeFencedResult = FetchOrComputeComputeResult;
/**
 * A cached value, or the task to compute it. `hit` tells which. From
 * {@link FerricStoreClient.fetchOrCompute}.
 *
 * Legacy key-value type retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @typeParam T - The type of the cached value.
 *
 * @example Both cases
 * ```ts
 * const cached: FetchOrComputeResult<string> = await client.fetchOrCompute<string>("page:front", { ttlMs: 60_000 });
 * console.log(cached.hit ? cached.value : "has to be computed");
 * ```
 */
export type FetchOrComputeResult<T = unknown> = FetchOrComputeHitResult<T> | FetchOrComputeComputeResult;

/**
 * The error of a Flow that took longer than its `maxActiveMs`. Read it from
 * {@link FlowRecord.error}.
 *
 * @example Tell a timeout from other failures
 * ```ts
 * const checkout = await client.get("checkout-5", { payload: true });
 * if (checkout?.failureReason === "max_active_ms") {
 *   const { maxActiveMs } = checkout.error as FlowMaxActiveFailure;
 *   console.log(`given up after ${maxActiveMs / 60_000} minutes`);
 * }
 * ```
 */
export interface FlowMaxActiveFailure {
  /** The limit it ran into, in milliseconds. */
  readonly maxActiveMs: number;
  /** Always `max_active_ms`. */
  readonly reason: "max_active_ms";
}

/**
 * A Flow as the server keeps it: where it is, who holds it, and what is stored with it.
 *
 * @typeParam TPayload - The payload's type after decoding. It is not checked.
 *
 * @example Follow an order
 * ```ts
 * const order: FlowRecord | undefined = await client.get("order-1001", { payload: true });
 * if (order?.state === "running") console.log("a worker is at", order.runState);
 * else console.log("it is", order?.state, order?.result);
 * ```
 */
export interface FlowRecord<TPayload = unknown> {
  /** The Flow's id. */
  id: string;
  /** What kind of work it is. */
  type: string;
  /**
   * Where it is now. `running` while a worker holds it; `completed`, `failed` and `cancelled` are
   * the ends.
   */
  state: string;
  /** Its partition. One that begins with `__flow_auto__:` was chosen from the id. */
  partitionKey: string;
  /** While it runs: the state it was claimed from. */
  runState?: string;
  /** Its input, when the read asked for it. */
  payload?: TPayload | null;
  /**
   * The payload's reference, read with `valueMGet()`. Reads report it beside
   * a payload too large to return inline.
   */
  payloadRef?: string;
  /** The payload's size in bytes, when the read reported it. */
  payloadSize?: number;
  /**
   * True when the payload exceeded the read's inline limit (64 KiB, or the
   * read's `payloadMaxBytes`) and the record carries `payloadRef` instead.
   * Claims and `startAndClaim()` fill such payloads themselves unless the
   * caller set `payloadMaxBytes`.
   */
  payloadOmitted?: boolean;
  /** Proof of the current claim. Empty when nobody holds the Flow. */
  leaseToken: Buffer;
  /** The number of the last claim. See {@link FencingToken}. */
  fencingToken: FencingToken;
  /** Goes up by one with every change. */
  version: number;
  /** The Flow it came from, when that was noted or when it is a child. */
  parentFlowId?: string;
  /** The first Flow of its family. Its own id when it has no parent. */
  rootFlowId?: string;
  /** Your own id for it, when it was made with one. */
  correlationId?: string;
  /** How long it may take in all, in milliseconds, when there is a limit. */
  maxActiveMs?: number;
  /** How often workers handed the Flow back since it last moved on, when they did. */
  releases?: number;
  /** A terminal Flow's decoded result, when the read returned it (for example `get(id, { full: true })`). */
  result?: unknown;
  /**
   * What went wrong, after `fail` or the last retry, or the reason of a cancellation. Present when
   * the read asked for the payload.
   */
  error?: unknown;
  /** The server's own reason for ending it, such as `max_active_ms`. */
  failureReason?: string;
  /** The references of its named values, by name. */
  valueRefs?: Record<string, unknown>;
  /** The named values the read asked for, decoded. */
  values?: Record<string, unknown>;
  /** The sizes of named values in bytes, by name. */
  valueSizes?: Record<string, unknown>;
  /** The named values that were left out because they are too large. */
  valueOmitted?: Record<string, unknown>;
  /** The names the read asked for that the Flow does not have. */
  valueMissing?: Record<string, unknown>;
  /** Its attributes. Text values are bytes; use `String(value)`. */
  attributes?: Record<string, unknown>;
  /** Facts about its states: state to name to value. Text values are bytes. */
  stateMeta?: Record<string, unknown>;
  /** The state fact that the type's policy indexes, when there is one. */
  indexedStateMeta?: string;
  /** Server Unix timestamp in milliseconds when the current lease expires, when reported. */
  leaseExpiresAtMs?: number;
  /** The server's answer as it came, for fields the SDK does not know. */
  raw?: unknown;
}

export { fetchOrComputeResultFromResp, keyInfoFromResp, rateLimitResultFromResp } from "./native-kv-responses.js";

export function normalizeExceptionPolicy(value: ExceptionPolicy | undefined): ExceptionPolicy {
  if (value == null) {
    return "retry";
  }
  if (value === "retry" || value === "fail" || value === "raise") {
    return value;
  }
  throw new Error("exceptionPolicy must be 'retry', 'fail', or 'raise'");
}

export function claimedItemFromResp<TPayload = unknown>(
  value: unknown,
  codec?: Codec,
  context: { readonly type?: string } = {}
): ClaimedItem<TPayload> {
  if (Array.isArray(value)) {
    const tuple = value as unknown[];
    if (tuple.length < 4 || tuple.length > 6) {
      throw new TypeError("compact claim returned an unexpected response");
    }
    const id = requiredBytes(tuple[0], "compact claim id");
    const partition = tuple[1] == null ? null : requiredBytes(tuple[1], "compact claim partition");
    const leaseToken = requiredBytes(tuple[2], "compact claim lease token");
    const fencingToken = requiredFencingToken(tuple[3], "compact claim fencing token");
    const legacyAttributes = toStringKeyMapPreservingValues(tuple[4]);
    const rawAttributes = tuple[5] ?? legacyAttributes;
    const attributes = rawAttributes == null ? undefined : toStringKeyMapPreservingValues(rawAttributes);
    if (rawAttributes != null && attributes == null) {
      throw new TypeError("compact claim attributes returned an unexpected response");
    }
    const item: ClaimedItem<TPayload> = {
      id: text(id),
      partitionKey: optionalString(partition),
      leaseToken,
      fencingToken,
      runState: legacyAttributes == null ? optionalResponseString(tuple[4], "compact claim run state") : undefined,
      ...(attributes == null ? {} : { attributes }),
      ...(context.type == null ? {} : { type: context.type }),
      state: "running"
    };
    Object.defineProperty(item, CLAIMED_ITEM_WIRE, {
      enumerable: false,
      value: { id, partitionKey: partition, leaseToken, fencingToken }
    });
    return item;
  }

  assertResponseRecord(value, "FLOW claim");
  const payload = field(value, "payload");
  const leaseExpiresAtMs = optionalLeaseExpiresAtMs(
    field(value, "lease_expires_at_ms") ?? field(value, "lease_deadline_ms"),
    "FLOW claim lease_deadline_ms"
  );
  return {
    id: requiredTextField(value, "id", "FLOW claim"),
    leaseToken: requiredBytes(field(value, "lease_token"), "FLOW claim lease_token"),
    fencingToken: requiredFencingToken(field(value, "fencing_token"), "FLOW claim fencing_token"),
    partitionKey: optionalResponseString(field(value, "partition_key"), "FLOW claim partition_key"),
    type: requiredTextField(value, "type", "FLOW claim"),
    state: requiredTextField(value, "state", "FLOW claim"),
    runState: optionalResponseString(field(value, "run_state"), "FLOW claim run_state"),
    attributes: optionalMapField(value, "attributes", "FLOW claim", true),
    ...(leaseExpiresAtMs == null ? {} : { leaseExpiresAtMs }),
    payload: payload == null ? undefined : (decodePayload(codec, payload) as TPayload | null)
  };
}

export function flowRecordFromResp<TPayload = unknown>(
  value: unknown,
  codec?: Codec
): FlowRecord<TPayload> {
  assertResponseRecord(value, "FLOW record");
  const payload = field(value, "payload");
  const values = decodeValues(field(value, "values"), codec, "FLOW record values");
  const maxActiveMs = optionalPositiveResponseInteger(
    field(value, "max_active_ms"),
    "FLOW record max_active_ms"
  );
  const releases = field(value, "releases");
  const result = field(value, "result");
  const rawError = field(value, "error");
  const error = flowError(rawError, codec);
  const failureReason = optionalResponseString(field(rawError, "reason"), "FLOW record error reason");
  const leaseExpiresAtMs = optionalLeaseExpiresAtMs(
    field(value, "lease_expires_at_ms") ?? field(value, "lease_deadline_ms"),
    "FLOW record lease_deadline_ms"
  );

  return {
    id: requiredTextField(value, "id", "FLOW record"),
    type: requiredTextField(value, "type", "FLOW record"),
    state: requiredTextField(value, "state", "FLOW record"),
    partitionKey: optionalResponseString(field(value, "partition_key"), "FLOW record partition_key") ?? "",
    runState: optionalResponseString(field(value, "run_state"), "FLOW record run_state"),
    payload: payload == null ? undefined : (decodePayload(codec, payload) as TPayload | null),
    ...payloadReference(value),
    leaseToken: optionalResponseBytes(field(value, "lease_token"), "FLOW record lease_token"),
    fencingToken: optionalFencingToken(field(value, "fencing_token"), "FLOW record fencing_token"),
    version: optionalResponseInteger(field(value, "version"), "FLOW record version"),
    parentFlowId: optionalResponseString(field(value, "parent_flow_id"), "FLOW record parent_flow_id"),
    rootFlowId: optionalResponseString(field(value, "root_flow_id"), "FLOW record root_flow_id"),
    correlationId: optionalResponseString(field(value, "correlation_id"), "FLOW record correlation_id"),
    ...(maxActiveMs == null ? {} : { maxActiveMs }),
    ...(releases == null ? {} : { releases: optionalResponseInteger(releases, "FLOW record releases") }),
    ...(result == null ? {} : { result: decodePayload(codec, result) }),
    ...(error == null ? {} : { error }),
    ...(failureReason == null ? {} : { failureReason }),
    valueRefs: optionalMapField(value, "value_refs", "FLOW record"),
    values,
    valueSizes: optionalMapField(value, "value_sizes", "FLOW record"),
    valueOmitted: optionalMapField(value, "value_omitted", "FLOW record"),
    valueMissing: optionalMapField(value, "value_missing", "FLOW record"),
    attributes: optionalMapField(value, "attributes", "FLOW record", true),
    stateMeta: optionalMapField(value, "state_meta", "FLOW record", true),
    indexedStateMeta: optionalResponseString(field(value, "indexed_state_meta"), "FLOW record indexed_state_meta"),
    ...(leaseExpiresAtMs == null ? {} : { leaseExpiresAtMs }),
    raw: value
  };
}

function flowError(value: unknown, codec: Codec | undefined): unknown {
  if (value == null) return undefined;
  const reason = optionalResponseString(field(value, "reason"), "FLOW record error reason");
  if (reason === "max_active_ms") {
    const maxActiveMs = optionalPositiveResponseInteger(
      field(value, "max_active_ms"),
      "FLOW record error max_active_ms"
    );
    if (maxActiveMs == null) {
      throw new TypeError("FLOW record error max_active_ms returned an unexpected response");
    }
    return { maxActiveMs, reason } satisfies FlowMaxActiveFailure;
  }
  return decodePayload(codec, value);
}

function decodePayload(codec: Codec | undefined, value: unknown): unknown {
  if (value == null) {
    return null;
  }
  if (Buffer.isBuffer(value)) {
    return codec?.decode(value) ?? value;
  }
  if (value instanceof Uint8Array) {
    const buffer = Buffer.from(value);
    return codec?.decode(buffer) ?? buffer;
  }
  if (typeof value === "string" && codec != null) {
    return codec.decode(Buffer.from(value));
  }
  return normalizeRefMeta(value);
}

function decodeValues(
  value: unknown,
  codec: Codec | undefined,
  context: string
): Record<string, unknown> | undefined {
  if (value == null) {
    return undefined;
  }
  const map = toStringKeyMapPreservingValues(value);
  if (map == null) {
    throw new TypeError(`${context} returned an unexpected response`);
  }

  const decoded: Record<string, unknown> = {};
  for (const [key, item] of Object.entries(map)) {
    setOwnValue(decoded, key, decodePayload(codec, item));
  }
  return decoded;
}

function optionalMapField(
  value: unknown,
  key: string,
  context: string,
  preserveValues = false
): Record<string, unknown> | undefined {
  const item = field(value, key);
  if (item == null) {
    return undefined;
  }
  const map = preserveValues ? toStringKeyMapPreservingValues(item) : toStringKeyMap(item);
  if (map == null) {
    throw new TypeError(`${context} ${key} returned an unexpected response`);
  }
  return map;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== "object" || value == null || Buffer.isBuffer(value) || value instanceof Uint8Array || Array.isArray(value)) {
    return false;
  }
  const prototype: unknown = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function assertResponseRecord(value: unknown, context: string): asserts value is Map<unknown, unknown> | Record<string, unknown> {
  if (!(value instanceof Map) && !isPlainObject(value)) {
    throw new TypeError(`${context} returned an unexpected response`);
  }
}

function requiredTextField(value: unknown, key: string, context: string): string {
  const item = field(value, key);
  if (typeof item !== "string" && !Buffer.isBuffer(item) && !(item instanceof Uint8Array)) {
    throw new TypeError(`${context} is missing required ${key}`);
  }
  const result = text(item);
  if (result.length === 0) {
    throw new TypeError(`${context} is missing required ${key}`);
  }
  return result;
}

function requiredBytes(value: unknown, context: string): Buffer {
  if (typeof value !== "string" && !Buffer.isBuffer(value) && !(value instanceof Uint8Array)) {
    throw new TypeError(`${context} returned an unexpected response`);
  }
  const result = bytes(value);
  if (result.byteLength === 0) {
    throw new TypeError(`${context} returned an unexpected response`);
  }
  return result;
}

function requiredInteger(value: unknown, context: string): number {
  if (value == null || value === "") {
    throw new TypeError(`${context} returned an unexpected response`);
  }
  return integer(value);
}

function requiredFencingToken(value: unknown, context: string): FencingToken {
  if (value == null || value === "") {
    throw new TypeError(`${context} returned an unexpected response`);
  }
  return integerReply(value);
}

function optionalResponseString(value: unknown, context: string): string | undefined {
  if (
    value == null ||
    value === "" ||
    ((Buffer.isBuffer(value) || value instanceof Uint8Array) && value.byteLength === 0)
  ) {
    return undefined;
  }
  if (typeof value !== "string" && !Buffer.isBuffer(value) && !(value instanceof Uint8Array)) {
    throw new TypeError(`${context} returned an unexpected response`);
  }
  return text(value);
}

function responseBytes(value: unknown, context: string): Buffer {
  if (typeof value !== "string" && !Buffer.isBuffer(value) && !(value instanceof Uint8Array)) {
    throw new TypeError(`${context} returned an unexpected response`);
  }
  return bytes(value);
}

function optionalResponseBytes(value: unknown, context: string): Buffer {
  return value == null ? Buffer.alloc(0) : responseBytes(value, context);
}

function optionalResponseInteger(value: unknown, context: string): number {
  return value == null ? 0 : requiredInteger(value, context);
}

function optionalFencingToken(value: unknown, context: string): FencingToken {
  return value == null ? 0 : requiredFencingToken(value, context);
}

function optionalPositiveResponseInteger(value: unknown, context: string): number | undefined {
  if (value == null) return undefined;
  const result = requiredInteger(value, context);
  if (result <= 0) {
    throw new TypeError(`${context} returned an unexpected response`);
  }
  return result;
}

function optionalLeaseExpiresAtMs(value: unknown, context: string): number | undefined {
  if (value == null || value === "") return undefined;
  const result = requiredInteger(value, context);
  return result > 0 ? result : undefined;
}
