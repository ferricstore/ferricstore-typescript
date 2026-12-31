import { Buffer } from "node:buffer";
import { booleanResponse, field, integer, type CommandArgument } from "./internal.js";
import { snapshotOwnStringArray } from "./string-array-snapshot.js";

/** Maximum UTF-8 byte length of a pool, worker, or partition name in worker heartbeats. */
export const MAX_WORKER_NAME_BYTES = 256;
/** Maximum candidate partitions a worker may advertise in `FLOW.WORKER_HEARTBEAT`. */
export const MAX_WORKER_HEARTBEAT_PARTITIONS = 1_024;
/** Shortest allowed `ttlMs` on `FLOW.WORKER_HEARTBEAT` (1 second). */
export const MIN_WORKER_HEARTBEAT_TTL_MS = 1_000;
/** Longest allowed `ttlMs` on `FLOW.WORKER_HEARTBEAT` (10 minutes). */
export const MAX_WORKER_HEARTBEAT_TTL_MS = 600_000;
/** Default `ttlMs` when omitted on `FLOW.WORKER_HEARTBEAT` (30 seconds). */
export const DEFAULT_WORKER_HEARTBEAT_TTL_MS = 30_000;
/** Maximum `limit` on `FLOW.WORKERS`. */
export const MAX_LIST_WORKERS_LIMIT = 1_000;

/**
 * Options for {@link FerricStoreClient.workerHeartbeat} (`FLOW.WORKER_HEARTBEAT`, ADR-067).
 *
 * @example Advertise four partitions for a GPU worker
 * ```ts
 * const options: WorkerHeartbeatOptions = {
 *   pool: "render",
 *   worker: "gpu-1",
 *   partitionKeys: ["anime", "photo", "comic", "sketch"],
 *   ttlMs: 30_000
 * };
 * const reply = await client.workerHeartbeat(options);
 * console.log(reply.assignedPartitions);
 * ```
 */
export interface WorkerHeartbeatOptions {
  /** The pool shared by cooperating workers, 1 to 256 UTF-8 bytes. */
  readonly pool: string;
  /** This worker's unique name within the pool, 1 to 256 UTF-8 bytes. */
  readonly worker: string;
  /** Candidate partitions this worker can serve, 1 to 1,024 names of 1 to 256 UTF-8 bytes each. */
  readonly partitionKeys: readonly string[];
  /** How long this worker counts as live without another heartbeat, 1,000 to 600,000 ms (default 30,000). */
  readonly ttlMs?: number;
}

/**
 * Answer from {@link FerricStoreClient.workerHeartbeat}: which partitions this worker should prefer
 * and the current state of the pool.
 *
 * @example Adopt the assignment once the node has finished settling
 * ```ts
 * const reply: WorkerHeartbeatResult = await client.workerHeartbeat({
 *   pool: "render",
 *   worker: "gpu-1",
 *   partitionKeys: ["anime", "photo"]
 * });
 * if (!reply.settling) console.log("prefer", reply.assignedPartitions, "of", reply.workers, "workers");
 * ```
 */
export interface WorkerHeartbeatResult {
  /** Partitions currently assigned to this worker, in the order they appeared in `partitionKeys`. */
  readonly assignedPartitions: readonly string[];
  /** Pool revision number; changes whenever workers join, leave, expire, or change partitions. */
  readonly epoch: number;
  /** `true` right after a node starts or becomes leader while workers are still checking in. */
  readonly settling: boolean;
  /** Number of live workers currently known in the pool. */
  readonly workers: number;
}

/**
 * Options for {@link FerricStoreClient.workerLeave} (`FLOW.WORKER_LEAVE`, ADR-067).
 *
 * @example Announce a clean shutdown so peers take over warm partitions immediately
 * ```ts
 * const options: WorkerLeaveOptions = { pool: "render", worker: "gpu-1" };
 * await client.workerLeave(options);
 * ```
 */
export interface WorkerLeaveOptions {
  /** The pool the worker belonged to, 1 to 256 UTF-8 bytes. */
  readonly pool: string;
  /** The worker's name in the pool, 1 to 256 UTF-8 bytes. */
  readonly worker: string;
}

/**
 * Options for {@link FerricStoreClient.listWorkers} (`FLOW.WORKERS`, ADR-067).
 *
 * @example Inspect up to 50 live workers in a pool
 * ```ts
 * const options: ListWorkersOptions = { pool: "render", limit: 50 };
 * const pool = await client.listWorkers(options);
 * console.log(pool.count, pool.workers.length);
 * ```
 */
export interface ListWorkersOptions {
  /** The pool to inspect, 1 to 256 UTF-8 bytes. */
  readonly pool: string;
  /** Maximum live workers to return, 1 to 1,000 (default 100). */
  readonly limit?: number;
}

/**
 * One live worker entry returned by {@link FerricStoreClient.listWorkers}.
 *
 * @example Print each worker's remaining TTL and partition share
 * ```ts
 * const pool = await client.listWorkers({ pool: "render" });
 * const each: readonly LiveWorkerInfo[] = pool.workers;
 * for (const item of each) console.log(item.worker, item.assigned, item.expiresInMs);
 * ```
 */
export interface LiveWorkerInfo {
  /** The worker's name in the pool. */
  readonly worker: string;
  /** Milliseconds remaining until this worker's heartbeat expires. */
  readonly expiresInMs: number;
  /** Number of partitions currently assigned to this worker. */
  readonly assigned: number;
}

/**
 * Live membership snapshot of a worker pool returned by {@link FerricStoreClient.listWorkers}.
 *
 * @example Check whether a pool is still settling after failover
 * ```ts
 * const list: WorkerPoolList = await client.listWorkers({ pool: "render" });
 * console.log(list.count, list.epoch, list.settling, list.workers.length);
 * ```
 */
export interface WorkerPoolList {
  /** Total number of live workers in the pool (may exceed `workers.length` when capped by `limit`). */
  readonly count: number;
  /** Current pool epoch; `0` when the pool is empty. */
  readonly epoch: number;
  /** `true` while the node is still settling after startup or leader election. */
  readonly settling: boolean;
  /** Live workers in the pool, ordered by worker name. */
  readonly workers: readonly LiveWorkerInfo[];
}

/**
 * Opt-in worker pool configuration for {@link WorkerConfig.workerPool} and
 * {@link OpenFlowPushOptions.workerPool} (`ferricstore2 0.2.18` or newer).
 *
 * When enabled, the worker sends an initial `FLOW.WORKER_HEARTBEAT` on start, repeats it every
 * `ttlMs / 3`, feeds its assigned partitions into `PREFER_PARTITIONS` (sliced to fit the claim
 * preference budget), and sends `FLOW.WORKER_LEAVE` on clean stop after releasing held Flows.
 * Cannot be combined with explicit `preferPartitions`.
 *
 * @example Coordinate warm partitions across a fleet of GPU workers
 * ```ts
 * const workerPool: WorkerPoolOptions = {
 *   pool: "render",
 *   partitionKeys: ["anime", "photo", "comic", "sketch"],
 *   ttlMs: 30_000
 * };
 * const worker = queue.worker({ partitionKey: "ANY", workerPool });
 * ```
 */
export interface WorkerPoolOptions {
  /** Pool name shared by cooperating workers, 1 to 256 UTF-8 bytes. */
  readonly pool: string;
  /** Candidate partitions this worker can serve, 1 to 1,024 names of 1 to 256 UTF-8 bytes each. */
  readonly partitionKeys: readonly string[];
  /** Heartbeat TTL in milliseconds, 1,000 to 600,000 (default 30,000). */
  readonly ttlMs?: number;
  /** Optional worker identity for pool heartbeats, 1 to 256 UTF-8 bytes. Defaults to a unique per-worker name. */
  readonly worker?: string;
}

export function validateBoundedName(value: unknown, label: string): string {
  if (typeof value !== "string") {
    throw new TypeError(`${label} must be a non-empty string`);
  }
  const byteLength = Buffer.byteLength(value, "utf8");
  if (byteLength < 1 || byteLength > MAX_WORKER_NAME_BYTES) {
    throw new RangeError(`${label} must be 1 to ${MAX_WORKER_NAME_BYTES} UTF-8 bytes`);
  }
  return value;
}

export function validateWorkerPartitionKeys(value: unknown, label = "partitionKeys"): readonly string[] {
  if (!Array.isArray(value)) {
    throw new TypeError(`${label} must be a non-empty array of strings`);
  }
  const snapshot = snapshotOwnStringArray(value as readonly string[], label);
  if (snapshot.length < 1 || snapshot.length > MAX_WORKER_HEARTBEAT_PARTITIONS) {
    throw new RangeError(
      `${label} must contain 1 to ${MAX_WORKER_HEARTBEAT_PARTITIONS} partition names`
    );
  }
  for (const name of snapshot) {
    const byteLength = Buffer.byteLength(name, "utf8");
    if (byteLength < 1 || byteLength > MAX_WORKER_NAME_BYTES) {
      throw new RangeError(
        `${label} entries must each be 1 to ${MAX_WORKER_NAME_BYTES} UTF-8 bytes`
      );
    }
  }
  return snapshot;
}

export function validateWorkerHeartbeatTtlMs(value: unknown): number | undefined {
  if (value == null) return undefined;
  if (typeof value !== "number" || !Number.isSafeInteger(value)) {
    throw new TypeError(
      `ttlMs must be a safe integer between ${MIN_WORKER_HEARTBEAT_TTL_MS} and ${MAX_WORKER_HEARTBEAT_TTL_MS}`
    );
  }
  if (value < MIN_WORKER_HEARTBEAT_TTL_MS || value > MAX_WORKER_HEARTBEAT_TTL_MS) {
    throw new RangeError(
      `ttlMs must be between ${MIN_WORKER_HEARTBEAT_TTL_MS} and ${MAX_WORKER_HEARTBEAT_TTL_MS}`
    );
  }
  return value;
}

export function validateListWorkersLimit(value: unknown): number | undefined {
  if (value == null) return undefined;
  if (typeof value !== "number" || !Number.isSafeInteger(value)) {
    throw new TypeError(`limit must be a safe integer between 1 and ${MAX_LIST_WORKERS_LIMIT}`);
  }
  if (value < 1 || value > MAX_LIST_WORKERS_LIMIT) {
    throw new RangeError(`limit must be between 1 and ${MAX_LIST_WORKERS_LIMIT}`);
  }
  return value;
}

/** Validate and freeze a `WorkerPoolOptions` snapshot. */
export function snapshotWorkerPoolOptions(options: WorkerPoolOptions): WorkerPoolOptions {
  if (typeof options !== "object" || options == null || Array.isArray(options)) {
    throw new TypeError("workerPool must be an options object");
  }
  const pool = validateBoundedName(options.pool, "workerPool.pool");
  const partitionKeys = validateWorkerPartitionKeys(options.partitionKeys, "workerPool.partitionKeys");
  const ttlMs = validateWorkerHeartbeatTtlMs(options.ttlMs);
  const worker = options.worker == null ? undefined : validateBoundedName(options.worker, "workerPool.worker");
  return Object.freeze({
    partitionKeys,
    pool,
    ...(ttlMs == null ? {} : { ttlMs }),
    ...(worker == null ? {} : { worker })
  });
}

export function workerHeartbeatArgs(options: WorkerHeartbeatOptions): CommandArgument[] {
  const pool = validateBoundedName(options.pool, "pool");
  const worker = validateBoundedName(options.worker, "worker");
  const partitionKeys = validateWorkerPartitionKeys(options.partitionKeys, "partitionKeys");
  const ttlMs = validateWorkerHeartbeatTtlMs(options.ttlMs);
  const args: CommandArgument[] = ["FLOW.WORKER_HEARTBEAT", pool, worker];
  if (ttlMs != null) args.push("TTL", ttlMs);
  args.push("PARTITIONS", partitionKeys.length, ...partitionKeys);
  return args;
}

export function workerLeaveArgs(options: WorkerLeaveOptions): CommandArgument[] {
  const pool = validateBoundedName(options.pool, "pool");
  const worker = validateBoundedName(options.worker, "worker");
  return ["FLOW.WORKER_LEAVE", pool, worker];
}

export function listWorkersArgs(options: ListWorkersOptions): CommandArgument[] {
  const pool = validateBoundedName(options.pool, "pool");
  const limit = validateListWorkersLimit(options.limit);
  const args: CommandArgument[] = ["FLOW.WORKERS", pool];
  if (limit != null) args.push("LIMIT", limit);
  return args;
}

export function workerHeartbeatResultFromResp(value: unknown): WorkerHeartbeatResult {
  assertRecord(value, "FLOW.WORKER_HEARTBEAT");
  const rawPartitions = field(value, "assigned_partitions");
  if (!Array.isArray(rawPartitions)) {
    throw new TypeError("FLOW.WORKER_HEARTBEAT returned invalid assigned_partitions");
  }
  const assignedPartitions = new Array<string>(rawPartitions.length);
  for (let index = 0; index < rawPartitions.length; index += 1) {
    if (!Object.hasOwn(rawPartitions, index)) {
      throw new TypeError("FLOW.WORKER_HEARTBEAT assigned_partitions must be dense");
    }
    assignedPartitions[index] = requiredText(rawPartitions[index], `assigned_partitions[${index}]`);
  }
  return {
    assignedPartitions,
    epoch: nonNegativeInteger(field(value, "epoch"), "FLOW.WORKER_HEARTBEAT epoch"),
    settling: booleanResponse(field(value, "settling")),
    workers: nonNegativeInteger(field(value, "workers"), "FLOW.WORKER_HEARTBEAT workers")
  };
}

export function workerPoolListFromResp(value: unknown): WorkerPoolList {
  assertRecord(value, "FLOW.WORKERS");
  const rawWorkers = field(value, "workers");
  if (!Array.isArray(rawWorkers)) {
    throw new TypeError("FLOW.WORKERS returned invalid workers list");
  }
  const workers = new Array<LiveWorkerInfo>(rawWorkers.length);
  for (let index = 0; index < rawWorkers.length; index += 1) {
    if (!Object.hasOwn(rawWorkers, index)) {
      throw new TypeError("FLOW.WORKERS workers list must be dense");
    }
    const item: unknown = rawWorkers[index];
    assertRecord(item, `FLOW.WORKERS workers[${index}]`);
    workers[index] = {
      assigned: nonNegativeInteger(field(item, "assigned"), `FLOW.WORKERS workers[${index}].assigned`),
      expiresInMs: nonNegativeInteger(field(item, "expires_in_ms"), `FLOW.WORKERS workers[${index}].expires_in_ms`),
      worker: requiredText(field(item, "worker"), `FLOW.WORKERS workers[${index}].worker`)
    };
  }
  return {
    count: nonNegativeInteger(field(value, "count"), "FLOW.WORKERS count"),
    epoch: nonNegativeInteger(field(value, "epoch"), "FLOW.WORKERS epoch"),
    settling: booleanResponse(field(value, "settling")),
    workers
  };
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
