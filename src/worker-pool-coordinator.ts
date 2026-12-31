import { Buffer } from "node:buffer";
import { randomBytes } from "node:crypto";
import { setLongTimeout, type CommandArgument, type LongTimer } from "./internal.js";
import { mapUnsupportedV0218Error } from "./native-feature-gates.js";
import { setCommandTimeoutOverride } from "./server-response-timeout.js";
import {
  DEFAULT_WORKER_HEARTBEAT_TTL_MS,
  MAX_WORKER_NAME_BYTES,
  snapshotWorkerPoolOptions,
  workerHeartbeatArgs,
  workerHeartbeatResultFromResp,
  workerLeaveArgs,
  type WorkerHeartbeatResult,
  type WorkerPoolOptions
} from "./worker-heartbeat.js";

const LEAVE_TIMEOUT_MS = 2_000;
const MIN_HEARTBEAT_INTERVAL_MS = 100;
const RANDOM_WORKER_SUFFIX_BYTES = 8;

/** @internal Minimal command-sending target needed by {@link WorkerPoolCoordinator}. */
export interface WorkerPoolCommandTarget {
  commandArgs?(args: readonly CommandArgument[]): Promise<unknown>;
  executeCommandArgs?(args: readonly CommandArgument[]): Promise<unknown>;
  executeCommand?(...args: CommandArgument[]): Promise<unknown>;
}

/** @internal Options for {@link WorkerPoolCoordinator}. */
export interface WorkerPoolCoordinatorOptions {
  readonly poolOptions: WorkerPoolOptions;
  /** Default worker identity used when `poolOptions.worker` is omitted. */
  readonly workerName: string;
  readonly onWarning?: (message: string, error: unknown) => void;
  readonly onAssignedChanged?: (assignedPartitions: readonly string[]) => void;
  readonly onHeartbeatAdopted?: (assignedPartitions: readonly string[]) => void;
  readonly leaveTimeoutMs?: number;
}

/**
 * Generate a fresh unique worker name per worker instance, truncated at valid UTF-8 code-point
 * boundaries so the total length is always 1 to {@link MAX_WORKER_NAME_BYTES} (256) UTF-8 bytes.
 */
export function uniqueWorkerInstanceName(prefix: string): string {
  const suffix = randomBytes(RANDOM_WORKER_SUFFIX_BYTES).toString("hex");
  const base = prefix.length > 0 ? prefix : "worker";
  const maxPrefixBytes = MAX_WORKER_NAME_BYTES - suffix.length - 1;
  const truncated = truncateUtf8Bytes(base, maxPrefixBytes);
  return truncated.length > 0 ? `${truncated}-${suffix}` : suffix;
}

function truncateUtf8Bytes(text: string, maxBytes: number): string {
  if (maxBytes <= 0) return "";
  if (Buffer.byteLength(text, "utf8") <= maxBytes) return text;
  let used = 0;
  let end = 0;
  for (const char of text) {
    const charBytes = Buffer.byteLength(char, "utf8");
    if (used + charBytes > maxBytes) break;
    used += charBytes;
    end += char.length;
  }
  return text.slice(0, end);
}

/**
 * @internal
 *
 * Manages opt-in `FLOW.WORKER_HEARTBEAT` / `FLOW.WORKER_LEAVE` coordination for a single worker or
 * push subscription (ADR-067).
 */
export class WorkerPoolCoordinator {
  readonly pool: string;
  readonly worker: string;
  readonly partitionKeys: readonly string[];
  readonly ttlMs: number;
  private readonly target: WorkerPoolCommandTarget;
  private readonly onWarning?: (message: string, error: unknown) => void;
  private readonly onAssignedChanged?: (assignedPartitions: readonly string[]) => void;
  private readonly onHeartbeatAdopted?: (assignedPartitions: readonly string[]) => void;
  private readonly leaveTimeoutMs: number;
  private assigned: readonly string[] | undefined;
  private timer?: LongTimer;
  private running = false;
  private initialized = false;
  private inFlight = false;
  private leavePromise?: Promise<void>;

  constructor(target: WorkerPoolCommandTarget, options: WorkerPoolCoordinatorOptions) {
    const validated = snapshotWorkerPoolOptions(options.poolOptions);
    this.target = target;
    this.pool = validated.pool;
    this.worker = validated.worker ?? uniqueWorkerInstanceName(options.workerName);
    this.partitionKeys = validated.partitionKeys;
    this.ttlMs = validated.ttlMs ?? DEFAULT_WORKER_HEARTBEAT_TTL_MS;
    this.onWarning = options.onWarning;
    this.onAssignedChanged = options.onAssignedChanged;
    this.onHeartbeatAdopted = options.onHeartbeatAdopted;
    this.leaveTimeoutMs = options.leaveTimeoutMs ?? LEAVE_TIMEOUT_MS;
  }

  /** Latest assigned partitions adopted by this worker (empty array if none yet). */
  get assignedPartitions(): readonly string[] {
    return this.assigned ?? [];
  }

  /**
   * Perform the initial heartbeat (failing fast on older servers or invalid config) and start
   * periodic heartbeats every `ttlMs / 3`.
   */
  async start(): Promise<WorkerHeartbeatResult> {
    this.leavePromise = undefined;
    const initial = await this.sendHeartbeat();
    this.applyHeartbeatResult(initial);
    this.initialized = true;
    this.running = true;
    this.scheduleNext();
    return initial;
  }

  /**
   * Ensure at least one initial heartbeat has succeeded (for one-shot `runOnce`/`runBatchOnce`
   * calls when `run()` is not active), failing fast on older servers.
   */
  async ensureInitialized(): Promise<void> {
    if (this.initialized) return;
    const initial = await this.sendHeartbeat();
    this.applyHeartbeatResult(initial);
    this.initialized = true;
  }

  /** Stop the periodic heartbeat timer without sending `FLOW.WORKER_LEAVE`. */
  stopTimer(): void {
    this.running = false;
    this.timer?.cancel();
    this.timer = undefined;
  }

  /**
   * Stop heartbeats and send `FLOW.WORKER_LEAVE` with a short timeout, swallowing any error so
   * clean shutdown/drain never fails. Idempotent per lifecycle.
   */
  async stopAndLeave(): Promise<void> {
    this.stopTimer();
    if (!this.initialized) return;
    this.leavePromise ??= this.sendLeaveBestEffort();
    await this.leavePromise;
  }

  private scheduleNext(): void {
    this.timer?.cancel();
    this.timer = undefined;
    if (!this.running) return;
    const intervalMs = Math.max(MIN_HEARTBEAT_INTERVAL_MS, Math.floor(this.ttlMs / 3));
    const timer = setLongTimeout(() => {
      this.timer = undefined;
      void this.tick();
    }, intervalMs);
    timer.unref();
    this.timer = timer;
  }

  private async tick(): Promise<void> {
    if (!this.running || this.inFlight) return;
    this.inFlight = true;
    try {
      const result = await this.sendHeartbeat();
      if (this.running) this.applyHeartbeatResult(result);
    } catch (error) {
      // Periodic heartbeat failures never stop claiming; keep the last assignment.
      this.emitWarning("worker pool heartbeat failed; keeping previous partition assignment", error);
    } finally {
      this.inFlight = false;
      if (this.running) this.scheduleNext();
    }
  }

  /**
   * ADR-067 Decision 5:
   * - `settling: true`: keep prior partitions; adopt answer only if none yet.
   * - `settling: false`: always adopt answer, even if `epoch` is unchanged.
   */
  private applyHeartbeatResult(result: WorkerHeartbeatResult): void {
    if (result.settling && this.assigned != null && this.assigned.length > 0) {
      return;
    }
    const previous = this.assigned ?? [];
    const next = [...result.assignedPartitions];
    const changed = !sameStringList(previous, next);
    this.assigned = next;
    if (changed) {
      try {
        this.onAssignedChanged?.(next);
      } catch (error) {
        this.emitWarning("worker pool assignment listener failed", error);
      }
    }
    try {
      this.onHeartbeatAdopted?.(next);
    } catch (error) {
      this.emitWarning("worker pool assignment listener failed", error);
    }
  }

  private async sendHeartbeat(): Promise<WorkerHeartbeatResult> {
    const args = workerHeartbeatArgs({
      partitionKeys: this.partitionKeys,
      pool: this.pool,
      ttlMs: this.ttlMs,
      worker: this.worker
    });
    try {
      const response = await executeTargetCommand(this.target, args);
      return workerHeartbeatResultFromResp(response);
    } catch (error) {
      mapUnsupportedV0218Error(error, "FLOW.WORKER_HEARTBEAT");
    }
  }

  private async sendLeaveBestEffort(): Promise<void> {
    const args = workerLeaveArgs({ pool: this.pool, worker: this.worker });
    setCommandTimeoutOverride(args, this.leaveTimeoutMs);
    let timer: LongTimer | undefined;
    try {
      const leave = executeTargetCommand(this.target, args);
      // Avoid unhandled rejection if the timeout wins first.
      void leave.catch(() => undefined);
      await Promise.race([
        leave,
        new Promise<void>((resolve) => {
          timer = setLongTimeout(resolve, this.leaveTimeoutMs);
          timer.unref();
        })
      ]);
    } catch {
      // Never fail stop/drain if FLOW.WORKER_LEAVE errors or times out.
    } finally {
      timer?.cancel();
    }
  }

  private emitWarning(message: string, error: unknown): void {
    if (this.onWarning != null) {
      try {
        this.onWarning(message, error);
      } catch {
        // Isolate user warning callback errors from heartbeat scheduling.
      }
      return;
    }
    try {
      const detail = error instanceof Error ? error.message : String(error);
      process.emitWarning(`${message}: ${detail}`, "FerricStoreWorkerWarning");
    } catch {
      // Never allow warning formatting to escape a background heartbeat tick.
    }
  }
}

async function executeTargetCommand(
  target: WorkerPoolCommandTarget,
  args: readonly CommandArgument[]
): Promise<unknown> {
  if (target.commandArgs != null) return await target.commandArgs(args);
  if (target.executeCommandArgs != null) return await target.executeCommandArgs(args);
  if (target.executeCommand != null) return await target.executeCommand(...args);
  throw new TypeError("worker pool target cannot execute commands");
}

function sameStringList(left: readonly string[], right: readonly string[]): boolean {
  if (left.length !== right.length) return false;
  for (let index = 0; index < left.length; index += 1) {
    if (left[index] !== right[index]) return false;
  }
  return true;
}
