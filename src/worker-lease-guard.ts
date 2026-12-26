import type { FerricStoreClient } from "./client.js";
import { setLongInterval, type LongTimer } from "./internal.js";
import { isLostFlow } from "./worker-recovery.js";
import {
  CLAIMED_ITEM_WIRE,
  type ClaimedItem,
  type FlowRecord,
  type WorkerConfig
} from "./types.js";

type LeasedJob = FlowRecord | ClaimedItem;

const RENEWALS_IN_A_LEASE = 3;
/** The server refused the same lease this often: it is gone, and asking again changes nothing. */
const REFUSALS_OF_A_LOST_LEASE = 2;

/**
 * A worker could not keep the lease of a job it was working on.
 *
 * @deprecated Workers no longer throw it. They ask again when a renewal fails, and count a job that
 *   another worker took over as `lost` in the result.
 *
 * @example The replacement
 * ```ts
 * const { lost } = await queue.worker().runOnce(async (job) => await sendEmail(job.id, "Hello"));
 * if (lost > 0) console.warn(`${lost} jobs were taken over by another worker`);
 * ```
 */
export class LeaseRenewalError extends Error {
  /**
   * Was made by the SDK's workers.
   *
   * @param cause - Why the lease could not be renewed.
   */
  constructor(cause: unknown) {
    super("FerricStore lease renewal failed", { cause });
    this.name = "LeaseRenewalError";
  }
}

/**
 * Keeps a claim alive and safely hands renewal across lease-rotating mutations.
 *
 * A renewal that fails is asked for again at the next turn: the server decides who holds the Flow
 * when the work is done.
 */
export class LeaseRenewalGuard {
  private activeLeaseMs: number;
  private readonly configuredIntervalMs: number | undefined;
  private handlerStarted = false;
  private inFlight?: Promise<void>;
  private currentJob: ClaimedItem;
  private intervalMs: number;
  private lostError?: Error;
  private refusals = 0;
  private readonly renewalEnabled: boolean;
  private state: "active" | "paused" | "stopped" = "active";
  private timer?: LongTimer;

  constructor(
    private readonly client: FerricStoreClient,
    leasedJob: LeasedJob,
    leaseMs: number,
    options: WorkerConfig,
    claimedLeaseMs = leaseMs
  ) {
    this.activeLeaseMs = positiveInteger(leaseMs, 30_000);
    this.configuredIntervalMs = options.leaseRenewIntervalMs == null || !Number.isFinite(options.leaseRenewIntervalMs)
      ? undefined
      : Math.max(1, Math.trunc(options.leaseRenewIntervalMs));
    this.currentJob = snapshotLeasedJob(leasedJob);
    this.renewalEnabled = options.leaseRenewal !== false;
    this.intervalMs = positiveInteger(
      this.configuredIntervalMs,
      Math.max(1, Math.trunc(Math.min(this.activeLeaseMs, claimedLeaseMs) / RENEWALS_IN_A_LEASE))
    );
    this.startRenewal();
  }

  get job(): ClaimedItem {
    return this.currentJob;
  }

  get leaseMs(): number {
    return this.activeLeaseMs;
  }

  /** Note that the job's handler has started, so concurrent lease rotation is possible. */
  markStarted(): void {
    this.handlerStarted = true;
  }

  /** Throw what the server said when it has given the Flow to another worker: its work is not ours. */
  throwIfLost(): void {
    if (this.lostError != null) throw this.lostError;
  }

  /** Update the active lease duration and reschedule renewal when active. */
  updateLeaseMs(leaseMs: number): void {
    const nextLeaseMs = positiveInteger(leaseMs, this.activeLeaseMs);
    const defaultInterval = Math.max(1, Math.floor(nextLeaseMs / RENEWALS_IN_A_LEASE));
    const nextIntervalMs = this.configuredIntervalMs == null
      ? defaultInterval
      : Math.min(this.configuredIntervalMs, defaultInterval);
    const changed = nextLeaseMs !== this.activeLeaseMs || nextIntervalMs !== this.intervalMs;
    this.activeLeaseMs = nextLeaseMs;
    this.intervalMs = nextIntervalMs;
    if (changed && this.state === "active") {
      this.cancelRenewal();
      this.startRenewal();
    }
  }

  async stop(): Promise<void> {
    this.state = "stopped";
    this.cancelRenewal();
    await this.inFlight;
  }

  async pauseForLeaseMutation(): Promise<void> {
    if (this.state === "stopped") throw new Error("lease renewal guard is stopped");
    if (this.state === "paused") return;
    this.state = "paused";
    this.cancelRenewal();
    await this.inFlight;
  }

  /**
   * Hand renewal back after a lease-rotating write. When a drain already
   * stopped this guard while the write was in flight, update `job` without
   * restarting renewal and report `"rotated"` if the lease or fence changed.
   */
  resumeWith(job: ClaimedItem, leaseMs?: number): "active" | "rotated" | "stopped" {
    if (this.state === "stopped") {
      if (!leaseRotated(this.currentJob, job)) return "stopped";
      this.currentJob = snapshotLeasedJob(job);
      return "rotated";
    }
    if (this.state !== "paused") throw new Error("lease renewal guard is not paused");
    if (leaseRotated(this.currentJob, job)) {
      this.refusals = 0;
      this.lostError = undefined;
    }
    this.currentJob = snapshotLeasedJob(job);
    if (leaseMs != null) this.updateLeaseMs(leaseMs);
    this.state = "active";
    this.startRenewal();
    return "active";
  }

  private cancelRenewal(): void {
    if (this.timer == null) return;
    this.timer.cancel();
    this.timer = undefined;
  }

  private startRenewal(): void {
    if (!this.renewalEnabled || this.state !== "active" || this.lostError !== undefined) return;
    this.timer = setLongInterval(() => this.renew(), this.intervalMs);
    this.timer.unref();
  }

  private renew(): void {
    if (this.state !== "active" || this.inFlight != null) return;
    const requiredRefusals = this.handlerStarted ? REFUSALS_OF_A_LOST_LEASE : 1;
    const renewal = this.client.extendLease(this.job.id, {
      fencingToken: this.job.fencingToken,
      leaseMs: this.activeLeaseMs,
      leaseToken: this.job.leaseToken,
      partitionKey: this.job.partitionKey,
      returnOkOnSuccess: true
    }).then(
      () => {
        this.refusals = 0;
      },
      (error: unknown) => {
        if (!isLostFlow(error) || !(error instanceof Error)) return;
        this.refusals += 1;
        if (this.refusals >= requiredRefusals) {
          this.lostError = error;
          this.cancelRenewal();
        }
      }
    );
    this.inFlight = renewal;
    void renewal.finally(() => {
      if (this.inFlight === renewal) this.inFlight = undefined;
    });
  }
}

function snapshotLeasedJob(job: LeasedJob): ClaimedItem {
  const leaseToken = Buffer.from(job.leaseToken);
  const snapshot: ClaimedItem = {
    fencingToken: job.fencingToken,
    id: job.id,
    leaseToken,
    partitionKey: job.partitionKey,
    runState: job.runState,
    state: job.state,
    type: job.type
  };
  const wire = (job as ClaimedItem)[CLAIMED_ITEM_WIRE];
  if (wire != null) {
    Object.defineProperty(snapshot, CLAIMED_ITEM_WIRE, {
      enumerable: false,
      value: { ...wire, leaseToken }
    });
  }
  return snapshot;
}

function leaseRotated(previous: ClaimedItem, next: ClaimedItem): boolean {
  return !next.leaseToken.equals(previous.leaseToken) ||
    BigInt(next.fencingToken) !== BigInt(previous.fencingToken);
}

function positiveInteger(value: number | undefined, fallback: number): number {
  return value == null || !Number.isFinite(value) ? fallback : Math.max(1, Math.trunc(value));
}
