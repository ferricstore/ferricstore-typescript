import type { ClaimDueOptions } from "./client.js";
import { completeJobsResults } from "./client-response-helpers.js";
import type { Queue, QueueJob } from "./queue.js";
import { stopQueueBatchGuards } from "./queue-worker-utilities.js";
import type { WorkerConfig } from "./types.js";
import {
  snapshotPreferredPartitions,
  snapshotPreferredStates,
  validatePreferWindow,
  validatePreferenceBounds,
  workerClaimPreference
} from "./claim-preference.js";
import {
  LeaseRenewalGuard,
  type ContinuousWorkerHandleResult,
  workerBatchSize,
  workerClaimBlockMs,
  workerLeaseMs,
  workerSignalAborted
} from "./worker-internal.js";
import { Settlement, isLostFlow, limitIsFull, lostTheServer } from "./worker-recovery.js";

interface ContinuousQueueCompletion {
  guard: LeaseRenewalGuard;
  reject: (error: unknown) => void;
  resolve: (result?: ContinuousWorkerHandleResult<QueueJob>) => void;
}

export interface WorkerPoolClaimContext {
  readonly assignedPartitions?: readonly string[];
  readonly workerName?: string;
}

export function queueClaimOptions(
  queue: Queue,
  options: WorkerConfig,
  overrides: {
    readonly blockMs?: number;
    readonly limit?: number;
    readonly partitionKey?: string;
    readonly partitionKeys?: string[];
    readonly useBlocking?: boolean;
  } = {},
  poolContext?: WorkerPoolClaimContext
): ClaimDueOptions {
  const compact = options.claimPayload === false;
  // A claim of some partitions replaces the worker's own scope.
  const narrowed = overrides.partitionKey != null || overrides.partitionKeys != null;
  const { partitionKey, partitionKeys } = narrowed
    ? overrides
    : options.partitionKey == null && options.partitionKeys == null && options.workerPool != null
      ? { partitionKey: "ANY", partitionKeys: undefined }
      : options;
  const within = narrowed
    ? partitionKeys ?? [partitionKey ?? ""]
    : partitionKeys ?? (
      partitionKey != null && partitionKey !== "ANY" && partitionKey !== "AUTO"
        ? [partitionKey]
        : undefined
    );
  return {
    blockMs: overrides.useBlocking === false
      ? undefined
      : overrides.blockMs ?? workerClaimBlockMs(options, true),
    includeState: false,
    includeAttributes: options.claimAttributes,
    jobOnly: compact,
    leaseMs: workerLeaseMs(options),
    limit: overrides.limit ?? workerBatchSize(options, queue.client.flowManyBatchLimit),
    nowMs: options.nowMs,
    partitionKey,
    partitionKeys,
    payload: compact ? false : true,
    priority: options.priority,
    reclaimExpired: options.reclaimExpired,
    reclaimRatio: options.reclaimRatio,
    state: queue.state,
    valueMaxBytes: options.valueMaxBytes,
    values: options.claimValues,
    worker: options.worker ?? poolContext?.workerName ?? queue.defaultWorker,
    ...workerClaimPreference(options, within, undefined, poolContext?.assignedPartitions)
  };
}

export class QueueCompletionBatcher {
  private readonly batchSize: number;
  private readonly maxDepth: number;
  private readonly inFlight = new Set<Promise<void>>();
  private readonly pending: ContinuousQueueCompletion[] = [];
  private closed = false;
  private firstError?: { readonly error: unknown };
  private refillEnabled: boolean;
  private scheduled?: NodeJS.Immediate;

  constructor(
    private readonly queue: Queue,
    private readonly options: WorkerConfig,
    private readonly poolContext?: () => WorkerPoolClaimContext | undefined
  ) {
    this.batchSize = workerBatchSize(options, queue.client.flowManyBatchLimit);
    this.maxDepth = finitePositiveInteger(options.completeAsyncDepth ?? 1, 1);
    this.refillEnabled = options.fuseCompleteClaim !== false;
  }

  async complete(
    guard: LeaseRenewalGuard
  ): Promise<void | ContinuousWorkerHandleResult<QueueJob>> {
    if (this.closed) throw new Error("Queue completion batcher is closed");
    const completion = new Promise<void | ContinuousWorkerHandleResult<QueueJob>>((resolve, reject) => {
      this.pending.push({ guard, reject, resolve });
    });
    this.pump(false);
    this.schedulePartialFlush();
    return await completion;
  }

  disableRefill(): void {
    this.refillEnabled = false;
  }

  async flush(throwOnError = false): Promise<void> {
    this.disableRefill();
    // The worker has gone on after that.
    if (this.firstError != null && lostTheServer(this.firstError.error)) this.firstError = undefined;
    while (this.pending.length > 0 || this.inFlight.size > 0) {
      if (this.scheduled != null) {
        clearImmediate(this.scheduled);
        this.scheduled = undefined;
      }
      this.pump(true);
      await Promise.all([...this.inFlight]);
    }
    if (throwOnError && this.firstError != null) {
      throw this.firstError.error;
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    await this.flush(false);
  }

  private recordError(error: unknown): void {
    if (this.firstError == null || (lostTheServer(this.firstError.error) && !lostTheServer(error))) {
      this.firstError = { error };
    }
  }

  private schedulePartialFlush(): void {
    if (this.closed || this.pending.length === 0 || this.scheduled != null) return;
    this.scheduled = setImmediate(() => {
      this.scheduled = undefined;
      this.pump(true);
    });
  }

  private pump(forcePartial: boolean): void {
    while (
      this.inFlight.size < this.maxDepth &&
      this.pending.length > 0 &&
      (forcePartial || this.pending.length >= this.batchSize)
    ) {
      const entries = this.pending.splice(0, this.batchSize);
      const operation = this.flushBatch(entries).finally(() => {
        this.inFlight.delete(operation);
        this.pump(false);
        this.schedulePartialFlush();
      });
      this.inFlight.add(operation);
    }
  }

  private async flushBatch(entries: readonly ContinuousQueueCompletion[]): Promise<void> {
    const jobs = await stopQueueBatchGuards(entries.map((entry) => entry.guard));
    const refill = this.replacementClaim(jobs.length);
    let answer: BatchAnswer;
    try {
      answer = refill.claim == null
        ? { claimed: [], results: await this.completed(jobs) }
        : await this.completedAndClaimed(jobs, refill.claim);
    } catch (error) {
      if (!lostTheServer(error)) this.disableRefill();
      this.recordError(error);
      for (const entry of entries) entry.reject(error);
      return;
    }

    const settlement = new Settlement().count(answer.results).warn(this.options);
    const trouble = settlement.refusal ?? answer.claimFailure ?? refill.failure;
    if (trouble != null) {
      if (!lostTheServer(trouble.error)) this.disableRefill();
      this.recordError(trouble.error);
    } else if (this.firstError != null && lostTheServer(this.firstError.error)) {
      this.firstError = undefined;
    }
    entries.forEach((entry, index) => {
      if (index > 0) entry.resolve();
      else entry.resolve({
        ...(answer.claimed.length === 0 ? {} : { items: answer.claimed }),
        ...(trouble == null ? {} : { error: trouble.error })
      });
    });
  }

  /** What became of each job. Another worker may have some of them. */
  private async completed(jobs: QueueJob[]): Promise<readonly unknown[]> {
    try {
      return completeJobsResults(await this.queue.client.completeJobs(jobs, {
        independent: this.options.completeIndependent ?? true,
        returnOkOnSuccess: true
      }), jobs.length);
    } catch (error) {
      if (!isLostFlow(error)) throw error;
      return jobs.map(() => error);
    }
  }

  private async completedAndClaimed(jobs: QueueJob[], claim: ClaimDueOptions): Promise<BatchAnswer> {
    const { claimed, claimError, completion, completionError } = await this.queue.client.completeJobsAndClaimJobs(
      jobs,
      this.queue.type,
      claim,
      { independent: this.options.completeIndependent ?? true }
    );
    return {
      claimed,
      // The next claim of the worker asks for as many as may run.
      ...(claimError == null || limitIsFull(claimError) ? {} : { claimFailure: { error: claimError } }),
      results: completionResults(completion, completionError, jobs.length)
    };
  }

  /** The claim that goes with a completion, or nothing when the worker takes no more this way. */
  private replacementClaim(limit: number): {
    readonly claim?: ClaimDueOptions;
    readonly failure?: { readonly error: unknown };
  } {
    if (!this.refillEnabled || this.closed || workerSignalAborted(this.options.signal)) return {};
    try {
      const claim = queueClaimOptions(
        this.queue,
        this.options,
        { limit, useBlocking: false },
        this.poolContext?.()
      );
      const preferPartitions = claim.preferPartitions == null
        ? undefined
        : snapshotPreferredPartitions(claim.preferPartitions);
      const preferStates = claim.preferStates == null
        ? undefined
        : snapshotPreferredStates(claim.preferStates);
      validatePreferWindow(preferPartitions, claim.preferWindowMs, preferStates);
      validatePreferenceBounds(preferPartitions ?? [], preferStates ?? []);
      return {
        claim: {
          ...claim,
          ...(preferPartitions == null ? {} : { preferPartitions }),
          ...(preferStates == null ? {} : { preferStates })
        }
      };
    } catch (error) {
      this.disableRefill();
      return { failure: { error } };
    }
  }
}

interface BatchAnswer {
  readonly claimFailure?: { readonly error: unknown };
  readonly claimed: readonly QueueJob[];
  readonly results: readonly unknown[];
}

function completionResults(completion: unknown, error: Error | undefined, count: number): readonly unknown[] {
  if (error == null) return Array.from({ length: count }, () => true);
  try {
    return completeJobsResults(completion, count);
  } catch {
    return isLostFlow(error) ? Array.from({ length: count }, () => error) : [error];
  }
}

function finitePositiveInteger(value: number, fallback: number): number {
  return Number.isFinite(value) ? Math.max(1, Math.trunc(value)) : fallback;
}
