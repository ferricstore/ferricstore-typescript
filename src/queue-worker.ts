import { fail, retry } from "./outcomes.js";
import { normalizeExceptionPolicy, type ClaimedItem, type WorkerConfig } from "./types.js";
import { QueueCompletionBatcher, queueClaimOptions } from "./queue-completion-batcher.js";
import { flushQueueCompletions } from "./queue-completion-flush.js";
import type { Queue, QueueBatchHandler, QueueHandler, QueueJob, QueueWorkerResult } from "./queue.js";
import {
  finiteNonNegativeInteger,
  normalizeWorkerConfig,
  queueOutcome,
  stopQueueBatchGuards
} from "./queue-worker-utilities.js";
import {
  LeaseRenewalGuard,
  claimWithDrainableBlock,
  runContinuousWorkerPool,
  type ContinuousWorkerHandleResult,
  workerBatchSize,
  workerClaimLimit,
  workerConcurrency,
  workerDrainBatches,
  workerErrorPayload,
  workerLeaseMs,
  workerRefillStrategy,
  workerSignalAborted
} from "./worker-internal.js";
import { applyQueueBatchOutcome, applyQueueException, applyQueueOutcome, type QueueOutcome } from "./queue-worker-outcomes.js";
import { QueuePendingCompletions } from "./queue-pending-completions.js";
import { WorkerDrain, type HeldJob, type WorkerDrainOptions, type WorkerDrainResult } from "./worker-drain.js";
import { runQueueWorkerInWaves } from "./queue-worker-run-loop.js";

interface GuardedQueueJob {
  readonly held: HeldJob;
  readonly job: QueueJob;
}

/**
 * Does the jobs of a queue: claims them, calls your handler, keeps the leases, and stores the
 * outcomes.
 *
 * Make one with {@link Queue.worker}. Run it in as many processes and on as many machines as you
 * like.
 *
 * @example The usual loop
 * ```ts
 * const stop = new AbortController();
 * process.once("SIGTERM", () => stop.abort());
 *
 * const worker = queue.worker({ concurrency: 10, blockMs: 5_000, signal: stop.signal });
 * await worker.run(async (job) => await sendEmail(job.id, "Hello"));
 * ```
 */
export class QueueWorker {
  /** The queue it works for. */
  readonly queue: Queue;
  /** Its settings. */
  readonly options: WorkerConfig;
  private activeBatcher?: QueueCompletionBatcher;
  private readonly holding: WorkerDrain;
  private readonly pendingCompletions: QueuePendingCompletions;

  /**
   * Makes a worker. {@link Queue.worker} is the shorter way.
   *
   * @param queue - The queue to work for.
   * @param options - How many jobs at once, for how long to hold them, and when to stop.
   * @throws {@link TypeError} for settings that cannot work.
   *
   * @example Without the queue's own method
   * ```ts
   * const worker = new QueueWorker(queue, { concurrency: 5 });
   * ```
   */
  constructor(queue: Queue, options: WorkerConfig) {
    this.queue = queue;
    this.options = normalizeWorkerConfig(options);
    this.holding = new WorkerDrain(queue.client);
    this.pendingCompletions = new QueuePendingCompletions(queue, this.options);
  }

  /**
   * Stops the worker within a set time, and hands back every job it does not finish.
   *
   * Call it when the process is told to stop. Nothing more is claimed, jobs that wait for a free
   * place go
   * back at once, and running handlers may finish. When the time is up, the rest is handed back
   * too, and
   * other workers can take it without waiting for the lease. JavaScript cannot stop a running
   * handler, but
   * nothing it still sends for its job is taken. Needs ferricstore2 0.2.11 or newer.
   *
   * @param options - How long to wait, and the reason for the history.
   * @returns How many jobs were handed back, and whether the time was up.
   *
   * @example Leave within the 30 seconds that Kubernetes gives
   * ```ts
   * const worker = queue.worker({ concurrency: 10, blockMs: 5_000 });
   * process.once("SIGTERM", async () => {
   *   const { released, timedOut } = await worker.drain({ timeoutMs: 20_000, reason: "deploy" });
   *   console.log(`handed back ${released} jobs`, timedOut ? "(some were still running)" : "");
   *   await client.close();
   * });
   * await worker.run(async (job) => await sendEmail(job.id, "Hello"));
   * ```
   */
  async drain(options: WorkerDrainOptions = {}): Promise<WorkerDrainResult> {
    return await this.holding.drain(
      options,
      async (answered) => await this.completeAnswered(answered),
      async () => { await this.flush(); }
    );
  }

  /**
   * Claims once, does those jobs, and returns. For tests, cron jobs and loops of your own.
   *
   * @param handler - Your function for one job.
   * @returns How many jobs were claimed, and how they ended. All zeros when nothing was due.
   * @throws {@link QueueCompletionError} when the work was done but could not be stored.
   * @throws Whatever the handler throws, with the exception policy `"raise"`.
   *
   * @example In a test
   * ```ts
   * await queue.enqueue("email-1", { payload: { to: "ada@example.com" } });
   * const result = await queue.worker().runOnce(async () => "sent");
   * console.log(result.completed); // 1
   * ```
   */
  async runOnce(handler: QueueHandler): Promise<QueueWorkerResult> {
    return await this.holding.track(async () => await this.claimAndHandle(handler, false), emptyResult());
  }

  private async claimAndHandle(handler: QueueHandler, singleSlice: boolean): Promise<QueueWorkerResult> {
    const result = emptyResult(await this.pendingCompletions.drain(false));
    for (let batch = 0; batch < workerDrainBatches(this.options); batch += 1) {
      if (this.holding.draining) break;
      const next = await this.runHandlerClaimOnce(handler, batch === 0, singleSlice);
      result.claimed += next.claimed;
      result.completed += next.completed;
      result.failed += next.failed;
      result.released += next.released;
      result.retried += next.retried;
      if (next.claimed === 0) break;
    }
    return result;
  }

  private async runHandlerClaimOnce(
    handler: QueueHandler,
    useBlocking: boolean,
    singleSlice: boolean
  ): Promise<QueueWorkerResult> {
    const leaseMs = workerLeaseMs(this.options);
    const jobs = await this.claimJobs({
      limit: workerClaimLimit(this.options, this.queue.client.flowManyBatchLimit),
      singleSlice,
      useBlocking
    });
    const result: QueueWorkerResult = { claimed: jobs.length, completed: 0, failed: 0, released: 0, retried: 0 };
    if (jobs.length === 0) return result;
    const completions: HeldJob[] = [];
    const concurrency = workerConcurrency(this.options);
    const held = this.holding.hold(
      jobs.map((job) => new LeaseRenewalGuard(this.queue.client, job, leaseMs, this.options))
    );
    const activeGuards = new Set(held.map((holding) => holding.guard));
    let cursor = 0;

    const runNext = async (): Promise<void> => {
      while (cursor < jobs.length) {
        const job = jobs[cursor];
        const holding = held[cursor];
        cursor += 1;
        if (job == null || holding == null) continue;
        if (!this.holding.start(holding)) {
          activeGuards.delete(holding.guard);
          continue;
        }
        const next = await this.applyJob(job, handler, result, completions, holding);
        if (next !== "batched") activeGuards.delete(holding.guard);
        if (next === "settled") await holding.guard.stop();
      }
    };

    try {
      const handlers = await Promise.allSettled(
        Array.from({ length: Math.min(concurrency, jobs.length) }, () => runNext())
      );
      const completionJobs: ClaimedItem[] = [];
      const completionGuards: LeaseRenewalGuard[] = [];
      for (const holding of completions) {
        const guard = holding.guard;
        activeGuards.delete(guard);
        if (!this.holding.settle(holding)) continue;
        completionJobs.push(guard.job);
        completionGuards.push(guard);
      }
      const stopped = await stopQueueBatchGuards(completionJobs, completionGuards);
      await this.flushCompletions(stopped.jobs, result);
      const failed = handlers.find((handler): handler is PromiseRejectedResult => handler.status === "rejected");
      if (failed != null) throw failed.reason;
      if (stopped.error != null) throw stopped.error;
      return result;
    } finally {
      for (const holding of held) this.holding.settle(holding);
      await Promise.all([...activeGuards].map(async (guard) => await guard.stop()));
    }
  }

  /**
   * Claims once, and gives all those jobs to your handler together. For work that is cheaper in
   * batches.
   *
   * @param handler - Your function for the batch. It is not called when nothing was due.
   * @returns How many jobs were claimed, and how they ended.
   * @throws {@link QueueCompletionError} when the work was done but could not be stored.
   * @throws Whatever the handler throws, with the exception policy `"raise"`.
   *
   * @example Write 200 rows with one statement
   * ```ts
   * const worker = queue.worker({ batchSize: 200 });
   * await worker.runBatchOnce(async (jobs) => {
   *   console.log("INSERT", jobs.map((job) => job.payload));
   * });
   * ```
   */
  async runBatchOnce(handler: QueueBatchHandler): Promise<QueueWorkerResult> {
    return await this.runBatchOnceWithClaim(handler);
  }

  /**
   * Like {@link runBatchOnce}, but only for the partitions you name in this call.
   *
   * For a program that shares the partitions out among its workers itself.
   *
   * @param handler - Your function for the batch.
   * @param partitionKeys - The partitions to claim from. With none, nothing is claimed.
   * @param options - How many jobs at most this time.
   * @returns How many jobs were claimed, and how they ended.
   * @throws {@link QueueCompletionError} when the work was done but could not be stored.
   *
   * @example The two customers this process looks after
   * ```ts
   * await queue.worker({ batchSize: 100 }).runBatchOnceForPartitionKeys(
   *   async (jobs) => console.log(jobs.length),
   *   ["customer-42", "customer-43"],
   *   { claimCredit: 20 }
   * );
   * ```
   */
  async runBatchOnceForPartitionKeys(
    handler: QueueBatchHandler,
    partitionKeys: readonly string[],
    options: {
      /** Claim at most this many this time, also when `batchSize` is larger. 0 claims nothing. */
      readonly claimCredit?: number;
    } = {}
  ): Promise<QueueWorkerResult> {
    const claimCredit = options.claimCredit == null
      ? undefined
      : finiteNonNegativeInteger(options.claimCredit, 0);
    if (partitionKeys.length === 0 || claimCredit === 0) {
      return { claimed: 0, completed: await this.pendingCompletions.drain(false), failed: 0, released: 0, retried: 0 };
    }
    return await this.runBatchOnceWithClaim(handler, {
      limit: claimCredit == null
        ? undefined
        : Math.min(workerBatchSize(this.options, this.queue.client.flowManyBatchLimit), claimCredit),
      partitionKey: partitionKeys.length === 1 ? partitionKeys[0] : undefined,
      partitionKeys: partitionKeys.length === 1 ? undefined : [...partitionKeys]
    });
  }

  /**
   * Waits until everything that was finished is also stored.
   *
   * Needed only with `completeAsyncDepth` and your own loop around {@link runOnce} or
   * {@link runBatchOnce}; `run()` does it by itself.
   *
   * @returns How many jobs were stored by this call.
   * @throws {@link QueueCompletionError} when some could not be stored.
   *
   * @example At the end of your own loop
   * ```ts
   * const worker = queue.worker({ profile: "throughput" });
   * while ((await worker.runBatchOnce(async () => {})).claimed > 0);
   * await worker.flush();
   * ```
   */
  async flush(): Promise<number> {
    return await this.pendingCompletions.drain(true);
  }

  private async runBatchOnceWithClaim(
    handler: QueueBatchHandler,
    claimOptions: BatchClaimOptions = {}
  ): Promise<QueueWorkerResult> {
    return await this.holding.track(
      async () => await this.claimAndHandleBatch(handler, claimOptions),
      emptyResult()
    );
  }

  private async claimAndHandleBatch(
    handler: QueueBatchHandler,
    claimOptions: BatchClaimOptions
  ): Promise<QueueWorkerResult> {
    const completed = await this.pendingCompletions.drain(false);
    const jobs = await this.claimJobs(claimOptions);
    const result: QueueWorkerResult = { claimed: jobs.length, completed, failed: 0, released: 0, retried: 0 };
    if (jobs.length === 0) return result;
    const leaseMs = workerLeaseMs(this.options);
    const guards = jobs.map((job) => new LeaseRenewalGuard(this.queue.client, job, leaseMs, this.options));
    const held = this.holding.hold(guards);
    if (!held.every((holding) => this.holding.start(holding))) return result;

    try {
      let outcome: QueueOutcome | undefined;
      let handlerError: unknown;
      let handlerFailed = false;
      try {
        outcome = queueOutcome(await handler([...jobs]), "Queue batch handlers");
      } catch (error) {
        handlerFailed = true;
        handlerError = error;
        const policy = normalizeExceptionPolicy(this.options.exceptionPolicy);
        if (policy !== "raise") {
          const payload = workerErrorPayload(error, this.options, this.queue.client.codec);
          outcome = policy === "fail" ? fail({ error: payload }) : retry({ error: payload });
        }
      }

      if (!held.every((holding) => this.holding.settle(holding))) return result;
      const stopped = await stopQueueBatchGuards(guards.map((guard) => guard.job), guards);
      if (handlerFailed && normalizeExceptionPolicy(this.options.exceptionPolicy) === "raise") {
        throw handlerError;
      }
      if (outcome == null) {
        await this.flushCompletions(stopped.jobs, result);
      } else {
        await applyQueueBatchOutcome(this.queue, this.options, stopped.jobs, outcome);
        recordOutcomeCount(result, outcome, stopped.jobs.length);
      }
      if (stopped.error != null) throw stopped.error;
      return result;
    } finally {
      await Promise.allSettled(guards.map(async (guard) => await guard.stop()));
    }
  }

  /**
   * Works until it is stopped: claims, calls your handler, and claims again.
   *
   * It ends when the `signal` of the options is aborted, or after {@link drain}. Without either it
   * runs for ever.
   *
   * @param handler - Your function for one job.
   * @throws {@link QueueCompletionError} when the work was done but could not be stored.
   * @throws {@link LeaseRenewalError} when a lease could not be kept. Start the worker again.
   * @throws Whatever the handler throws, with the exception policy `"raise"`.
   *
   * @example Run, and stop on Ctrl-C
   * ```ts
   * const stop = new AbortController();
   * process.once("SIGINT", () => stop.abort());
   * await queue.worker({ blockMs: 5_000, signal: stop.signal }).run(async (job) => {
   *   await sendEmail(job.id, "Hello");
   * });
   * await client.close();
   * ```
   */
  async run(handler: QueueHandler): Promise<void> {
    await this.holding.track(async () => await this.runUntilStopped(handler), undefined);
  }

  private async runUntilStopped(handler: QueueHandler): Promise<void> {
    if (workerRefillStrategy(this.options) === "continuous") {
      await this.runContinuously(handler);
      return;
    }
    await runQueueWorkerInWaves(
      {
        flush: async () => await this.flush(),
        runOnce: async (itemHandler) => await this.claimAndHandle(itemHandler, true)
      },
      handler,
      this.drainable()
    );
  }

  private async runContinuously(handler: QueueHandler): Promise<void> {
    await this.flush();
    const options = this.drainable();
    const completionBatcher = new QueueCompletionBatcher(this.queue, options);
    this.activeBatcher = completionBatcher;
    try {
      await runContinuousWorkerPool<GuardedQueueJob>({
        claim: async (limit, useBlocking) => this.holdContinuousJobs(
          await this.claimJobs({ limit, singleSlice: true, useBlocking })
        ),
        concurrency: workerConcurrency(this.options),
        handle: async ({ held, job }) => {
          if (!this.holding.start(held)) return;
          const result = await this.applyContinuousJob(job, held, handler, completionBatcher);
          if (result == null) return;
          return {
            ...(Object.hasOwn(result, "error") ? { error: result.error } : {}),
            ...(result.items == null
              ? {}
              : { items: this.holdContinuousJobs(result.items) })
          };
        },
        idleSleepMs: this.options.idleSleepMs,
        maxClaimSize: workerBatchSize(this.options, this.queue.client.flowManyBatchLimit),
        maxIdleSleepMs: this.options.maxIdleSleepMs,
        onFailure: () => completionBatcher.disableRefill(),
        refillDelayMs: this.options.refillDelayMs,
        signal: options.signal
      });
    } finally {
      try {
        await completionBatcher.close();
      } finally {
        if (this.activeBatcher === completionBatcher) this.activeBatcher = undefined;
      }
      await this.flush();
    }
  }

  private async claimJobs(
    options: BatchClaimOptions & { readonly singleSlice?: boolean; readonly useBlocking?: boolean } = {}
  ): Promise<QueueJob[]> {
    const claimConfig = this.options.signal == null
      ? { ...this.options, signal: this.holding.signal() }
      : this.options;
    return await claimWithDrainableBlock(
      claimConfig,
      options.useBlocking !== false,
      options.singleSlice === true,
      () => this.holding.draining || workerSignalAborted(this.options.signal),
      async (blockMs) => await this.queue.client.claimDue(
        this.queue.type,
        queueClaimOptions(this.queue, claimConfig, { ...options, blockMs, useBlocking: blockMs != null })
      )
    );
  }

  private async applyJob(
    job: QueueJob,
    handler: QueueHandler,
    result: QueueWorkerResult,
    completions: HeldJob[],
    held: HeldJob
  ): Promise<"batched" | "settled" | "taken"> {
    const guard = held.guard;
    let outcome: QueueOutcome | undefined;
    guard.assertActive();
    try {
      outcome = queueOutcome(await handler(job), "Queue handlers");
    } catch (error) {
      if (!this.holding.settle(held)) return "taken";
      await guard.stop();
      await applyQueueException(this.queue, this.options, guard.job, error);
      if (normalizeExceptionPolicy(this.options.exceptionPolicy) === "fail") {
        result.failed += 1;
      } else {
        result.retried += 1;
      }
      return "settled";
    }

    if (outcome == null) {
      if (!this.holding.answer(held)) return "taken";
      completions.push(held);
      return "batched";
    }
    if (!this.holding.settle(held)) return "taken";

    await guard.stop();
    await applyQueueOutcome(this.queue, guard.job, outcome);
    recordOutcomeCount(result, outcome, 1);
    return "settled";
  }

  private async applyContinuousJob(
    job: QueueJob,
    held: HeldJob,
    handler: QueueHandler,
    completionBatcher: QueueCompletionBatcher
  ): Promise<void | ContinuousWorkerHandleResult<QueueJob>> {
    const guard = held.guard;
    let guardOwned = true;
    const stopGuard = async (): Promise<void> => {
      guardOwned = false;
      await guard.stop();
    };

    try {
      let outcome: QueueOutcome | undefined;
      guard.assertActive();
      try {
        outcome = queueOutcome(await handler(job), "Queue handlers");
      } catch (error) {
        if (!this.holding.settle(held)) {
          guardOwned = false;
          return;
        }
        await stopGuard();
        await applyQueueException(this.queue, this.options, guard.job, error);
        return;
      }

      if (!this.holding.settle(held)) {
        guardOwned = false;
        return;
      }
      if (outcome == null) {
        guardOwned = false;
        return await completionBatcher.complete(guard.job, guard);
      }
      await stopGuard();
      await applyQueueOutcome(this.queue, guard.job, outcome);
    } finally {
      this.holding.settle(held);
      if (guardOwned) {
        await guard.stop();
      }
    }
  }

  private holdContinuousJobs(jobs: readonly QueueJob[]): GuardedQueueJob[] {
    const held = this.holding.hold(
      jobs.map((job) => new LeaseRenewalGuard(this.queue.client, job, workerLeaseMs(this.options), this.options))
    );
    return jobs.flatMap((job, index) => {
      const holding = held[index];
      return holding == null ? [] : [{ held: holding, job }];
    });
  }

  /** The worker's options with a signal that a drain aborts too. */
  private drainable(): WorkerConfig {
    return { ...this.options, signal: this.holding.signal(this.options.signal) };
  }

  /** Complete what handlers finished before a drain ran out of time. */
  private async completeAnswered(answered: readonly HeldJob[]): Promise<void> {
    const guards = answered.map((held) => held.guard);
    const stopped = await stopQueueBatchGuards(guards.map((guard) => guard.job), guards);
    try {
      await this.flushCompletions(stopped.jobs, emptyResult());
    } finally {
      try {
        await this.activeBatcher?.flush(true);
      } finally {
        await this.flush();
      }
    }
    if (stopped.error != null) throw stopped.error;
  }

  private async flushCompletions(jobs: ClaimedItem[], result: QueueWorkerResult): Promise<void> {
    await flushQueueCompletions(this.queue, this.options, this.pendingCompletions, jobs, result);
  }

}

interface BatchClaimOptions {
  readonly limit?: number;
  readonly partitionKey?: string;
  readonly partitionKeys?: string[];
}

function emptyResult(completed = 0): QueueWorkerResult {
  return { claimed: 0, completed, failed: 0, released: 0, retried: 0 };
}

function recordOutcomeCount(result: QueueWorkerResult, outcome: QueueOutcome, count: number): void {
  if (outcome.kind === "retry") result.retried += count;
  else if (outcome.kind === "fail") result.failed += count;
  else if (outcome.kind === "release") result.released += count;
  else result.completed += count;
}
