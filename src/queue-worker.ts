import { validatePreferenceBounds } from "./claim-preference.js";
import { fail } from "./outcomes.js";
import type { ClaimedItem, WorkerConfig } from "./types.js";
import { QueueCompletionBatcher, queueClaimOptions, type WorkerPoolClaimContext } from "./queue-completion-batcher.js";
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
  workerClaimBlockMs,
  workerClaimLimit,
  workerConcurrency,
  workerDrainBatches,
  workerLeaseMs,
  workerRefillStrategy,
  workerSignalAborted
} from "./worker-internal.js";
import {
  applyQueueBatchOutcome,
  queueExceptionOutcome,
  settleQueueJob,
  type QueueOutcome
} from "./queue-worker-outcomes.js";
import { QueuePendingCompletions } from "./queue-pending-completions.js";
import { WorkerDrain, type HeldJob, type WorkerDrainOptions, type WorkerDrainResult } from "./worker-drain.js";
import {
  HandlerFailure,
  ServerPauses,
  Settlement,
  claimWithinLimit,
  isUnstorable,
  lostTheServer,
  throwUnknown,
  unstorableError,
  waitForRoom
} from "./worker-recovery.js";
import { runQueueWorkerInWaves } from "./queue-worker-run-loop.js";
import { WorkerLoginKeeper } from "./worker-login-keeper.js";
import { WorkerPoolCoordinator, uniqueWorkerInstanceName } from "./worker-pool-coordinator.js";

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
  private activeLoginKeeper?: WorkerLoginKeeper;
  private readonly holding: WorkerDrain;
  private readonly pendingCompletions: QueuePendingCompletions;
  private readonly poolCoordinator?: WorkerPoolCoordinator;

  /**
   * Makes a worker. {@link Queue.worker} is the shorter way.
   *
   * @param queue - The queue to work for.
   * @param options - How many jobs at once, for how long to hold them, and when to stop.
   * @throws `TypeError` for settings that cannot work.
   *
   * @example Without the queue's own method
   * ```ts
   * const worker = new QueueWorker(queue, { concurrency: 5 });
   * ```
   */
  constructor(queue: Queue, options: WorkerConfig) {
    this.queue = queue;
    this.options = normalizeWorkerConfig(options);
    if (Array.isArray(this.options.preferStates) && this.options.preferStates.length > 0) {
      const pp = Array.isArray(this.options.preferPartitions) ? this.options.preferPartitions : [];
      validatePreferenceBounds(pp, this.options.preferStates, queue.state);
    }
    this.holding = new WorkerDrain(queue.client);
    this.pendingCompletions = new QueuePendingCompletions(queue, this.options);
    if (this.options.workerPool != null) {
      this.poolCoordinator = new WorkerPoolCoordinator(queue.client, {
        onWarning: this.options.onWarning, poolOptions: this.options.workerPool,
        workerName: this.options.worker ?? uniqueWorkerInstanceName(queue.type)
      });
    }
  }

  /**
   * Stops the worker within a set time, and hands back every job it does not finish.
   *
   * Call it when the process is told to stop. Nothing more is claimed, jobs that wait for a free
   * place go back at once, and running handlers may finish. When the time is up, the rest is handed
   * back too, and other workers can take it without waiting for the lease. JavaScript cannot stop a
   * running handler, but nothing it still sends for its job is taken. Needs ferricstore2 0.2.11 or
   * newer.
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
    const result = await this.holding.drain(
      options,
      async (answered) => await this.completeAnswered(answered),
      async () => { await this.flush(); }
    );
    await this.poolCoordinator?.stopAndLeave();
    return result;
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
    try {
      await this.poolCoordinator?.ensureInitialized();
      return await this.holding.track(async () => await this.claimAndHandle(handler, false), emptyResult());
    } catch (error) {
      throwUnknown(error);
    }
  }

  private async claimAndHandle(handler: QueueHandler, singleSlice: boolean): Promise<QueueWorkerResult> {
    const result = { ...emptyResult(), ...await this.pendingCompletions.drain(false) };
    for (let batch = 0; batch < workerDrainBatches(this.options); batch += 1) {
      if (this.holding.draining) break;
      const next = await this.runHandlerClaimOnce(handler, batch === 0, singleSlice);
      result.claimed += next.claimed;
      result.completed += next.completed;
      result.failed += next.failed;
      result.released += next.released;
      result.retried += next.retried;
      result.lost += next.lost;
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
    const result: QueueWorkerResult = { ...emptyResult(), claimed: jobs.length };
    if (jobs.length === 0) return result;
    const answered: HeldJob[] = [];
    const concurrency = workerConcurrency(this.options);
    const held = this.holding.hold(
      jobs.map((job) => new LeaseRenewalGuard(this.queue.client, job, leaseMs, this.options))
    );
    const settlement = new Settlement();
    let ended: { readonly error: unknown } | undefined;
    let cursor = 0;

    const runNext = async (): Promise<void> => {
      while (cursor < jobs.length) {
        const job = jobs[cursor];
        const holding = held[cursor];
        cursor += 1;
        if (job == null || holding == null || !this.holding.start(holding)) continue;
        try {
          const outcome = await this.handled(job, handler, holding);
          if (outcome === "taken") continue;
          if (outcome === "answered") answered.push(holding);
          else recordOutcomeCount(result, outcome, 1);
        } catch (error) {
          if (error instanceof HandlerFailure) {
            ended = { error };
            return;
          }
          if (lostTheServer(error)) ended ??= { error };
          else settlement.refused(error);
        }
      }
    };

    try {
      await Promise.all(Array.from({ length: Math.min(concurrency, jobs.length) }, () => runNext()));
      const done = answered.filter((holding) => this.holding.settle(holding));
      const completions = await stopQueueBatchGuards(done.map((holding) => holding.guard));
      await this.flushCompletions(completions, result);
      settlement.warn(this.options);
      result.lost += settlement.lost;
      if (ended != null) throwUnknown(ended.error);
      settlement.throwRefusal();
      return result;
    } finally {
      for (const holding of held) this.holding.settle(holding);
      await stopQueueBatchGuards(held.map((holding) => holding.guard));
    }
  }

  /**
   * Run the handler of one job, and tell the server how it ended. A plain completion is left to the
   * caller, who sends it together with others; so is a job that a drain took.
   */
  private async handled(
    job: QueueJob,
    handler: QueueHandler,
    held: HeldJob
  ): Promise<QueueOutcome["kind"] | "answered" | "taken"> {
    held.guard.throwIfLost();
    let outcome: QueueOutcome | undefined;
    try {
      outcome = queueOutcome(await handler(job), "Queue handlers");
    } catch (error) {
      if (!this.holding.settle(held)) return "taken";
      await held.guard.stop();
      return await settleQueueJob(
        this.queue,
        held.guard.job,
        queueExceptionOutcome(this.queue, this.options, error)
      );
    }
    if (outcome == null) return this.holding.answer(held) ? "answered" : "taken";
    if (!this.holding.settle(held)) return "taken";
    await held.guard.stop();
    return await settleQueueJob(this.queue, held.guard.job, outcome);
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
      return { ...emptyResult(), ...await this.pendingCompletions.drain(false) };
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
    return (await this.pendingCompletions.drain(true)).completed;
  }

  private async runBatchOnceWithClaim(
    handler: QueueBatchHandler,
    claimOptions: BatchClaimOptions = {}
  ): Promise<QueueWorkerResult> {
    try {
      await this.poolCoordinator?.ensureInitialized();
      return await this.holding.track(
        async () => await this.claimAndHandleBatch(handler, claimOptions),
        emptyResult()
      );
    } catch (error) {
      throwUnknown(error);
    }
  }

  private async claimAndHandleBatch(
    handler: QueueBatchHandler,
    claimOptions: BatchClaimOptions
  ): Promise<QueueWorkerResult> {
    const stored = await this.pendingCompletions.drain(false);
    const jobs = await this.claimJobs(claimOptions);
    const result: QueueWorkerResult = { ...emptyResult(), ...stored, claimed: jobs.length };
    if (jobs.length === 0) return result;
    const leaseMs = workerLeaseMs(this.options);
    const guards = jobs.map((job) => new LeaseRenewalGuard(this.queue.client, job, leaseMs, this.options));
    const held = this.holding.hold(guards);
    if (!held.every((holding) => this.holding.start(holding))) return result;
    let ours: boolean | undefined;
    const settleAll = (): boolean => (ours ??= held.every((holding) => this.holding.settle(holding)));

    try {
      let outcome: QueueOutcome | undefined;
      try {
        outcome = queueOutcome(await handler([...jobs]), "Queue batch handlers");
      } catch (error) {
        if (!settleAll()) return result;
        outcome = queueExceptionOutcome(this.queue, this.options, error);
      }
      if (!settleAll()) return result;

      const done = await stopQueueBatchGuards(guards);
      if (outcome == null) await this.flushCompletions(done, result);
      else await this.settleBatch(done, outcome, result);
      return result;
    } finally {
      await stopQueueBatchGuards(guards);
    }
  }

  /** End the jobs of a batch the way its handler said, or as failed when that cannot be stored. */
  private async settleBatch(jobs: QueueJob[], outcome: QueueOutcome, result: QueueWorkerResult): Promise<void> {
    let applied = outcome;
    let settlement = await applyQueueBatchOutcome(this.queue, this.options, jobs, applied);
    if (settlement.taken === 0 && settlement.refusal != null && isUnstorable(settlement.refusal.error)) {
      applied = fail({ error: unstorableError(settlement.refusal.error, this.queue.client) });
      settlement = await applyQueueBatchOutcome(this.queue, this.options, jobs, applied);
    }
    settlement.warn(this.options);
    recordOutcomeCount(result, applied.kind, settlement.taken);
    result.lost += settlement.lost;
    settlement.throwRefusal();
  }

  /**
   * Works until it is stopped: claims, calls your handler, and claims again.
   *
   * It ends when the `signal` of the options is aborted, or after {@link drain}. Without either it
   * runs for ever.
   *
   * @param handler - Your function for one job.
   * @throws {@link QueueCompletionError} when the work was done but could not be stored.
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
    if (this.poolCoordinator != null) await this.poolCoordinator.start();
    const keeper = new WorkerLoginKeeper(this.queue.client, {
      onDrain: (reason, timeoutMs) => {
        void this.drain({
          reason: reason === "max_lifetime_reached" ? "login_expiring" : "login_revoked",
          ...(timeoutMs == null ? {} : { timeoutMs })
        }).catch(() => undefined);
      },
      onLoginExpiring: this.options.onLoginExpiring,
      signal: this.options.signal
    });
    this.activeLoginKeeper = keeper;
    keeper.start();
    try {
      await this.holding.track(async () => await this.runUntilStopped(handler), undefined);
    } catch (error) {
      throwUnknown(error);
    } finally {
      await this.poolCoordinator?.stopAndLeave();
      if (this.activeLoginKeeper === keeper) this.activeLoginKeeper = undefined;
      await keeper.stop();
    }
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
    const completionBatcher = new QueueCompletionBatcher(this.queue, options, () => this.poolContext());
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
        blockMs: workerClaimBlockMs(options, true),
        maxClaimSize: workerBatchSize(this.options, this.queue.client.flowManyBatchLimit),
        maxIdleSleepMs: this.options.maxIdleSleepMs,
        onFailure: () => completionBatcher.disableRefill(),
        pauses: new ServerPauses(this.options),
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
      async (blockMs) => {
        const claim = queueClaimOptions(
          this.queue,
          claimConfig,
          { ...options, blockMs, useBlocking: blockMs != null },
          this.poolContext()
        );
        try {
          return await claimWithinLimit(
            claim.limit ?? 1,
            async (limit) => await this.queue.client.claimDue(this.queue.type, { ...claim, limit }),
            async () => await waitForRoom(blockMs, claimConfig.signal)
          );
        } catch (error) {
          if (this.activeLoginKeeper?.handleAuthFailure(error) === true) return [];
          throw error;
        }
      }
    );
  }

  private async applyContinuousJob(
    job: QueueJob,
    held: HeldJob,
    handler: QueueHandler,
    completionBatcher: QueueCompletionBatcher
  ): Promise<void | ContinuousWorkerHandleResult<QueueJob>> {
    try {
      const outcome = await this.handled(job, handler, held);
      if (outcome !== "answered" || !this.holding.settle(held)) return;
      return await completionBatcher.complete(held.guard);
    } catch (error) {
      const settlement = new Settlement().refused(error).warn(this.options);
      if (settlement.refusal != null) throw error;
    } finally {
      this.holding.settle(held);
      await held.guard.stop();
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
    const jobs = await stopQueueBatchGuards(answered.map((held) => held.guard));
    try {
      await this.flushCompletions(jobs, emptyResult());
    } finally {
      try {
        await this.activeBatcher?.flush(true);
      } finally {
        await this.flush();
      }
    }
  }

  private poolContext(): WorkerPoolClaimContext | undefined {
    if (this.poolCoordinator == null) return undefined;
    return {
      assignedPartitions: this.poolCoordinator.assignedPartitions,
      workerName: this.poolCoordinator.worker
    };
  }

  private flushCompletions(jobs: ClaimedItem[], result: QueueWorkerResult): Promise<void> {
    return flushQueueCompletions(this.queue, this.options, this.pendingCompletions, jobs, result);
  }

}

interface BatchClaimOptions {
  readonly limit?: number;
  readonly partitionKey?: string;
  readonly partitionKeys?: string[];
}

function emptyResult(): QueueWorkerResult {
  return { claimed: 0, completed: 0, failed: 0, lost: 0, released: 0, retried: 0 };
}

function recordOutcomeCount(result: QueueWorkerResult, kind: QueueOutcome["kind"], count: number): void {
  if (kind === "retry") result.retried += count;
  else if (kind === "fail") result.failed += count;
  else if (kind === "release") result.released += count;
  else result.completed += count;
}
