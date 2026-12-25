import type { ClaimedItem, FlowRecord, WorkerConfig } from "./types.js";
import { workerClaimPreference } from "./claim-preference.js";
import { sleep } from "./internal.js";
import { WorkerDrain, type HeldJob, type WorkerDrainOptions, type WorkerDrainResult } from "./worker-drain.js";
import {
  LeaseRenewalGuard,
  claimWithDrainableBlock,
  nextWorkerIdleSleepMs,
  normalizeWorkflowWorkerConfig,
  runContinuousWorkerPool,
  workerBatchSize,
  workerClaimLimit,
  workerConcurrency,
  workerDrainBatches,
  workerIdleSleepMs,
  workerLeaseMs,
  workerMaxIdleSleepMs,
  workerRefillStrategy,
  workerSignalAborted
} from "./worker-internal.js";
import type { Workflow } from "./workflow.js";
import { executeWorkflowJob } from "./workflow-job-execution.js";
import { routeWorkflowJob } from "./workflow-job-routing.js";
import type { ContinuousWorkflowJob, StateRegistration, WorkflowWorkerResult } from "./workflow-types.js";
import { resolveWorkflowStates, type ResolvedWorkflowState } from "./workflow-utilities.js";

type GuardedContinuousWorkflowJob = ContinuousWorkflowJob & {
  readonly held: HeldJob;
};

/**
 * Does the work of a workflow: claims Flows of its states, calls the right handler, and moves them
 * on.
 *
 * Make one with {@link Workflow.worker}. Run it in as many processes and on as many machines as you
 * like.
 *
 * @example The usual loop
 * ```ts
 * const orders = new WorkflowClient(client).workflow({ type: "order" });
 * orders.state("queued", async () => complete());
 *
 * const stop = new AbortController();
 * process.once("SIGTERM", () => stop.abort());
 * await orders.worker({ concurrency: 10, blockMs: 5_000, signal: stop.signal }).run();
 * ```
 */
export class WorkflowWorker {
  /** The workflow it works for. */
  readonly workflow: Workflow;
  /** Its settings. */
  readonly options: WorkerConfig & {
    /** The states it works on. All registered ones when not set. */
    states?: string[];
  };
  private readonly holding: WorkerDrain;

  /**
   * Makes a worker. {@link Workflow.worker} is the shorter way.
   *
   * @param workflow - The workflow to work for.
   * @param options - How many Flows at once, which states, and when to stop.
   * @throws `TypeError` for settings that cannot work.
   *
   * @example Without the workflow's own method
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" }).state("queued", async () => complete());
   * const worker = new WorkflowWorker(orders, { concurrency: 5 });
   * ```
   */
  constructor(workflow: Workflow, options: WorkerConfig & {
    /** Only these states. All registered ones by default. */
    states?: string[];
  }) {
    this.workflow = workflow;
    this.options = normalizeWorkflowWorkerConfig(options);
    this.holding = new WorkerDrain(workflow.client);
  }

  /**
   * Stops the worker within a set time, and hands back every Flow it does not finish.
   *
   * Call it when the process is told to stop. Nothing more is claimed, Flows that wait for a free
   * place go back at once, and running handlers may finish. When the time is up, the rest is handed
   * back too, and other workers can take it without waiting for the lease. JavaScript cannot stop a
   * running handler, but nothing it still sends for its Flow is taken. Needs ferricstore2 0.2.11 or
   * newer.
   *
   * @param options - How long to wait, and the reason for the history.
   * @returns How many Flows were handed back, and whether the time was up.
   *
   * @example Leave within the 30 seconds that Kubernetes gives
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * orders.state("queued", async () => complete());
   * const worker = orders.worker({ blockMs: 5_000 });
   * process.once("SIGTERM", async () => {
   *   await worker.drain({ timeoutMs: 20_000, reason: "deploy" });
   *   await client.close();
   * });
   * await worker.run();
   * ```
   */
  async drain(options: WorkerDrainOptions = {}): Promise<WorkerDrainResult> {
    return await this.holding.drain(options, async () => undefined);
  }

  /**
   * Claims once for each state, does those Flows, and returns. For tests and loops of your own.
   *
   * A Flow that moves to another state is taken again by the next call.
   *
   * @returns How many Flows were claimed and moved on. All zeros when nothing was due.
   * @throws {@link LeaseRenewalError} when a lease could not be kept.
   * @throws Whatever the handler throws, with the exception policy `"raise"`.
   *
   * @example Run a workflow to its end in a test
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "pack" });
   * orders.state("pack", async () => transition("ship")).state("ship", async () => complete());
   * await orders.start("order-7");
   * const worker = orders.worker();
   * while ((await worker.runOnce()).claimed > 0);
   * console.log((await orders.get("order-7"))?.state); // "completed"
   * ```
   */
  async runOnce(): Promise<WorkflowWorkerResult> {
    return await this.holding.track(
      async () => await this.claimAndApply(false),
      { applied: 0, claimCalls: 0, claimed: 0, emptyClaims: 0 }
    );
  }

  private async claimAndApply(singleSlice: boolean): Promise<WorkflowWorkerResult> {
    const states = this.resolveStates();
    let claimed = 0;
    let applied = 0;
    let claimCalls = 0;
    let emptyClaims = 0;

    for (const asked of states) {
      const { registration, stateName } = asked;
      const leaseMs = workerLeaseMs(this.options, registration.leaseMs);
      const concurrency = workerConcurrency(this.options);
      for (let batch = 0; batch < workerDrainBatches(this.options); batch += 1) {
        if (this.holding.draining) break;
        claimCalls += 1;
        const jobs = await this.claimState(
          stateName,
          registration,
          workerClaimLimit(this.options, this.workflow.client.flowManyBatchLimit),
          batch === 0 && states.length === 1,
          singleSlice
        );

        if (jobs.length === 0) {
          emptyClaims += 1;
          break;
        }

        claimed += jobs.length;
        const guards = jobs.map((job) => new LeaseRenewalGuard(this.workflow.client, job, leaseMs, this.options));
        const held = this.holding.hold(guards);
        let cursor = 0;
        let batchFailure: { error: unknown } | undefined;
        const recordFailure = (error: unknown): void => {
          batchFailure ??= { error };
        };
        const runNext = async (): Promise<void> => {
          while (cursor < jobs.length) {
            const index = cursor;
            cursor += 1;
            const job = jobs[index];
            const guard = guards[index];
            const holding = held[index];
            if (job == null || guard == null || holding == null || !this.holding.start(holding)) continue;
            let ours = true;
            try {
              const route = routeWorkflowJob(job, asked, states, this.options);
              ours = await this.applyJob(job, route.registration, holding);
              if (ours && !route.goesBack) applied += 1;
            } catch (error) {
              recordFailure(error);
            } finally {
              try {
                await guard.stop();
              } catch (error) {
                if (ours) recordFailure(error);
              }
            }
          }
        };
        try {
          await Promise.all(
            Array.from({ length: Math.min(concurrency, jobs.length) }, () => runNext())
          );
          if (batchFailure != null) throwError(batchFailure.error);
        } finally {
          // A non-conforming server or custom executor can return more jobs than
          // requested. Explicitly stop guards that were never assigned; assigned
          // guards are stopped by runNext even when another item fails.
          for (const job of held) this.holding.settle(job);
          await Promise.allSettled(
            guards.slice(cursor).map(async (guard) => await guard.stop())
          );
        }
      }
    }

    return { applied, claimCalls, claimed, emptyClaims };
  }

  /**
   * Works until it is stopped: claims, calls your handlers, and claims again.
   *
   * It ends when the `signal` of the options is aborted, or after {@link drain}. Without either it
   * runs for ever.
   *
   * @throws {@link LeaseRenewalError} when a lease could not be kept. Start the worker again.
   * @throws Whatever a handler throws, with the exception policy `"raise"`.
   *
   * @example Run, and stop on Ctrl-C
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * orders.state("queued", async () => complete());
   * const stop = new AbortController();
   * process.once("SIGINT", () => stop.abort());
   * await orders.worker({ blockMs: 5_000, signal: stop.signal }).run();
   * ```
   */
  async run(): Promise<void> {
    await this.holding.track(async () => await this.runUntilStopped(), undefined);
  }

  private async runUntilStopped(): Promise<void> {
    const states = this.resolveStates();
    if (workerRefillStrategy(this.options) === "continuous") {
      await this.runContinuously(states);
      return;
    }

    await this.runInWaves();
  }

  private async runInWaves(): Promise<void> {
    const idleSleepMs = workerIdleSleepMs(this.options);
    let currentIdleSleepMs = idleSleepMs;
    const maxIdleSleepMs = workerMaxIdleSleepMs(this.options, idleSleepMs);
    const signal = this.holding.signal(this.options.signal);

    while (!workerSignalAborted(signal)) {
      const result = await this.claimAndApply(true);
      if (result.claimed === 0) {
        if (workerSignalAborted(signal)) break;
        try {
          await sleep(currentIdleSleepMs, signal);
        } catch (error) {
          if (!workerSignalAborted(signal)) throw error;
          break;
        }
        currentIdleSleepMs = nextWorkerIdleSleepMs(currentIdleSleepMs, maxIdleSleepMs);
      } else {
        currentIdleSleepMs = idleSleepMs;
      }
    }
  }

  private async runContinuously(registrations: readonly ResolvedWorkflowState[]): Promise<void> {
    let stateCursor = 0;

    await runContinuousWorkerPool<GuardedContinuousWorkflowJob>({
      claim: async (limit, useBlocking) => {
        let remainingStates = registrations.length;
        while (remainingStates > 0) {
          if (this.holding.draining || workerSignalAborted(this.options.signal)) break;
          remainingStates -= 1;
          const selected = registrations[stateCursor];
          stateCursor = registrations.length === 0 ? 0 : (stateCursor + 1) % registrations.length;
          if (selected == null) break;
          const leaseMs = workerLeaseMs(this.options, selected.registration.leaseMs);
          const jobs = await this.claimState(
            selected.stateName,
            selected.registration,
            limit,
            useBlocking && registrations.length === 1,
            true
          );
          if (jobs.length > 0) {
            const held = this.holding.hold(
              jobs.map((job) => new LeaseRenewalGuard(this.workflow.client, job, leaseMs, this.options))
            );
            return jobs.flatMap((job, index) => {
              const holding = held[index];
              if (holding == null) return [];
              const { registration } = routeWorkflowJob(job, selected, registrations, this.options);
              return [{ held: holding, job, leaseMs, registration }];
            });
          }
        }
        return [];
      },
      concurrency: workerConcurrency(this.options),
      handle: async ({ held, job, registration }) => {
        if (!this.holding.start(held)) return;
        let ours = true;
        try {
          ours = await this.applyJob(job, registration, held);
        } finally {
          this.holding.settle(held);
          if (ours) await held.guard.stop();
        }
      },
      idleSleepMs: this.options.idleSleepMs,
      maxClaimSize: workerBatchSize(this.options, this.workflow.client.flowManyBatchLimit),
      maxIdleSleepMs: this.options.maxIdleSleepMs,
      refillPartialClaims: true,
      refillDelayMs: this.options.refillDelayMs,
      signal: this.holding.signal(this.options.signal)
    });
  }

  private resolveStates(): ResolvedWorkflowState[] {
    return resolveWorkflowStates(
      this.options.states ?? this.workflow.stateNames(),
      (stateName) => this.workflow.stateRegistration(stateName)
    );
  }

  private async claimState(
    stateName: string,
    registration: StateRegistration,
    limit: number,
    useBlocking: boolean,
    singleSlice = false
  ): Promise<(FlowRecord | ClaimedItem)[]> {
    const preferCompact = !registration.claimRecord || this.options.profile === "throughput";
    const claimConfig = this.options.signal == null
      ? { ...this.options, signal: this.holding.signal() }
      : this.options;
    return await claimWithDrainableBlock(
      claimConfig,
      useBlocking,
      singleSlice,
      () => this.holding.draining || workerSignalAborted(this.options.signal),
      async (blockMs) => await this.workflow.client.claimDue(this.workflow.type, {
        blockMs,
        includeState: preferCompact,
        includeAttributes: this.options.claimAttributes,
        jobOnly: preferCompact,
        leaseMs: workerLeaseMs(this.options, registration.leaseMs),
        limit,
        nowMs: this.options.nowMs,
        partitionKey: this.options.partitionKey,
        partitionKeys: this.options.partitionKeys,
        payload: this.options.claimPayload ?? registration.claimPayload,
        priority: this.options.priority,
        reclaimExpired: this.options.reclaimExpired,
        reclaimRatio: this.options.reclaimRatio,
        state: stateName,
        valueMaxBytes: this.options.valueMaxBytes ?? registration.valueMaxBytes,
        values: this.options.claimValues ?? registration.claimValues,
        worker: this.options.worker ?? this.workflow.defaultWorker,
        ...workerClaimPreference(this.options)
      })
    );
  }

  private async applyJob(
    job: FlowRecord | ClaimedItem,
    registration: StateRegistration,
    held: HeldJob
  ): Promise<boolean> {
    return await executeWorkflowJob(
      this.workflow,
      this.options,
      job,
      registration,
      held.guard,
      () => this.holding.settle(held),
      (rotated) => this.holding.releaseRotated(rotated)
    );
  }
}

function throwError(value: unknown): never {
  throw value instanceof Error ? value : new Error("workflow worker failed", { cause: value });
}
