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
import type { ContinuousWorkflowJob, StateRegistration, WorkflowWorkerResult } from "./workflow-types.js";
import { resolveWorkflowStates, type ResolvedWorkflowState } from "./workflow-utilities.js";

type GuardedContinuousWorkflowJob = ContinuousWorkflowJob & {
  readonly held: HeldJob;
};

export class WorkflowWorker {
  readonly workflow: Workflow;
  readonly options: WorkerConfig & { states?: string[] };
  private readonly holding: WorkerDrain;

  constructor(workflow: Workflow, options: WorkerConfig & { states?: string[] }) {
    this.workflow = workflow;
    this.options = normalizeWorkflowWorkerConfig(options);
    this.holding = new WorkerDrain(workflow.client);
  }

  /**
   * Stop, and hand back every Flow this worker does not finish in time.
   *
   * No more Flows are claimed. Claimed Flows whose handler has not started are
   * released at once, and running handlers may finish. When the time is up, the
   * Flows still running are released too. JavaScript cannot stop their
   * handlers, but nothing they still send for their Flow is taken.
   * Needs ferricstore2 0.2.11 or newer.
   */
  async drain(options: WorkerDrainOptions = {}): Promise<WorkerDrainResult> {
    return await this.holding.drain(options, async () => undefined);
  }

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

    for (const { registration, stateName } of states) {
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
              ours = await this.applyJob(job, registration, holding);
              if (ours) applied += 1;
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
              return holding == null
                ? []
                : [{ held: holding, job, leaseMs, registration: selected.registration }];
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
