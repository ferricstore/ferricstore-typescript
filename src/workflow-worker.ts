import { validatePreferenceBounds } from "./claim-preference.js";
import type { ClaimedItem, FlowRecord, WorkerConfig } from "./types.js";
import { runWorkerWaves } from "./queue-worker-run-loop.js";
import { WorkerDrain, type HeldJob, type WorkerDrainOptions, type WorkerDrainResult } from "./worker-drain.js";
import {
  LeaseRenewalGuard,
  claimWithDrainableBlock,
  normalizeWorkflowWorkerConfig,
  runContinuousWorkerPool,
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
  HandlerFailure,
  ServerPauses,
  Settlement,
  claimWithinLimit,
  lostTheServer,
  throwUnknown,
  waitForRoom
} from "./worker-recovery.js";
import type { Workflow } from "./workflow.js";
import { workflowClaimOptions, workflowClaims, type WorkflowClaim } from "./workflow-claims.js";
import { executeWorkflowJob } from "./workflow-job-execution.js";
import { routeWorkflowJob, type WorkflowJobRoute } from "./workflow-job-routing.js";
import type { WorkflowWorkerResult } from "./workflow-types.js";
import { resolveWorkflowStates, type ResolvedWorkflowState } from "./workflow-utilities.js";
import { WorkerLoginKeeper } from "./worker-login-keeper.js";
import { WorkerPoolCoordinator, uniqueWorkerInstanceName } from "./worker-pool-coordinator.js";

interface HeldWorkflowJob {
  readonly held: HeldJob;
  readonly job: FlowRecord | ClaimedItem;
  readonly route: WorkflowJobRoute;
}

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
  private activeLoginKeeper?: WorkerLoginKeeper;
  private readonly holding: WorkerDrain;
  private readonly poolCoordinator?: WorkerPoolCoordinator;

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
    if (Array.isArray(this.options.preferStates) && this.options.preferStates.length > 0) {
      const states = this.options.states ?? workflow.stateNames();
      const pp = Array.isArray(this.options.preferPartitions) ? this.options.preferPartitions : [];
      validatePreferenceBounds(pp, this.options.preferStates, undefined, states);
    }
    this.holding = new WorkerDrain(workflow.client);
    if (this.options.workerPool != null) {
      this.poolCoordinator = new WorkerPoolCoordinator(workflow.client, {
        onWarning: this.options.onWarning,
        poolOptions: this.options.workerPool,
        workerName: this.options.worker ?? uniqueWorkerInstanceName(workflow.type)
      });
    }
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
    const result = await this.holding.drain(options, async () => undefined);
    await this.poolCoordinator?.stopAndLeave();
    return result;
  }

  /**
   * Claims once for each state, does those Flows, and returns. For tests and loops of your own.
   * With `blockMs` one claim covers all states.
   *
   * A Flow that moves to another state is taken again by the next call.
   *
   * @returns How many Flows were claimed and moved on. All zeros when nothing was due.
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
    try {
      await this.poolCoordinator?.ensureInitialized();
      return await this.holding.track(async () => await this.claimAndApply(false), emptyResult());
    } catch (error) {
      throwUnknown(error);
    }
  }

  private async claimAndApply(singleSlice: boolean): Promise<WorkflowWorkerResult> {
    const states = this.resolveStates();
    const claims = workflowClaims(states, this.options);
    const result = emptyResult();
    const settlement = new Settlement();
    try {
      for (const claim of claims) {
        for (let batch = 0; batch < workerDrainBatches(this.options); batch += 1) {
          if (this.holding.draining) break;
          result.claimCalls += 1;
          const jobs = await this.claim(
            claim,
            workerClaimLimit(this.options, this.workflow.client.flowManyBatchLimit),
            batch === 0 && claims.length === 1,
            singleSlice,
            claims.length > 1
          );
          if (jobs.length === 0) {
            result.emptyClaims += 1;
            break;
          }
          result.claimed += jobs.length;
          await this.applyBatch(this.holdJobs(jobs, claim, states), settlement, result);
        }
      }
    } finally {
      settlement.warn(this.options);
      result.lost = settlement.lost;
    }
    settlement.throwRefusal();
    return result;
  }

  /** Do the Flows of one claim. Trouble with one does not keep the others from their turn. */
  private async applyBatch(
    jobs: readonly HeldWorkflowJob[],
    settlement: Settlement,
    result: WorkflowWorkerResult
  ): Promise<void> {
    let ended: { readonly error: unknown } | undefined;
    let cursor = 0;
    const runNext = async (): Promise<void> => {
      while (cursor < jobs.length) {
        const next = jobs[cursor];
        cursor += 1;
        if (next == null || !this.holding.start(next.held)) continue;
        try {
          if (await this.applyJob(next) && !next.route.goesBack) result.applied += 1;
        } catch (error) {
          if (error instanceof HandlerFailure || lostTheServer(error)) ended ??= { error };
          else settlement.refused(error);
        }
      }
    };
    try {
      await Promise.all(
        Array.from({ length: Math.min(workerConcurrency(this.options), jobs.length) }, () => runNext())
      );
      if (ended != null) throw asError(ended.error);
    } finally {
      for (const { held } of jobs) this.holding.settle(held);
      await Promise.all(jobs.map(async ({ held }) => await held.guard.stop()));
    }
  }

  /**
   * Works until it is stopped: claims, calls your handlers, and claims again.
   *
   * It ends when the `signal` of the options is aborted, or after {@link drain}. Without either it
   * runs for ever.
   *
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
    if (this.poolCoordinator != null) await this.poolCoordinator.start();
    const keeper = new WorkerLoginKeeper(this.workflow.client, {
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
      await this.holding.track(async () => await this.runUntilStopped(), undefined);
    } catch (error) {
      throwUnknown(error);
    } finally {
      await this.poolCoordinator?.stopAndLeave();
      if (this.activeLoginKeeper === keeper) this.activeLoginKeeper = undefined;
      await keeper.stop();
    }
  }

  private async runUntilStopped(): Promise<void> {
    if (workerRefillStrategy(this.options) === "continuous") {
      await this.runContinuously();
      return;
    }
    await runWorkerWaves(
      { ...this.options, signal: this.holding.signal(this.options.signal) },
      async () => (await this.claimAndApply(true)).claimed
    );
  }

  private async runContinuously(): Promise<void> {
    const states = this.resolveStates();
    const claims = workflowClaims(states, this.options);
    const options = { ...this.options, signal: this.holding.signal(this.options.signal) };
    let next = 0;

    await runContinuousWorkerPool<HeldWorkflowJob>({
      blockMs: claims.length === 1 ? workerClaimBlockMs(options, true) : undefined,
      claim: async (limit, useBlocking) => {
        // Start after the claim that had its turn last, so that each state gets its share.
        for (const claim of [...claims.slice(next), ...claims.slice(0, next)]) {
          if (workerSignalAborted(options.signal)) break;
          next = (claims.indexOf(claim) + 1) % claims.length;
          const jobs = await this.claim(claim, limit, useBlocking && claims.length === 1, true, claims.length > 1);
          if (jobs.length > 0) return this.holdJobs(jobs, claim, states);
        }
        return [];
      },
      concurrency: workerConcurrency(this.options),
      handle: async (next) => {
        if (!this.holding.start(next.held)) return;
        try {
          await this.applyJob(next);
        } catch (error) {
          const settlement = new Settlement().refused(error).warn(this.options);
          if (settlement.refusal != null) throw error;
        } finally {
          this.holding.settle(next.held);
          await next.held.guard.stop();
        }
      },
      idleSleepMs: this.options.idleSleepMs,
      maxClaimSize: workerBatchSize(this.options, this.workflow.client.flowManyBatchLimit),
      maxIdleSleepMs: this.options.maxIdleSleepMs,
      pauses: new ServerPauses(this.options),
      refillPartialClaims: true,
      refillDelayMs: this.options.refillDelayMs,
      signal: options.signal
    });
  }

  /** Hold the Flows of a claim, each for as long as the state it is in says. */
  private holdJobs(
    jobs: readonly (FlowRecord | ClaimedItem)[],
    claim: WorkflowClaim,
    states: readonly ResolvedWorkflowState[]
  ): HeldWorkflowJob[] {
    const routes = jobs.map((job) => routeWorkflowJob(job, claim, states, this.options));
    const held = this.holding.hold(jobs.map((job, index) => new LeaseRenewalGuard(
      this.workflow.client,
      job,
      workerLeaseMs(this.options, routes[index]?.registration.leaseMs ?? claim.leaseMs),
      this.options,
      claim.leaseMs
    )));
    return jobs.flatMap((job, index) => {
      const holding = held[index];
      const route = routes[index];
      return holding == null || route == null ? [] : [{ held: holding, job, route }];
    });
  }

  private resolveStates(): ResolvedWorkflowState[] {
    return resolveWorkflowStates(
      this.options.states ?? this.workflow.stateNames(),
      (stateName) => this.workflow.stateRegistration(stateName)
    );
  }

  private async claim(
    claim: WorkflowClaim,
    limit: number,
    useBlocking: boolean,
    singleSlice: boolean,
    splitClaim = false
  ): Promise<(FlowRecord | ClaimedItem)[]> {
    const claimConfig = this.options.signal == null
      ? { ...this.options, signal: this.holding.signal() }
      : this.options;
    const worker = this.options.worker ?? this.poolCoordinator?.worker ?? this.workflow.defaultWorker;
    return await claimWithDrainableBlock(
      claimConfig,
      useBlocking,
      singleSlice,
      () => this.holding.draining || workerSignalAborted(this.options.signal),
      async (blockMs) => {
        try {
          return await claimWithinLimit(
            limit,
            async (size) => await this.workflow.client.claimDue(
              this.workflow.type,
              workflowClaimOptions(
                claim,
                this.options,
                worker,
                size,
                blockMs,
                this.poolCoordinator?.assignedPartitions,
                splitClaim
              )
            ),
            async () => await waitForRoom(blockMs, claimConfig.signal)
          );
        } catch (error) {
          if (this.activeLoginKeeper?.handleAuthFailure(error) === true) return [];
          throw error;
        }
      }
    );
  }

  private async applyJob({ held, job, route }: HeldWorkflowJob): Promise<boolean> {
    held.guard.throwIfLost();
    return await executeWorkflowJob(
      this.workflow,
      this.options,
      job,
      route.registration,
      held.guard,
      () => this.holding.settle(held),
      (rotated) => this.holding.releaseRotated(rotated)
    );
  }
}

function emptyResult(): WorkflowWorkerResult {
  return { applied: 0, claimCalls: 0, claimed: 0, emptyClaims: 0, lost: 0 };
}

function asError(value: unknown): Error {
  return value instanceof Error ? value : new Error("workflow worker failed", { cause: value });
}
