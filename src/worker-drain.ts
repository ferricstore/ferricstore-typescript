import { assertReleaseReason } from "./client-releases.js";
import type { FerricStoreClient } from "./client.js";
import { FlowNotFoundError, FlowWrongStateError, StaleLeaseError } from "./errors.js";
import { setLongTimeout } from "./internal.js";
import { unwrapPipelineResponse } from "./protocol.js";
import type { ClaimedItem } from "./types.js";
import type { LeaseRenewalGuard } from "./worker-lease-guard.js";

/** Under the 30 seconds that Kubernetes and most spot notices give. */
const DEFAULT_DRAIN_TIMEOUT_MS = 25_000;

/**
 * How a worker is stopped. For {@link QueueWorker.drain} and {@link WorkflowWorker.drain}.
 *
 * @example A spot machine that goes in two minutes
 * ```ts
 * const options: WorkerDrainOptions = { timeoutMs: 110_000, reason: "spot machine reclaimed" };
 * await queue.worker().drain(options);
 * ```
 */
export interface WorkerDrainOptions {
  /**
   * How long running handlers may take to finish, in milliseconds. 25,000 by default, which fits
   * into the 30 seconds that Kubernetes gives.
   */
  timeoutMs?: number;
  /**
   * Why, in 1 to 64 bytes. Kept in the history of each Flow that is handed back. `"drain"` by
   * default.
   */
  reason?: string;
}

/**
 * What stopping a worker did.
 *
 * @example Log it
 * ```ts
 * const result: WorkerDrainResult = await queue.worker().drain();
 * console.log(result.released, result.timedOut);
 * ```
 */
export interface WorkerDrainResult {
  /** How many claimed Flows were handed back. */
  released: number;
  /** Whether handlers were still running when the time was up. */
  timedOut: boolean;
}

/**
 * A claimed job a worker holds. One side settles it, once: the worker when its
 * handler is done, or a drain. The other side then leaves it alone.
 */
export class HeldJob {
  /** @internal */
  state: "answered" | "running" | "settled" | "waiting" = "waiting";

  constructor(readonly guard: LeaseRenewalGuard) {}
}

/** What a worker holds and runs, so that a drain can hand it back. */
export class WorkerDrain {
  private readonly active = new Set<Promise<unknown>>();
  private composed?: {
    readonly controller: AbortController;
    readonly own: AbortSignal;
    readonly signal: AbortSignal;
  };
  private controller = new AbortController();
  private current?: Promise<WorkerDrainResult>;
  private failure?: { readonly error: unknown };
  private readonly held = new Set<HeldJob>();
  private phase: "drained" | "draining" | "open" = "open";
  private reason?: string;
  private released = 0;
  private readonly releases = new Set<Promise<void>>();

  constructor(private readonly client: FerricStoreClient) {}

  get draining(): boolean {
    return this.phase !== "open";
  }

  /** Aborted by a drain, and by the worker's own signal when it has one. */
  signal(own?: AbortSignal): AbortSignal {
    if (own == null) return this.controller.signal;
    if (this.composed?.controller === this.controller && this.composed.own === own) {
      return this.composed.signal;
    }
    const signal = AbortSignal.any([own, this.controller.signal]);
    this.composed = { controller: this.controller, own, signal };
    return signal;
  }

  /** Run one claiming operation, or answer `idle` while the worker drains. */
  async track<T>(operation: () => Promise<T>, idle: T): Promise<T> {
    if (this.phase === "draining") return idle;
    if (this.phase === "drained") {
      if (this.active.size > 0) throw new Error("the drained worker still has handlers running");
      this.controller = new AbortController();
      this.composed = undefined;
      this.phase = "open";
    }
    const running = operation();
    this.active.add(running);
    try {
      return await running;
    } finally {
      try {
        await this.waitForLateReleases();
      } finally {
        this.active.delete(running);
      }
    }
  }

  /** Hold jobs claimed together. A claim that a drain overtook goes straight back. */
  hold(guards: readonly LeaseRenewalGuard[]): HeldJob[] {
    const jobs = guards.map((guard) => new HeldJob(guard));
    for (const job of jobs) this.held.add(job);
    if (this.draining) this.releaseWaiting();
    return jobs;
  }

  /** Whether the job's handler may start. */
  start(job: HeldJob): boolean {
    if (job.state !== "waiting") return false;
    job.state = "running";
    job.guard.markStarted();
    return true;
  }

  /** The handler is done and the job waits to be completed with others. */
  answer(job: HeldJob): boolean {
    if (job.state === "settled") return false;
    job.state = "answered";
    return true;
  }

  /** Whether the caller is the one to settle the job. */
  settle(job: HeldJob): boolean {
    if (job.state === "settled") return false;
    job.state = "settled";
    this.held.delete(job);
    return true;
  }

  /** Best-effort release for a lease rotated after drain stopped its guard. */
  releaseRotated(job: ClaimedItem): void {
    const reason = this.reason ?? "drain";
    const releasing = this.releaseRotatedJob(job, reason)
      .catch((error: unknown) => {
        if (this.phase === "draining") this.failure ??= { error };
      })
      .finally(() => this.releases.delete(releasing));
    this.releases.add(releasing);
  }

  async drain(
    options: WorkerDrainOptions,
    complete: (answered: readonly HeldJob[]) => Promise<void>,
    flush?: () => Promise<void>
  ): Promise<WorkerDrainResult> {
    const timeoutMs = options.timeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS;
    if (!Number.isFinite(timeoutMs) || timeoutMs < 0) {
      throw new RangeError("drain timeoutMs must be a finite number of 0 or more");
    }
    const reason = options.reason ?? "drain";
    assertReleaseReason(reason);
    if (this.current != null) return await this.current;
    this.current = this.run(timeoutMs, reason, complete, flush);
    try {
      return await this.current;
    } finally {
      this.current = undefined;
    }
  }

  private async run(
    timeoutMs: number,
    reason: string,
    complete: (answered: readonly HeldJob[]) => Promise<void>,
    flush?: () => Promise<void>
  ): Promise<WorkerDrainResult> {
    this.phase = "draining";
    this.reason = reason;
    this.released = 0;
    this.failure = undefined;
    this.controller.abort();
    this.releaseWaiting();
    const timedOut = !await settledWithin(this.active, timeoutMs);
    if (timedOut) {
      const answered = this.take("answered");
      const running = this.take("running");
      try {
        await complete(answered);
      } catch (error) {
        this.failure ??= { error };
      }
      this.release(running);
    }
    while (this.releases.size > 0) await Promise.all(this.releases);
    if (flush != null) {
      try {
        await flush();
      } catch (error) {
        this.failure ??= { error };
      }
    }
    this.phase = "drained";
    this.throwFailure();
    return { released: this.released, timedOut };
  }

  private throwFailure(): void {
    if (this.failure != null) throw this.failure.error;
  }

  private take(state: HeldJob["state"]): HeldJob[] {
    const jobs = [...this.held].filter((job) => job.state === state);
    return jobs.filter((job) => this.settle(job));
  }

  private releaseWaiting(): void {
    this.release(this.take("waiting"));
  }

  private release(jobs: readonly HeldJob[]): void {
    const limit = this.client.flowManyBatchLimit;
    for (let index = 0; index < jobs.length; index += limit) {
      const releasing = this.releaseBatch(jobs.slice(index, index + limit))
        .catch((error: unknown) => {
          this.failure ??= { error };
        })
        .finally(() => this.releases.delete(releasing));
      this.releases.add(releasing);
    }
  }

  private async waitForLateReleases(): Promise<void> {
    while (this.phase === "drained" && this.releases.size > 0) {
      await Promise.all([...this.releases]);
    }
  }

  private async releaseRotatedJob(job: ClaimedItem, reason: string): Promise<void> {
    const response = await this.client.releaseMany(undefined, [job], {
      independent: true,
      reason
    });
    for (const result of unwrapPipelineResponse(response, { throwOnItemError: false }, 1)) {
      if (!(result instanceof Error)) {
        if (this.phase === "draining") this.released += 1;
      } else if (!leaseGone(result)) {
        throw result;
      }
    }
  }

  private async releaseBatch(jobs: readonly HeldJob[]): Promise<void> {
    // A renewal that failed says little about the lease, and the server decides.
    await Promise.allSettled(jobs.map(async (job) => await job.guard.stop()));
    const response = await this.client.releaseMany(undefined, jobs.map((job) => job.guard.job), {
      independent: true,
      reason: this.reason
    });
    for (const result of unwrapPipelineResponse(response, { throwOnItemError: false }, jobs.length)) {
      if (!(result instanceof Error)) this.released += 1;
      else if (!leaseGone(result)) throw result;
    }
  }
}

function leaseGone(error: Error): boolean {
  return error instanceof StaleLeaseError ||
    error instanceof FlowNotFoundError ||
    error instanceof FlowWrongStateError;
}

/** Whether every operation, and what it started since, ended in time. */
async function settledWithin(active: ReadonlySet<Promise<unknown>>, timeoutMs: number): Promise<boolean> {
  let expired = false;
  let expire: () => void = () => undefined;
  const timeout = new Promise<void>((resolve) => {
    expire = resolve;
  });
  const timer = setLongTimeout(() => {
    expired = true;
    expire();
  }, timeoutMs);
  try {
    while (active.size > 0 && !expired) await Promise.race([Promise.allSettled(active), timeout]);
    return active.size === 0;
  } finally {
    timer.cancel();
  }
}
