import type { PreferredPartitions, PreferredStates } from "./claim-preference.js";
import { FerricStoreError } from "./errors.js";
import type { Command } from "./internal.js";
import type { NativeFeatureCapabilities } from "./native-feature-gates.js";
import { PushSubCreditTracker } from "./native-push-draining.js";
import {
  applyPushPreferenceUpdate,
  buildEffectivePushClaimCommand,
  executePushPreferenceSwap,
  hasDynamicPushPreferences,
  type FlowPushPreferenceUpdate,
  type PushPreferenceState,
  type PushSwapMode,
  type PushSwapOutcome
} from "./native-push-swap.js";
import type { FlowPushBatchMessage, ProtocolCommand } from "./protocol.js";
import type { LoginExpiringEvent } from "./temporary-logins.js";
import type { WorkerPoolOptions } from "./worker-heartbeat.js";
import type { WorkerLoginKeeper } from "./worker-login-keeper.js";
import type { WorkerPoolCoordinator } from "./worker-pool-coordinator.js";

export type { FlowPushPreferenceUpdate } from "./native-push-swap.js";

/**
 * What a {@link FlowPushSubscription} needs from its connection. {@link NativeAdapter} provides it.
 *
 * You need it only to test code that uses a subscription without a server.
 *
 * @example A transport that accepts everything
 * ```ts
 * const transport: FlowPushTransport = {
 *   executeProtocolCommand: async () => null,
 *   sendNoReplyProtocolCommand: async () => undefined,
 *   unregisterFlowPushSubscription: () => undefined
 * };
 * const subscription = new FlowPushSubscription(transport, 1n, 1);
 * ```
 */
export interface FlowPushTransport {
  /**
   * Sends a message and waits for the answer.
   *
   * @param command - The message.
   * @param laneId - The lane to use.
   * @returns The answer.
   *
   * @example A transport that logs
   * ```ts
   * const send: FlowPushTransport["executeProtocolCommand"] = async (command) => { console.log(command.opcode); };
   * ```
   */
  executeProtocolCommand(command: ProtocolCommand, laneId?: number): Promise<unknown>;
  /**
   * Sends a message that gets no answer.
   *
   * @param command - The message.
   * @param laneId - The lane to use.
   * @returns A promise that resolves when the message is on its way.
   *
   * @example A transport that ignores credits
   * ```ts
   * const send: FlowPushTransport["sendNoReplyProtocolCommand"] = async () => undefined;
   * ```
   */
  sendNoReplyProtocolCommand(command: ProtocolCommand, laneId?: number): Promise<void>;
  /**
   * Stops handing pushed Flows to a subscription.
   *
   * @param subscriptionId - The number of the subscription.
   *
   * @example A transport with nothing to forget
   * ```ts
   * const forget: FlowPushTransport["unregisterFlowPushSubscription"] = () => undefined;
   * ```
   */
  unregisterFlowPushSubscription(subscriptionId: bigint): void;
}

type PushQueueItem =
  | { readonly kind: "jobs"; readonly jobs: unknown[] }
  | { readonly kind: "error"; readonly error: Error };

interface PushWaiter {
  readonly resolve: (value: unknown[] | undefined) => void;
  readonly reject: (error: Error) => void;
  timer?: NodeJS.Timeout;
}

/** @internal Lifecycle hooks attached by `FlowPushRegistry.open()`. */
export interface PushLifecycleConfig {
  readonly maxBatch: number;
  readonly maxFrameBytes: number;
  readonly capabilities: NativeFeatureCapabilities;
  readonly preferenceState: PushPreferenceState;
  readonly initialPreferenceKey: string;
  readonly initialCredits: number;
  readonly allocateAndRegister: (subscription: FlowPushSubscription) => bigint;
  readonly workerPool?: WorkerPoolCoordinator;
  readonly onWarning?: (message: string, error: unknown) => void;
  readonly maxDrainingSubscriptions?: number;
  readonly drainingSlotTimeoutMs?: number;
}

/**
 * Receives due Flows that the server sends by itself.
 *
 * Get one from {@link NativeAdapter.openFlowPushSubscription}. Read it with `for await`, or batch
 * by batch with {@link next}. After taking work, grant new credits, or the server stops sending.
 *
 * Each job is an array: id, partition key, lease token, fencing token, as in the compact answer of
 * a claim.
 *
 * @example Work on each job, then ask for the next
 * ```ts
 * async function consume(jobs: FlowPushSubscription): Promise<void> {
 *   for await (const batch of jobs) {
 *     for (const job of batch as [Buffer, Buffer, Buffer, bigint][]) console.log(String(job[0]));
 *     await jobs.grantCredits(batch.length);
 *   }
 * }
 * ```
 */
export class FlowPushSubscription {
  private readonly queue: PushQueueItem[] = [];
  private readonly waiters: PushWaiter[] = [];
  private readonly tracker: PushSubCreditTracker;
  private closedState = false;
  private closedByCaller = false;
  private loginKeeper?: WorkerLoginKeeper;
  private lifecycle?: PushLifecycleConfig;
  private currentPreferenceKey = "";
  private swapChain: Promise<void> = Promise.resolve();
  private backgroundSwapQueued = false;
  private deferredBackgroundSwap = false;
  private backgroundSwapFailureLogged = false;

  /**
   * Made by {@link NativeAdapter.openFlowPushSubscription}; call it yourself only in a test.
   *
   * @param transport - The connection.
   * @param subscriptionId - The number the client gave to the subscription.
   * @param laneId - The lane its messages use.
   */
  constructor(
    private readonly transport: FlowPushTransport,
    subscriptionId: bigint,
    private readonly laneId: number
  ) {
    this.tracker = new PushSubCreditTracker(
      transport,
      laneId,
      subscriptionId,
      () => this.closedState,
      (message, error) => this.emitWarning(message, error),
      () => this.onDrainingSlotReady()
    );
  }

  /** The number of the currently active subscription on its connection. */
  get subscriptionId(): bigint {
    return this.tracker.activeId;
  }

  /**
   * Whether the subscription has ended: closed by you, ended by the server, or its connection was
   * lost.
   */
  get closed(): boolean {
    return this.closedState;
  }

  /** @internal Attach preference-swap and worker-pool lifecycle hooks. */
  configureLifecycle(config: PushLifecycleConfig): void {
    this.lifecycle = config;
    this.currentPreferenceKey = config.initialPreferenceKey;
    this.tracker.addInitialCredits(config.initialCredits);
    this.tracker.configureLimits({
      ...(config.maxDrainingSubscriptions == null ? {} : { maxDrainingSubscriptions: config.maxDrainingSubscriptions }),
      ...(config.drainingSlotTimeoutMs == null ? {} : { drainingSlotTimeoutMs: config.drainingSlotTimeoutMs })
    });
  }

  /** @internal Override draining cap and wait timeout in unit tests. */
  configureDrainingLimits(options: {
    readonly maxDrainingSubscriptions?: number;
    readonly drainingSlotTimeoutMs?: number;
  }): void {
    this.tracker.configureLimits(options);
  }

  /** @internal Called by `NativeAdapter` when an unsolicited `0x0260` frame arrives. */
  enqueue(message: FlowPushBatchMessage): void {
    if (message.kind === "jobs") {
      this.tracker.recordDelivery(message.subscriptionId, message.jobs.length);
      this.pushItem({ kind: "jobs", jobs: message.jobs });
      return;
    }
    const closingActive = message.subscriptionId === this.tracker.activeId;
    if (closingActive) {
      this.closedState = true;
      this.deferredBackgroundSwap = false;
    }
    const activeClosed = this.tracker.handleTerminated(message.subscriptionId);
    if (!activeClosed) return;
    const keeper = this.loginKeeper;
    this.loginKeeper = undefined;
    if (keeper != null) void keeper.stop();
    const pool = this.lifecycle?.workerPool;
    if (pool != null) void pool.stopAndLeave();
    this.pushItem({ kind: "error", error: message.error });
  }

  /** @internal Attach an automatic login self-renewal keeper to this push subscription. */
  attachLoginKeeper(keeper: WorkerLoginKeeper): void {
    this.loginKeeper = keeper;
  }

  /** @internal Called by `NativeAdapter` when the connection closes. */
  fail(error: Error): void {
    this.closedState = true;
    this.deferredBackgroundSwap = false;
    this.tracker.failAll();
    const keeper = this.loginKeeper;
    this.loginKeeper = undefined;
    if (keeper != null) void keeper.stop();
    this.lifecycle?.workerPool?.stopTimer();
    this.pushItem({ kind: "error", error });
  }

  /**
   * Updates preferred partitions, preferred states, or preference window on a live subscription.
   *
   * Opens a replacement subscription with `0` initial credits and directs subsequent credit grants
   * to it while keeping the previous subscription open until its remaining credits drain. Until
   * those credits are consumed, up to that many Flows may still arrive under the old preference
   * (preferences are advisory, and draining prevents leaking leased Flows).
   *
   * @param preferences - The new preference settings.
   * @returns A promise that resolves once the replacement subscription is active.
   * @throws {@link FerricStoreError} when the subscription is closed or cannot swap.
   *
   * @example Prefer a newly loaded state on an open subscription
   * ```ts
   * async function preferRender(jobs: FlowPushSubscription): Promise<void> {
   *   await jobs.updatePreferences({ preferStates: ["render"] });
   * }
   * ```
   */
  async updatePreferences(preferences: FlowPushPreferenceUpdate): Promise<void> {
    if (this.closedState) throw new FerricStoreError("flow push subscription is closed");
    const lifecycle = this.lifecycle;
    if (lifecycle == null) {
      throw new FerricStoreError("flow push subscription does not support live preference updates");
    }
    applyPushPreferenceUpdate(lifecycle.preferenceState, preferences);
    await this.requestPreferenceSwap("explicit");
  }

  /** @internal Trigger a coalesced background preference swap on an adopted worker-pool heartbeat. */
  notifyWorkerPoolAssignmentChanged(): void {
    if (this.closedState || this.lifecycle == null) return;
    if (this.backgroundSwapQueued) return;
    this.backgroundSwapQueued = true;
    void this.requestPreferenceSwap("background").then((outcome) => {
      this.backgroundSwapQueued = false;
      if (
        outcome === "swapped"
        && !this.closedState
        && !this.deferredBackgroundSwap
        && this.hasPendingPreferenceChangeSafe()
      ) {
        queueMicrotask(() => {
          if (!this.closedState) this.notifyWorkerPoolAssignmentChanged();
        });
      }
    }, () => {
      this.backgroundSwapQueued = false;
    });
  }

  /**
   * Waits for the next batch of jobs.
   *
   * @param timeoutMs - How long to wait, in milliseconds. Left out: until something comes.
   * @returns The jobs, or `undefined` when the time is over.
   * @throws {@link FerricStoreError} when the subscription is closed or the connection was lost.
   *
   * @example Stop when nothing came for a minute
   * ```ts
   * async function drain(jobs: FlowPushSubscription): Promise<void> {
   *   for (let batch = await jobs.next(60_000); batch != null; batch = await jobs.next(60_000)) {
   *     console.log(`${batch.length} jobs`);
   *     await jobs.grantCredits(batch.length);
   *   }
   * }
   * ```
   */
  async next(timeoutMs?: number): Promise<unknown[] | undefined> {
    const queued = this.queue.shift();
    if (queued != null) {
      if (queued.kind === "jobs") return queued.jobs;
      throw queued.error;
    }
    if (this.closedState) throw new FerricStoreError("flow push subscription is closed");
    return await new Promise<unknown[] | undefined>((resolve, reject) => {
      const waiter: PushWaiter = { resolve, reject };
      if (timeoutMs != null) {
        waiter.timer = setTimeout(() => {
          const index = this.waiters.indexOf(waiter);
          if (index >= 0) this.waiters.splice(index, 1);
          resolve(undefined);
        }, timeoutMs);
        waiter.timer.unref();
      }
      this.waiters.push(waiter);
    });
  }

  /**
   * Allows the server to send this many more jobs.
   *
   * Grant as many as you finished. Without new credits the server sends nothing. If dynamic
   * preference providers changed, the subscription swaps before granting credits to the new one.
   *
   * @param credits - How many jobs to add. `0` or less does nothing.
   * @param noReply - `true`, the default, does not wait for the server's answer.
   * @returns A promise that resolves when the message is sent, or answered when `noReply` is
   *   `false`.
   * @throws {@link FerricStoreError} when the subscription is closed.
   *
   * @example One job at a time
   * ```ts
   * async function oneByOne(jobs: FlowPushSubscription): Promise<void> {
   *   for await (const [job] of jobs) {
   *     console.log(job);
   *     await jobs.grantCredits(1);
   *   }
   * }
   * ```
   */
  async grantCredits(credits: number, noReply = true): Promise<void> {
    if (this.closedState) throw new FerricStoreError("flow push subscription is closed");
    if (credits <= 0) return;
    if (this.lifecycle != null && hasDynamicPushPreferences(this.lifecycle.preferenceState)) {
      const next = buildEffectivePushClaimCommand(
        this.lifecycle.preferenceState,
        this.lifecycle.workerPool?.assignedPartitions
      );
      if (next.key !== this.currentPreferenceKey) {
        if (this.tracker.needsDrainingSlot()) {
          this.deferredBackgroundSwap = true;
        } else {
          await this.requestPreferenceSwap("explicit");
          if (this.closedState) throw new FerricStoreError("flow push subscription is closed");
        }
      }
    }
    await this.tracker.grantCreditsOnActive(credits, noReply, true);
  }

  /**
   * Ends the subscription. A `for await` loop finishes after the jobs it already has.
   *
   * Jobs that arrived but that you did not work on stay claimed until their lease runs out. When
   * `workerPool` is configured, stops heartbeats and sends a best-effort `FLOW.WORKER_LEAVE`.
   *
   * @returns A promise that resolves when the server knows.
   *
   * @example Stop on a signal from the operating system
   * ```ts
   * function stopOnSignal(jobs: FlowPushSubscription): void {
   *   process.once("SIGTERM", () => void jobs.close());
   * }
   * ```
   */
  async close(): Promise<void> {
    if (this.closedState) return;
    this.closedState = true;
    this.closedByCaller = true;
    this.deferredBackgroundSwap = false;
    const keeper = this.loginKeeper;
    this.loginKeeper = undefined;
    if (keeper != null) void keeper.stop();

    const error = new FerricStoreError("flow push subscription is closed");
    for (const waiter of this.waiters.splice(0)) {
      clearTimeout(waiter.timer);
      waiter.reject(error);
    }
    await this.tracker.closeAll();
    const pool = this.lifecycle?.workerPool;
    if (pool != null) await pool.stopAndLeave();
  }

  /**
   * Yields batches until the subscription ends. Closing it with `close()` ends the loop after the
   * batches already received; a server termination or a lost connection throws.
   *
   * @returns The batches.
   * @throws {@link FerricStoreError} when the server ends the subscription or the connection is
   *   lost.
   *
   * @example Count what arrives
   * ```ts
   * async function count(jobs: FlowPushSubscription): Promise<number> {
   *   let received = 0;
   *   for await (const batch of jobs) received += batch.length;
   *   return received;
   * }
   * ```
   */
  async *[Symbol.asyncIterator](): AsyncGenerator<unknown[], void, unknown> {
    while (!this.closedByCaller || this.queue.length > 0) {
      let batch: unknown[] | undefined;
      try {
        batch = await this.next();
      } catch (error) {
        if (this.closedByCaller && this.queue.length === 0) return;
        throw error;
      }
      if (batch != null) yield batch;
    }
  }

  private onDrainingSlotReady(): void {
    if (!this.deferredBackgroundSwap || this.closedState) return;
    this.deferredBackgroundSwap = false;
    queueMicrotask(() => {
      if (!this.closedState) this.notifyWorkerPoolAssignmentChanged();
    });
  }

  private hasPendingPreferenceChangeSafe(): boolean {
    const lifecycle = this.lifecycle;
    if (lifecycle == null) return false;
    try {
      const next = buildEffectivePushClaimCommand(
        lifecycle.preferenceState,
        lifecycle.workerPool?.assignedPartitions
      );
      return next.key !== this.currentPreferenceKey;
    } catch {
      return false;
    }
  }

  private requestPreferenceSwap(mode: PushSwapMode): Promise<PushSwapOutcome> {
    const lifecycle = this.lifecycle;
    if (lifecycle == null) return Promise.resolve("noop");
    const run = (): Promise<PushSwapOutcome> => executePushPreferenceSwap({
      laneId: this.laneId,
      maxBatch: lifecycle.maxBatch,
      maxFrameBytes: lifecycle.maxFrameBytes,
      capabilities: lifecycle.capabilities,
      preferenceState: lifecycle.preferenceState,
      workerPool: lifecycle.workerPool,
      isClosed: () => this.closedState,
      getPreferenceKey: () => this.currentPreferenceKey,
      needsDrainingSlot: () => this.tracker.needsDrainingSlot(),
      waitForDrainingSlot: () => this.tracker.waitForDrainingSlot(),
      markBackgroundSwapDeferred: () => { this.deferredBackgroundSwap = true; },
      onSwapNoopOrSucceeded: () => {
        this.backgroundSwapFailureLogged = false;
        this.deferredBackgroundSwap = false;
      },
      allocateAndRegister: () => this.tracker.registerCandidate(lifecycle.allocateAndRegister(this)),
      forgetSub: (id) => this.tracker.forgetSub(id),
      unsubscribeUnknownOutcome: (id) => this.tracker.scheduleUnknownOutcomeUnsubscribe(id),
      swapActive: (newSub, key) => {
        this.currentPreferenceKey = key;
        return this.tracker.swapActive(newSub);
      },
      keepDraining: (oldSub) => this.tracker.keepDraining(oldSub),
      unsubscribeImmediately: (oldSub) => this.tracker.unsubscribeImmediately(oldSub),
      executeProtocolCommand: (cmd, lane) => this.transport.executeProtocolCommand(cmd, lane),
      emitBackgroundSwapWarningOnce: (message, error) => {
        if (this.backgroundSwapFailureLogged) return;
        this.backgroundSwapFailureLogged = true;
        this.emitWarning(message, error);
      }
    }, mode);
    const task = this.swapChain.then(run, run);
    this.swapChain = task.then(() => undefined, () => undefined);
    return task;
  }

  private emitWarning(message: string, error: unknown): void {
    const onWarning = this.lifecycle?.onWarning;
    if (onWarning != null) {
      try { onWarning(message, error); } catch { /* isolate callback errors */ }
      return;
    }
    try {
      const detail = error instanceof Error ? error.message : String(error);
      process.emitWarning(`${message}: ${detail}`, "FerricStoreWorkerWarning");
    } catch {
      // Never allow warning formatting to escape background handlers.
    }
  }

  private pushItem(item: PushQueueItem): void {
    const waiter = this.waiters.shift();
    if (waiter != null) {
      clearTimeout(waiter.timer);
      if (item.kind === "jobs") waiter.resolve(item.jobs);
      else waiter.reject(item.error);
      return;
    }
    this.queue.push(item);
  }
}

/**
 * What a push subscription delivers, and how much at once.
 *
 * @example Two workers' worth of thumbnails
 * ```ts
 * const options: OpenFlowPushOptions = {
 *   claimCommand: ["FLOW.CLAIM_DUE", "thumbnail", "STATE", "queued", "WORKER", "gpu-1", "LEASE_MS", 60_000, "LIMIT", 2, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"],
 *   initialCredits: 2,
 *   maxBatch: 2
 * };
 * ```
 */
export interface OpenFlowPushOptions {
  /**
   * The `FLOW.CLAIM_DUE` command that says which Flows to deliver, for which worker and with which
   * lease.
   */
  readonly claimCommand: Command;
  /** How many jobs the server may send before you grant more. */
  readonly initialCredits: number;
  /** The most jobs in one batch. */
  readonly maxBatch: number;
  /** The lane of the connection to use, 1 when left out. */
  readonly laneId?: number;
  /**
   * Partitions to prefer first, or a provider re-checked when credits are granted. Cannot be
   * combined with `workerPool`.
   */
  readonly preferPartitions?: PreferredPartitions;
  /**
   * States to prefer first (`ferricstore2 0.2.18` or newer), or a provider re-checked when credits
   * are granted.
   */
  readonly preferStates?: PreferredStates;
  /** How far ahead a preferred Flow may be pulled, in milliseconds. */
  readonly preferWindowMs?: number;
  /**
   * Opt-in worker heartbeat pool membership (`ferricstore2 0.2.18` or newer). Off by default. When
   * set, the subscription swaps smoothly whenever the assigned partitions change.
   */
  readonly workerPool?: WorkerPoolOptions;
  /** Receives non-fatal warnings from periodic worker-pool heartbeats or preference swaps. */
  readonly onWarning?: (message: string, error: unknown) => void;
  /**
   * Called once when a temporary login on this connection reaches its maximum lifetime or is
   * revoked/expired and the subscription closes gracefully.
   */
  readonly onLoginExpiring?: (event: LoginExpiringEvent) => void | Promise<void>;
}
