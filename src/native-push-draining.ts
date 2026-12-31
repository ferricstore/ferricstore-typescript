import {
  ConnectionClosedError,
  FerricStoreError,
  HTTPTransportError,
  OverloadedError,
  RequestNotSentError,
  RequestTimeoutError
} from "./errors.js";
import type { PushSubscriptionState } from "./native-push-swap.js";
import {
  buildFlowPushCreditCommand,
  buildFlowPushUnsubscribeCommand,
  type ProtocolCommand
} from "./protocol.js";

/** Default cap on draining old subscriptions per `FlowPushSubscription` (server max is 64/connection). */
export const DEFAULT_MAX_DRAINING_SUBSCRIPTIONS = 16;
const DEFAULT_DRAINING_SLOT_TIMEOUT_MS = 30_000;
const MAX_CREDIT_GRANT_RETRIES = 8;

interface DrainingSlotWaiter {
  readonly resolve: (ready: boolean) => void;
  timer?: NodeJS.Timeout;
}

/** @internal Transport hooks needed by {@link PushSubCreditTracker}. */
export interface PushCreditTrackerTransport {
  readonly executeProtocolCommand: (command: ProtocolCommand, laneId?: number) => Promise<unknown>;
  readonly sendNoReplyProtocolCommand: (command: ProtocolCommand, laneId?: number) => Promise<void>;
  readonly unregisterFlowPushSubscription: (subscriptionId: bigint) => void;
}

/**
 * @internal
 *
 * Tracks per-subscription-ID credits, in-flight credit grants, draining old subscriptions,
 * draining-slot waiters, early server closures, and best-effort unsubscribes for a single
 * {@link FlowPushSubscription}.
 */
export class PushSubCreditTracker {
  private readonly subsById = new Map<bigint, PushSubscriptionState>();
  private readonly draining = new Map<bigint, PushSubscriptionState>();
  private readonly pendingUnsubscribes = new Set<Promise<void>>();
  private readonly drainingWaiters: DrainingSlotWaiter[] = [];
  private activeEntry: PushSubscriptionState;
  private maxDrainingSubscriptions = DEFAULT_MAX_DRAINING_SUBSCRIPTIONS;
  private drainingSlotTimeoutMs = DEFAULT_DRAINING_SLOT_TIMEOUT_MS;

  constructor(
    private readonly transport: PushCreditTrackerTransport,
    private readonly laneId: number,
    initialSubscriptionId: bigint,
    private readonly isClosed: () => boolean,
    private readonly emitWarning: (message: string, error: unknown) => void,
    private readonly onSlotReady: () => void
  ) {
    this.activeEntry = createSubState(initialSubscriptionId, true);
    this.subsById.set(initialSubscriptionId, this.activeEntry);
  }

  get activeId(): bigint {
    return this.activeEntry.id;
  }

  addInitialCredits(initialCredits: number): void {
    this.activeEntry.credits += initialCredits;
  }

  configureLimits(options: {
    readonly maxDrainingSubscriptions?: number;
    readonly drainingSlotTimeoutMs?: number;
  }): void {
    if (options.maxDrainingSubscriptions != null) {
      this.maxDrainingSubscriptions = options.maxDrainingSubscriptions;
    }
    if (options.drainingSlotTimeoutMs != null) {
      this.drainingSlotTimeoutMs = options.drainingSlotTimeoutMs;
    }
  }

  registerCandidate(id: bigint): PushSubscriptionState {
    const sub = createSubState(id, false);
    this.subsById.set(id, sub);
    return sub;
  }

  forgetSub(id: bigint): void {
    this.subsById.delete(id);
    this.draining.delete(id);
    this.transport.unregisterFlowPushSubscription(id);
  }

  swapActive(newSub: PushSubscriptionState): PushSubscriptionState {
    const oldSub = this.activeEntry;
    oldSub.active = false;
    newSub.active = true;
    this.activeEntry = newSub;
    return oldSub;
  }

  keepDraining(oldSub: PushSubscriptionState): void {
    this.draining.set(oldSub.id, oldSub);
  }

  recordDelivery(subscriptionId: bigint, deliveredCount: number): void {
    const sub = this.subsById.get(subscriptionId);
    if (sub == null) return;
    // Do not clamp at 0: a delivery arriving before GRANT OK goes temporarily negative
    // and GRANT OK (+n) restores exact credit conservation.
    sub.credits -= deliveredCount;
    this.maybeUnsubscribeDraining(sub);
    if (sub === this.activeEntry && sub.credits <= 0 && sub.inFlightGrants === 0) {
      this.wakeDrainingWaiters();
    }
  }

  /**
   * Handle server termination (`FLOW.PUSH.CLOSED`) for a subscription ID.
   * Returns `true` when the active subscription itself closed (meaning the outer subscription
   * must close), or `false` when a draining subscription closed early (credits are transferred
   * asynchronously to the active subscription).
   */
  handleTerminated(subscriptionId: bigint): boolean {
    const sub = this.subsById.get(subscriptionId);
    if (sub != null) sub.closedByServer = true;

    if (subscriptionId === this.activeEntry.id) {
      this.activeEntry.active = false;
      const remainingDraining = [...this.draining.values()];
      this.draining.clear();
      this.subsById.clear();
      this.wakeDrainingWaiters(true);
      for (const old of remainingDraining) {
        if (!old.closedByServer && !old.unsubscribing) {
          old.unsubscribing = true;
          this.scheduleUnsubscribe(old);
        } else {
          this.transport.unregisterFlowPushSubscription(old.id);
        }
      }
      return true;
    }

    if (sub == null) return false;
    this.draining.delete(sub.id);
    if (sub.inFlightGrants === 0) this.subsById.delete(sub.id);
    const transfer = Math.max(0, sub.credits);
    sub.credits -= transfer;
    this.wakeDrainingWaiters();
    if (transfer > 0 && !this.isClosed()) {
      this.scheduleCreditTransfer(transfer);
    }
    return false;
  }

  async grantCreditsOnActive(
    credits: number,
    noReply: boolean,
    rethrow: boolean,
    attempt = 0
  ): Promise<void> {
    if (credits <= 0) return;
    if (this.isClosed()) {
      if (rethrow) throw new FerricStoreError("flow push subscription is closed");
      return;
    }
    const target = this.activeEntry;
    target.inFlightGrants += 1;
    const command = buildFlowPushCreditCommand(target.id, credits, noReply);
    try {
      if (noReply) await this.transport.sendNoReplyProtocolCommand(command, this.laneId);
      else await this.transport.executeProtocolCommand(command, this.laneId);
    } catch (error) {
      target.inFlightGrants -= 1;
      if (target.closedByServer && target.inFlightGrants === 0) {
        this.subsById.delete(target.id);
      }
      this.maybeUnsubscribeDraining(target);
      if (target === this.activeEntry && target.credits <= 0 && target.inFlightGrants === 0) {
        this.wakeDrainingWaiters();
      }
      if (
        !this.isClosed()
        && attempt < MAX_CREDIT_GRANT_RETRIES
        && this.shouldRetryGrantOnActive(target, error)
      ) {
        await this.grantCreditsOnActive(credits, noReply, rethrow, attempt + 1);
        return;
      }
      if (rethrow) throw error;
      if (!this.isClosed()) {
        this.emitWarning("push subscription credit transfer failed", error);
      }
      return;
    }

    target.inFlightGrants -= 1;
    target.credits += credits;
    if (target.closedByServer) {
      if (target.inFlightGrants === 0) this.subsById.delete(target.id);
      const transfer = Math.max(0, target.credits);
      target.credits -= transfer;
      if (transfer > 0 && !this.isClosed()) {
        this.scheduleCreditTransfer(transfer);
      }
      return;
    }
    this.maybeUnsubscribeDraining(target);
    if (target === this.activeEntry && target.credits <= 0 && target.inFlightGrants === 0) {
      this.wakeDrainingWaiters();
    }
  }

  needsDrainingSlot(): boolean {
    return (
      this.draining.size >= this.maxDrainingSubscriptions
      && (this.activeEntry.credits > 0 || this.activeEntry.inFlightGrants > 0)
    );
  }

  waitForDrainingSlot(): Promise<boolean> {
    if (this.isClosed() || !this.needsDrainingSlot()) {
      return Promise.resolve(!this.isClosed());
    }
    return new Promise<boolean>((resolve) => {
      const waiter: DrainingSlotWaiter = { resolve };
      const timeoutMs = this.drainingSlotTimeoutMs;
      if (Number.isFinite(timeoutMs) && timeoutMs > 0) {
        waiter.timer = setTimeout(() => {
          const index = this.drainingWaiters.indexOf(waiter);
          if (index >= 0) this.drainingWaiters.splice(index, 1);
          resolve(false);
        }, timeoutMs);
        waiter.timer.unref();
      }
      this.drainingWaiters.push(waiter);
    });
  }

  async unsubscribeImmediately(sub: PushSubscriptionState): Promise<void> {
    if (sub.closedByServer || sub.unsubscribing) return;
    sub.unsubscribing = true;
    const task = this.runUnsubscribe(sub);
    this.pendingUnsubscribes.add(task);
    try {
      await task;
    } finally {
      this.pendingUnsubscribes.delete(task);
    }
  }

  /**
   * Dispatch a fire-and-forget best-effort `FLOW.PUSH.UNSUBSCRIBE` for a candidate subscription
   * whose `FLOW.PUSH.SUBSCRIBE` failed with an unknown outcome (e.g., timeout or abort).
   */
  scheduleUnknownOutcomeUnsubscribe(subscriptionId: bigint): void {
    let commandPromise: Promise<unknown>;
    try {
      commandPromise = this.transport.executeProtocolCommand(
        buildFlowPushUnsubscribeCommand(subscriptionId),
        this.laneId
      );
    } catch {
      return;
    }
    const task = commandPromise.then(() => undefined, () => undefined);
    this.pendingUnsubscribes.add(task);
    void task.finally(() => {
      this.pendingUnsubscribes.delete(task);
    });
  }

  failAll(): void {
    this.activeEntry.active = false;
    this.draining.clear();
    this.subsById.clear();
    this.wakeDrainingWaiters(true);
  }

  async closeAll(): Promise<void> {
    this.wakeDrainingWaiters(true);
    const allSubs = [...this.subsById.values()];
    const toUnsubscribe: bigint[] = [];
    for (const sub of allSubs) {
      sub.active = false;
      if (!sub.closedByServer && !sub.unsubscribing) {
        sub.unsubscribing = true;
        toUnsubscribe.push(sub.id);
      }
      this.transport.unregisterFlowPushSubscription(sub.id);
    }
    this.draining.clear();
    this.subsById.clear();

    for (const id of toUnsubscribe) {
      try {
        await this.transport.executeProtocolCommand(buildFlowPushUnsubscribeCommand(id), this.laneId);
      } catch {
        // Best-effort unsubscribe if connection or subscription already closed.
      }
    }
    if (this.pendingUnsubscribes.size > 0) {
      await Promise.allSettled([...this.pendingUnsubscribes]);
    }
  }

  private shouldRetryGrantOnActive(target: PushSubscriptionState, error: unknown): boolean {
    if (this.isClosed() || this.activeEntry.id === target.id) return false;
    if (isTransportOrTimeoutError(error)) return false;
    return target.closedByServer || isUnknownOrClosedSubscriptionError(error);
  }

  private maybeUnsubscribeDraining(sub: PushSubscriptionState): void {
    if (
      sub.active
      || sub.closedByServer
      || sub.unsubscribing
      || sub.inFlightGrants !== 0
      || sub.credits > 0
    ) {
      return;
    }
    sub.unsubscribing = true;
    this.scheduleUnsubscribe(sub);
  }

  private scheduleUnsubscribe(sub: PushSubscriptionState): void {
    const task = Promise.resolve().then(async () => {
      await this.runUnsubscribe(sub);
    });
    this.pendingUnsubscribes.add(task);
    void task.finally(() => {
      this.pendingUnsubscribes.delete(task);
    });
  }

  private async runUnsubscribe(sub: PushSubscriptionState): Promise<void> {
    try {
      await this.transport.executeProtocolCommand(
        buildFlowPushUnsubscribeCommand(sub.id),
        this.laneId
      );
    } catch {
      // Best-effort unsubscribe; old subscription or connection may already have closed.
    } finally {
      this.draining.delete(sub.id);
      if (sub.inFlightGrants === 0) {
        this.subsById.delete(sub.id);
      }
      this.transport.unregisterFlowPushSubscription(sub.id);
      this.wakeDrainingWaiters();
    }
  }

  private scheduleCreditTransfer(credits: number): void {
    if (credits <= 0 || this.isClosed()) return;
    queueMicrotask(() => {
      if (this.isClosed()) return;
      void this.grantCreditsOnActive(credits, false, false);
    });
  }

  private wakeDrainingWaiters(forceClosed = false): void {
    const closed = forceClosed || this.isClosed();
    if (!closed && this.needsDrainingSlot()) return;
    const ready = !closed;
    for (const waiter of this.drainingWaiters.splice(0)) {
      clearTimeout(waiter.timer);
      waiter.resolve(ready);
    }
    if (ready) this.onSlotReady();
  }
}

function createSubState(id: bigint, active: boolean): PushSubscriptionState {
  return {
    active,
    closedByServer: false,
    credits: 0,
    id,
    inFlightGrants: 0,
    unsubscribing: false
  };
}

function isTransportOrTimeoutError(error: unknown): boolean {
  return (
    error instanceof ConnectionClosedError
    || error instanceof RequestTimeoutError
    || error instanceof RequestNotSentError
    || error instanceof HTTPTransportError
    || error instanceof OverloadedError
  );
}

function isUnknownOrClosedSubscriptionError(error: unknown): boolean {
  if (!(error instanceof FerricStoreError) || isTransportOrTimeoutError(error)) {
    return false;
  }
  return /unknown.*subscription|subscription.*(?:closed|not found|unknown|inactive)/iu.test(
    error.message
  );
}
