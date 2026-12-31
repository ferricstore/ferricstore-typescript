import { unsentConnectionClosedError } from "./adapter-connection-errors.js";
import { FerricStoreError } from "./errors.js";
import { encodeNativeRequest } from "./native-command-preparation.js";
import { resolveNativeCapabilities, type NativeFeatureCapabilities } from "./native-feature-gates.js";
import {
  FlowPushSubscription,
  type FlowPushTransport,
  type OpenFlowPushOptions
} from "./native-push-subscription.js";
import {
  buildEffectivePushClaimCommand,
  createPushPreferenceState,
  shouldUnsubscribeUnknownSubscribeOutcome
} from "./native-push-swap.js";
import type { NativeRequestScheduler } from "./native-request-scheduler.js";
import type { NativeWriteQueue } from "./native-write-queue.js";
import {
  buildFlowPushSubscribeCommand,
  buildFlowPushUnsubscribeCommand,
  type FlowPushBatchMessage,
  type ProtocolCommand
} from "./protocol.js";
import { WorkerLoginKeeper, type LoginKeeperTarget } from "./worker-login-keeper.js";
import { WorkerPoolCoordinator } from "./worker-pool-coordinator.js";

/** @internal Per-connection registry for active push subscriptions and no-reply writes. */
export class FlowPushRegistry {
  private readonly subscriptions = new Map<bigint, FlowPushSubscription>();
  private readonly noReplyWrites = new Set<bigint>();
  private nextId = 1n;

  consumeNoReplyWrite(requestId: bigint): boolean {
    return this.noReplyWrites.delete(requestId);
  }

  unregister(subscriptionId: bigint): void {
    this.subscriptions.delete(subscriptionId);
  }

  handleBatch(batch: unknown): void {
    if (batch == null || typeof batch !== "object") return;
    const msg = batch as FlowPushBatchMessage;
    const subscription = this.subscriptions.get(msg.subscriptionId);
    if (subscription == null) return;
    if (msg.kind === "terminated") this.subscriptions.delete(msg.subscriptionId);
    subscription.enqueue(msg);
  }

  failAll(error: Error): void {
    this.noReplyWrites.clear();
    const seen = new Set<FlowPushSubscription>();
    for (const subscription of this.subscriptions.values()) {
      if (seen.has(subscription)) continue;
      seen.add(subscription);
      subscription.fail(error);
    }
    this.subscriptions.clear();
  }

  async open(
    execute: (command: ProtocolCommand, laneId?: number) => Promise<unknown>,
    options: OpenFlowPushOptions,
    writeQueue: NativeWriteQueue,
    scheduler: NativeRequestScheduler,
    timeoutMs: number,
    maxFrameBytes: number,
    capabilities: boolean | NativeFeatureCapabilities,
    isUnavailable: () => boolean,
    keeperTarget?: LoginKeeperTarget & object
  ): Promise<FlowPushSubscription> {
    const resolvedCapabilities = resolveNativeCapabilities(capabilities);
    const { state: preferenceState, validatedPool, defaultWorkerName } = createPushPreferenceState(options);
    const transport: FlowPushTransport = {
      executeProtocolCommand: execute,
      sendNoReplyProtocolCommand: (cmd, lane = 1) =>
        this.sendNoReply(cmd, lane, writeQueue, scheduler, timeoutMs, maxFrameBytes, isUnavailable),
      unregisterFlowPushSubscription: (id) => this.unregister(id)
    };
    const laneId = options.laneId ?? 1;
    const holder: { subscription?: FlowPushSubscription } = {};
    let workerPool: WorkerPoolCoordinator | undefined;
    if (validatedPool != null) {
      if (keeperTarget == null) {
        throw new FerricStoreError("workerPool requires a connection that can execute commands");
      }
      workerPool = new WorkerPoolCoordinator(keeperTarget, {
        poolOptions: validatedPool,
        workerName: defaultWorkerName,
        onWarning: options.onWarning,
        onHeartbeatAdopted: () => { holder.subscription?.notifyWorkerPoolAssignmentChanged(); }
      });
      await workerPool.start();
    }

    const initial = buildEffectivePushClaimCommand(preferenceState, workerPool?.assignedPartitions);
    const subscriptionId = this.allocateId();
    let command: ProtocolCommand;
    try {
      command = buildFlowPushSubscribeCommand(
        subscriptionId,
        options.initialCredits,
        options.maxBatch,
        initial.command,
        maxFrameBytes,
        resolvedCapabilities
      );
    } catch (error) {
      if (workerPool != null) await workerPool.stopAndLeave();
      throw error;
    }

    const subscription = new FlowPushSubscription(transport, subscriptionId, laneId);
    holder.subscription = subscription;
    subscription.configureLifecycle({
      maxBatch: options.maxBatch,
      maxFrameBytes,
      capabilities: resolvedCapabilities,
      preferenceState,
      initialPreferenceKey: initial.key,
      initialCredits: options.initialCredits,
      allocateAndRegister: (sub) => {
        const id = this.allocateId();
        this.subscriptions.set(id, sub);
        return id;
      },
      ...(workerPool == null ? {} : { workerPool }),
      ...(options.onWarning == null ? {} : { onWarning: options.onWarning })
    });
    this.subscriptions.set(subscriptionId, subscription);
    try {
      await execute(command, laneId);
    } catch (error) {
      this.subscriptions.delete(subscriptionId);
      if (shouldUnsubscribeUnknownSubscribeOutcome(error, isUnavailable)) {
        try {
          void execute(buildFlowPushUnsubscribeCommand(subscriptionId), laneId).catch(() => undefined);
        } catch {
          // Best-effort cleanup after unknown-outcome SUBSCRIBE failure.
        }
      }
      if (workerPool != null) await workerPool.stopAndLeave();
      throw error;
    }
    if (keeperTarget != null) {
      const keeper = new WorkerLoginKeeper(keeperTarget, {
        onDrain: () => { void subscription.close(); },
        onLoginExpiring: options.onLoginExpiring
      });
      subscription.attachLoginKeeper(keeper);
      keeper.start();
    }
    return subscription;
  }

  async sendNoReply(
    command: ProtocolCommand,
    laneId: number,
    writeQueue: NativeWriteQueue,
    scheduler: NativeRequestScheduler,
    timeoutMs: number,
    maxFrameBytes: number,
    isUnavailable: () => boolean
  ): Promise<void> {
    if (isUnavailable()) throw unsentConnectionClosedError();
    const room = writeQueue.room(timeoutMs);
    const admitted = room != null;
    if (room != null) await room;
    if (admitted && isUnavailable()) {
      writeQueue.admitted();
      throw unsentConnectionClosedError();
    }
    try {
      const requestId = scheduler.nextRequestId();
      const frame = encodeNativeRequest({ ...command, laneId }, requestId, maxFrameBytes);
      this.noReplyWrites.add(requestId);
      writeQueue.write(requestId, frame);
      if (!writeQueue.has(requestId)) this.noReplyWrites.delete(requestId);
    } finally {
      if (admitted) writeQueue.admitted();
    }
  }

  private allocateId(): bigint {
    const id = this.nextId;
    this.nextId += 1n;
    return id;
  }
}
