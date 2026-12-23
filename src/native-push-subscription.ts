import { unsentConnectionClosedError } from "./adapter-connection-errors.js";
import { FerricStoreError } from "./errors.js";
import type { Command } from "./internal.js";
import { encodeNativeRequest } from "./native-command-preparation.js";
import type { NativeRequestScheduler } from "./native-request-scheduler.js";
import type { NativeWriteQueue } from "./native-write-queue.js";
import {
  buildFlowPushCreditCommand,
  buildFlowPushSubscribeCommand,
  buildFlowPushUnsubscribeCommand,
  type FlowPushBatchMessage,
  type ProtocolCommand
} from "./protocol.js";

export interface FlowPushTransport {
  executeProtocolCommand(command: ProtocolCommand, laneId?: number): Promise<unknown>;
  sendNoReplyProtocolCommand(command: ProtocolCommand, laneId?: number): Promise<void>;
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

/** Credit-based push subscription backed by a `NativeAdapter` (ADR-037). */
export class FlowPushSubscription {
  private readonly queue: PushQueueItem[] = [];
  private readonly waiters: PushWaiter[] = [];
  private closedState = false;
  private closedByCaller = false;

  constructor(
    private readonly transport: FlowPushTransport,
    readonly subscriptionId: bigint,
    private readonly laneId: number
  ) {}

  get closed(): boolean {
    return this.closedState;
  }

  /** @internal Called by `NativeAdapter` when an unsolicited `0x0260` frame arrives. */
  enqueue(message: FlowPushBatchMessage): void {
    if (message.kind === "jobs") {
      this.pushItem({ kind: "jobs", jobs: message.jobs });
    } else {
      this.closedState = true;
      this.pushItem({ kind: "error", error: message.error });
    }
  }

  /** @internal Called by `NativeAdapter` when the connection closes. */
  fail(error: Error): void {
    this.closedState = true;
    this.pushItem({ kind: "error", error });
  }

  async next(timeoutMs?: number): Promise<unknown[] | undefined> {
    const queued = this.queue.shift();
    if (queued != null) {
      if (queued.kind === "jobs") return queued.jobs;
      throw queued.error;
    }
    if (this.closedState) {
      throw new FerricStoreError("flow push subscription is closed");
    }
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

  async grantCredits(credits: number, noReply = true): Promise<void> {
    if (this.closedState) {
      throw new FerricStoreError("flow push subscription is closed");
    }
    if (credits <= 0) return;
    const command = buildFlowPushCreditCommand(this.subscriptionId, credits, noReply);
    if (noReply) {
      await this.transport.sendNoReplyProtocolCommand(command, this.laneId);
    } else {
      await this.transport.executeProtocolCommand(command, this.laneId);
    }
  }

  async close(): Promise<void> {
    if (this.closedState) return;
    this.closedState = true;
    this.closedByCaller = true;
    this.transport.unregisterFlowPushSubscription(this.subscriptionId);
    const error = new FerricStoreError("flow push subscription is closed");
    for (const waiter of this.waiters.splice(0)) {
      clearTimeout(waiter.timer);
      waiter.reject(error);
    }
    try {
      await this.transport.executeProtocolCommand(
        buildFlowPushUnsubscribeCommand(this.subscriptionId),
        this.laneId
      );
    } catch {
      // Best-effort unsubscribe if connection already closed.
    }
  }

  /**
   * Yields batches until the subscription ends. Closing it with `close()` ends
   * the loop after the batches already received; a server termination or a
   * lost connection throws.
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

export interface OpenFlowPushOptions {
  readonly claimCommand: Command;
  readonly initialCredits: number;
  readonly maxBatch: number;
  readonly laneId?: number;
}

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
    if (msg.kind === "terminated") {
      this.subscriptions.delete(msg.subscriptionId);
    }
    subscription.enqueue(msg);
  }

  failAll(error: Error): void {
    this.noReplyWrites.clear();
    for (const subscription of this.subscriptions.values()) {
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
    claimPreference: boolean,
    isUnavailable: () => boolean
  ): Promise<FlowPushSubscription> {
    const transport: FlowPushTransport = {
      executeProtocolCommand: execute,
      sendNoReplyProtocolCommand: (cmd, lane = 1) =>
        this.sendNoReply(cmd, lane, writeQueue, scheduler, timeoutMs, maxFrameBytes, isUnavailable),
      unregisterFlowPushSubscription: (id) => this.unregister(id)
    };
    const subscriptionId = this.nextId;
    this.nextId += 1n;
    const laneId = options.laneId ?? 1;
    const command = buildFlowPushSubscribeCommand(
      subscriptionId,
      options.initialCredits,
      options.maxBatch,
      options.claimCommand,
      maxFrameBytes,
      claimPreference
    );
    const subscription = new FlowPushSubscription(transport, subscriptionId, laneId);
    this.subscriptions.set(subscriptionId, subscription);
    try {
      await execute(command, laneId);
    } catch (error) {
      this.subscriptions.delete(subscriptionId);
      throw error;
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
      if (!writeQueue.has(requestId)) {
        this.noReplyWrites.delete(requestId);
      }
    } finally {
      if (admitted) writeQueue.admitted();
    }
  }
}
