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
import type { LoginExpiringEvent } from "./temporary-logins.js";
import { WorkerLoginKeeper, type LoginKeeperTarget } from "./worker-login-keeper.js";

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
  private closedState = false;
  private closedByCaller = false;
  private loginKeeper?: WorkerLoginKeeper;

  /**
   * Made by {@link NativeAdapter.openFlowPushSubscription}; call it yourself only in a test.
   *
   * @param transport - The connection.
   * @param subscriptionId - The number the client gave to the subscription.
   * @param laneId - The lane its messages use.
   */
  constructor(
    private readonly transport: FlowPushTransport,
    /** The number of the subscription on its connection. */
    readonly subscriptionId: bigint,
    private readonly laneId: number
  ) {}

  /**
   * Whether the subscription has ended: closed by you, ended by the server, or its connection was
   * lost.
   */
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

  /** @internal Attach an automatic login self-renewal keeper to this push subscription. */
  attachLoginKeeper(keeper: WorkerLoginKeeper): void {
    this.loginKeeper = keeper;
  }

  /** @internal Called by `NativeAdapter` when the connection closes. */
  fail(error: Error): void {
    this.closedState = true;
    const keeper = this.loginKeeper;
    this.loginKeeper = undefined;
    if (keeper != null) void keeper.stop();
    this.pushItem({ kind: "error", error });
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

  /**
   * Allows the server to send this many more jobs.
   *
   * Grant as many as you finished. Without new credits the server sends nothing.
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

  /**
   * Ends the subscription. A `for await` loop finishes after the jobs it already has.
   *
   * Jobs that arrived but that you did not work on stay claimed until their lease runs out.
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
    const keeper = this.loginKeeper;
    this.loginKeeper = undefined;
    if (keeper != null) void keeper.stop();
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
   * Called once when a temporary login on this connection reaches its maximum lifetime or is
   * revoked/expired and the subscription closes gracefully.
   */
  readonly onLoginExpiring?: (event: LoginExpiringEvent) => void | Promise<void>;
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
    isUnavailable: () => boolean,
    keeperTarget?: LoginKeeperTarget & object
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
      if (!writeQueue.has(requestId)) {
        this.noReplyWrites.delete(requestId);
      }
    } finally {
      if (admitted) writeQueue.admitted();
    }
  }
}
