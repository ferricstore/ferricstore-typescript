import net from "node:net";
import tls from "node:tls";
import { Buffer } from "node:buffer";
import { FerricStoreError, OverloadedError, RequestTimeoutError, classifyServerError, requestNotSentError } from "./errors.js";
import { possiblySentConnectionClosedError, unsentConnectionClosedError } from "./adapter-connection-errors.js";
import { booleanResponse, field, setLongTimeout, type Command, type CommandArgument } from "./internal.js";
import { flowControlLimits, normalizeHeartbeatInterval, normalizeNonNegativeInteger, normalizePositiveLimit } from "./native-connection.js";
import { NativeFlowControl } from "./native-flow-control.js";
import { NativeHeartbeat } from "./native-heartbeat.js";
import { DEFAULT_MAX_FRAME_BYTES, OPCODES, buildProtocolCommand, type ProtocolCommand } from "./protocol.js";
import { FlowPushRegistry } from "./native-push-registry.js";
import type { FlowPushSubscription, OpenFlowPushOptions } from "./native-push-subscription.js";
import type { ExecutePipelineOptions } from "./pipeline-execution.js";
import type { CommandExecutor, NativeAdapterOptions, NativeProtocolEvent } from "./adapter-types.js";
import { DEFAULT_MAX_CHUNK_BYTES, DEFAULT_MAX_CHUNK_FRAMES, DEFAULT_MAX_PENDING_CONTROL_REQUESTS, DEFAULT_MAX_QUEUED_REQUESTS, DEFAULT_MAX_QUEUED_WRITE_BYTES, DEFAULT_MAX_RESPONSE_BYTES } from "./native-adapter-config.js";
import { bootstrapNativeAdapter } from "./native-adapter-bootstrap.js";
import { executeNativeFusedPipeline, executeNativePipeline } from "./native-pipeline-execution.js";
import { pendingRequest, type PendingRequest } from "./native-pending-request.js";
import { nativeResponseTimeoutMs, timeoutNativePendingRequest } from "./native-pending-timeout.js";
import { NativeChunkAssembler } from "./native-chunk-assembler.js";
import { NativeResponseHandler } from "./native-response-handler.js";
import { NativeRequestScheduler, maxDataLanesForServer } from "./native-request-scheduler.js";
import { NativeWriteQueue } from "./native-write-queue.js";
import { NativeConnectionCapabilities } from "./native-connection-capabilities.js";
import { compactResponseOpcodeSupports } from "./native-negotiation.js";
import { nativeStartupPayload } from "./native-startup-payload.js";
import { withFlowQueryDeadline } from "./flow-query-deadline.js";
import { encodeNativeRequest, prepareNativeCommand, prepareNativeProtocolCommand } from "./native-command-preparation.js";
import { recordStartupServerClock } from "./client-runtime-meta.js";
/**
 * One native connection to one server, without reconnecting.
 *
 * {@link FerricStoreClient.fromUrl} makes and renews these for you. Use it directly when you need a
 * single fixed connection: for push subscriptions, transactions with `MULTI` and `EXEC`, or to
 * listen to a channel.
 *
 * @example A transaction on one connection
 * ```ts
 * const connection = await NativeAdapter.fromUrl("ferric://127.0.0.1:6388");
 * try {
 *   await connection.executeCommand("MULTI");
 *   await connection.executeCommand("DECR", "stock:book-7");
 *   await connection.executeCommand("INCR", "sold:book-7");
 *   await connection.executeCommand("EXEC");
 * } finally {
 *   await connection.close();
 * }
 * ```
 */
export class NativeAdapter implements CommandExecutor {
  private readonly socket: net.Socket | tls.TLSSocket;
  private readonly pending = new Map<bigint, PendingRequest>();
  private readonly pushRegistry = new FlowPushRegistry();
  private readonly flowControl: NativeFlowControl;
  private readonly closedWaiters = new Set<() => void>();
  private readonly chunkAssembler: NativeChunkAssembler;
  private closed = false;
  private readonly capabilities: NativeConnectionCapabilities;
  private protocolLanes: number;
  private maxPipelineCommands = Number.MAX_SAFE_INTEGER;
  private pendingControlRequests = 0;
  private readonly maxPendingControlRequests: number;
  private readonly heartbeat: NativeHeartbeat;
  private readonly heartbeatIntervalMs: number | undefined;
  private readonly responseHandler: NativeResponseHandler;
  private readonly requestScheduler = new NativeRequestScheduler();
  private readonly timeoutMs: number;
  private draining = false;
  private readonly writeQueue: NativeWriteQueue;
  private constructor(
    socket: net.Socket | tls.TLSSocket,
    timeoutMs: number,
    protocolLanes: number,
    maxChunkBytes: number,
    maxChunkFrames: number,
    maxFrameBytes: number,
    maxResponseBytes: number,
    maxPendingControlRequests: number,
    maxQueuedRequests: number,
    heartbeatIntervalMs?: number,
    onEvent?: (event: NativeProtocolEvent) => unknown,
    maxQueuedWriteBytes = DEFAULT_MAX_QUEUED_WRITE_BYTES
  ) {
    this.socket = socket;
    const normalizedMaxChunkBytes = normalizePositiveLimit(maxChunkBytes, DEFAULT_MAX_CHUNK_BYTES);
    const normalizedMaxChunkFrames = normalizePositiveLimit(maxChunkFrames, DEFAULT_MAX_CHUNK_FRAMES);
    const normalizedMaxFrameBytes = normalizePositiveLimit(maxFrameBytes, DEFAULT_MAX_FRAME_BYTES);
    this.capabilities = new NativeConnectionCapabilities(normalizedMaxFrameBytes);
    const normalizedMaxResponseBytes = normalizePositiveLimit(maxResponseBytes, DEFAULT_MAX_RESPONSE_BYTES);
    this.chunkAssembler = new NativeChunkAssembler(
      normalizedMaxChunkBytes,
      normalizedMaxChunkFrames,
      normalizedMaxResponseBytes
    );
    this.maxPendingControlRequests = normalizePositiveLimit(
      maxPendingControlRequests,
      DEFAULT_MAX_PENDING_CONTROL_REQUESTS
    );
    this.flowControl = new NativeFlowControl(
      normalizeNonNegativeInteger(maxQueuedRequests, DEFAULT_MAX_QUEUED_REQUESTS)
    );
    this.writeQueue = new NativeWriteQueue(
      socket,
      normalizeNonNegativeInteger(maxQueuedWriteBytes, DEFAULT_MAX_QUEUED_WRITE_BYTES),
      () => this.closed,
      (requestId) => this.pending.has(requestId) || this.pushRegistry.consumeNoReplyWrite(requestId),
      (requestId, error) => this.takePending(requestId)?.reject(error)
    );
    this.timeoutMs = normalizePositiveLimit(timeoutMs, 30_000);
    this.protocolLanes = normalizePositiveLimit(protocolLanes, 8);
    this.heartbeatIntervalMs = normalizeHeartbeatInterval(heartbeatIntervalMs);
    this.heartbeat = new NativeHeartbeat(
      this.heartbeatIntervalMs,
      async () => { await this.request(buildProtocolCommand(["PING"], this.capabilities.requestFrameBytes), true); },
      (error) => {
        this.failAll(new FerricStoreError("FerricStore protocol heartbeat failed", { cause: error }), true);
        this.socket.destroy();
      }
    );
    this.responseHandler = new NativeResponseHandler({
      applyFlowControlLimits: (value) => this.applyFlowControlLimits(value),
      beginDraining: () => this.beginDraining(),
      chunkAssembler: this.chunkAssembler,
      compactResponseOpcodes: () => this.capabilities.compactResponseOpcodes,
      destroy: (error) => this.socket.destroy(error),
      failAll: (reason, connectionClosed, message) => this.failAll(reason, connectionClosed, message),
      heartbeat: this.heartbeat,
      maxChunkBytes: normalizedMaxChunkBytes,
      maxChunkFrames: normalizedMaxChunkFrames,
      maxFrameBytes: normalizedMaxFrameBytes,
      maxResponseBytes: normalizedMaxResponseBytes,
      onEvent,
      onPushBatch: (batch) => this.pushRegistry.handleBatch(batch),
      pause: () => this.socket.pause(),
      pending: this.pending,
      resume: () => this.socket.resume(),
      takePending: (requestId) => this.takePending(requestId)
    });
    this.socket.on("data", (chunk: Buffer) => this.responseHandler.onData(chunk));
    this.socket.on("error", (error) => this.failAll(error, true));
    this.socket.on("close", () => this.failAll(new FerricStoreError("FerricStore connection closed"), true));
    this.socket.on("drain", () => this.writeQueue.flush());
  }

  /**
   * Connects to one server and signs in.
   *
   * @param url - `ferric://` or, with TLS, `ferrics://`, with host and port. Ports 6388 and 6389
   *   when left out.
   * @param options - Signing in, time limits, buffers and TLS.
   * @returns The connection, ready for commands.
   * @throws An error when the server cannot be reached or refuses the user.
   * @throws `TypeError` for an option that only {@link FerricStoreClient.fromUrl} takes, such as
   *   `haRouting`.
   *
   * @example Connect with a client certificate
   * ```ts
   * import { readFile } from "node:fs/promises";
   *
   * const connection = await NativeAdapter.fromUrl("ferrics://store.example.com:6389", {
   *   tlsOptions: { ca: await readFile("ca.pem"), cert: await readFile("client.pem"), key: await readFile("client.key") }
   * });
   * ```
   */
  static async fromUrl(url: string, options: NativeAdapterOptions = {}): Promise<NativeAdapter> {
    return await bootstrapNativeAdapter(url, options, (args) => {
      const adapter = new NativeAdapter(...args);
      return {
        adapter,
        auth: async (username, password) => {
          await adapter.request({ laneId: 0, opcode: OPCODES.auth, payload: { password, username } });
          adapter.capabilities.activateAuthenticated();
        },
        close: async () => { await adapter.close(); },
        startHeartbeat: () => adapter.heartbeat.start(),
        startup: async (clientName, events) => await adapter.startup(clientName, events),
        subscribe: async (events) => await adapter.subscribe(events)
      };
    });
  }

  /** @internal Closed and GOAWAY-draining adapters must not receive new work. */
  get isUnavailable(): boolean {
    return this.closed || this.draining;
  }

  /**
   * Sends one command on this connection.
   *
   * @param args - The command name and its arguments.
   * @returns The answer, undecoded.
   * @throws {@link ConnectionClosedError} when the connection is gone. This adapter does not
   *   reconnect.
   *
   * @example Sign in as another user on a fixed connection
   * ```ts
   * const connection = await NativeAdapter.fromUrl("ferric://127.0.0.1:6388");
   * await connection.executeCommand("AUTH", "reporting", process.env.REPORTING_PASSWORD ?? "");
   * ```
   */
  async executeCommand(...args: CommandArgument[]): Promise<unknown> {
    return await this.executeCommandArgs(args);
  }

  async executeCommandArgs(args: readonly CommandArgument[]): Promise<unknown> {
    return await this.request(
      prepareNativeCommand(args, this.capabilities.requestFrameBytes, this.capabilities.featureCapabilities())
    );
  }

  /** @internal Execute raw command arguments on a topology-selected lane. */
  async executeCommandOnLane(args: readonly CommandArgument[], laneId: number): Promise<unknown> {
    return await this.executeProtocolCommand(
      prepareNativeCommand(args, this.capabilities.requestFrameBytes, this.capabilities.featureCapabilities()),
      laneId
    );
  }

  /**
   * Sends a command that is already in the form of the native protocol. For work on the SDK itself.
   *
   * @param command - The message type and its content.
   * @param laneId - The lane to use. Left out: one is chosen.
   * @returns The answer, undecoded.
   * @throws {@link ConnectionClosedError} when the connection is gone.
   *
   * @example A ping by its number
   * ```ts
   * const connection = await NativeAdapter.fromUrl("ferric://127.0.0.1:6388");
   * await connection.executeProtocolCommand({ opcode: COMMAND_OPCODES.PING, payload: {} });
   * ```
   */
  async executeProtocolCommand(command: ProtocolCommand, laneId?: number): Promise<unknown> {
    const checked = prepareNativeProtocolCommand(command, this.capabilities.featureCapabilities());
    return await this.request(laneId == null ? checked : { ...checked, laneId });
  }

  /**
   * Tells whether the server can push due Flows to this connection.
   *
   * @returns `true` when {@link openFlowPushSubscription} will work.
   *
   * @example Fall back to claiming
   * ```ts
   * const connection = await NativeAdapter.fromUrl("ferric://127.0.0.1:6388");
   * if (!connection.supportsFlowPushDelivery()) console.log("claim with claimDue instead");
   * ```
   */
  supportsFlowPushDelivery(): boolean {
    return compactResponseOpcodeSupports(this.capabilities.compactResponseOpcodes, "flow_push_batch_v1", OPCODES.flowPushBatch);
  }

  /**
   * Asks the server to send due Flows to this connection as soon as there are any.
   *
   * A worker that claims asks again and again; here the server sends each Flow when it becomes due.
   * The server never sends more than you gave credits for. Pushed Flows are claimed: you hold their
   * lease and must complete, retry or fail them.
   *
   * @param options - What to claim, and how much at once.
   * @returns The subscription.
   * @throws {@link FerricStoreError} when the server has no push delivery.
   *
   * @example Receive e-mail jobs, ten at a time
   * ```ts
   * const connection = await NativeAdapter.fromUrl("ferric://127.0.0.1:6388");
   * const jobs = await connection.openFlowPushSubscription({
   *   claimCommand: ["FLOW.CLAIM_DUE", "email", "STATE", "queued", "WORKER", "mailer-1", "LEASE_MS", 30_000, "LIMIT", 10, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"],
   *   initialCredits: 10,
   *   maxBatch: 10
   * });
   * for await (const batch of jobs) {
   *   console.log(`${batch.length} jobs`);
   *   await jobs.grantCredits(batch.length); // ask for as many again
   * }
   * ```
   */
  async openFlowPushSubscription(options: OpenFlowPushOptions): Promise<FlowPushSubscription> {
    if (!this.supportsFlowPushDelivery()) throw new FerricStoreError("server does not support flow_push_batch_v1");
    return await this.pushRegistry.open(
      (cmd, lane) => this.executeProtocolCommand(cmd, lane), options, this.writeQueue,
      this.requestScheduler, this.timeoutMs, this.capabilities.requestFrameBytes,
      this.capabilities.featureCapabilities(), () => this.isUnavailable, this
    );
  }

  /**
   * Sends many commands together on this connection.
   *
   * @param commands - The commands.
   * @param options - How failures are reported.
   * @returns One answer per command, in the same order.
   * @throws {@link FerricStoreError} for the first failure, unless `throwOnItemError` is `false`.
   *
   * @example Two reads in one trip
   * ```ts
   * const connection = await NativeAdapter.fromUrl("ferric://127.0.0.1:6388");
   * console.log(await connection.executePipeline([["GET", "price:7"], ["GET", "stock:7"]]));
   * ```
   */
  async executePipeline(commands: readonly Command[], options: ExecutePipelineOptions = {}): Promise<unknown[]> {
    return await this.executePipelineOnLane(commands, undefined, options);
  }

  /** @internal Attempt one physical pipeline request without splitting or fallback. */
  async executeFusedPipeline(
    commands: readonly Command[],
    options: ExecutePipelineOptions = {}
  ): Promise<unknown[] | undefined> {
    return await this.executeFusedPipelineOnLane(commands, undefined, options);
  }

  /** @internal Attempt one physical pipeline request on a topology-selected lane. */
  async executeFusedPipelineOnLane(commands: readonly Command[], laneId: number | undefined, options: ExecutePipelineOptions = {}): Promise<unknown[] | undefined> {
    const supportsCompleteAndClaim = compactResponseOpcodeSupports(this.capabilities.compactResponseOpcodes, "flow_complete_and_claim_v1", OPCODES.flowCompleteAndClaim);
    return await executeNativeFusedPipeline(
      this, commands, laneId, options, this.maxPipelineCommands, this.capabilities.requestFrameBytes,
      this.capabilities.compactStreamXAdd, this.capabilities.compactPubSubPublish, supportsCompleteAndClaim,
      this.capabilities.featureCapabilities());
  }

  /** @internal Execute an ordered pipeline on a topology-selected lane. */
  async executePipelineOnLane(
    commands: readonly Command[],
    laneId: number | undefined,
    options: ExecutePipelineOptions = {}
  ): Promise<unknown[]> {
    return await executeNativePipeline(
      this, commands, laneId, options, this.maxPipelineCommands, this.capabilities.requestFrameBytes,
      this.capabilities.compactStreamXAdd, this.capabilities.compactPubSubPublish, this.capabilities.featureCapabilities());
  }

  /**
   * Closes the connection. Requests without an answer fail with {@link ConnectionClosedError}.
   *
   * @returns A promise that resolves when it is closed.
   *
   * @example Always close it
   * ```ts
   * const connection = await NativeAdapter.fromUrl("ferric://127.0.0.1:6388");
   * try {
   *   await connection.executeCommand("PING");
   * } finally {
   *   await connection.close();
   * }
   * ```
   */
  async close(): Promise<void> {
    if (this.closed) return;
    this.failAll(new FerricStoreError("FerricStore connection closed"), true);
    this.socket.destroy();
  }

  private async startup(clientName?: string, events?: readonly string[]): Promise<boolean> {
    const response = await this.request({
      laneId: 0,
      opcode: OPCODES.startup,
      payload: nativeStartupPayload(clientName, events)
    });
    this.applyStartupLimits(response);
    const authRequired = field(response, "auth_required");
    const required = authRequired == null ? false : booleanResponse(authRequired);
    if (authRequired != null && !required) this.capabilities.activateAuthenticated();
    return required;
  }

  /** Ask for events after the sign-in. A server that lists none has none to send. */
  private async subscribe(events: readonly string[]): Promise<void> {
    if (!this.capabilities.events) return;
    await this.request({ laneId: 0, opcode: OPCODES.subscribeEvents, payload: { events: [...events] } });
  }

  private request(command: ProtocolCommand, allowWhileDraining = false): Promise<unknown> {
    if (this.closed || (this.draining && !allowWhileDraining)) {
      return Promise.reject(unsentConnectionClosedError());
    }
    const waitingLane = this.requestScheduler.takeWaitingLane(command);
    if (waitingLane == null) return this.requestOnLane(command);
    return this.requestOnLane({ ...command, laneId: waitingLane }, waitingLane);
  }

  private requestOnLane(command: ProtocolCommand, waitingLane?: number): Promise<unknown> {
    const assigned = this.requestScheduler.assignLane(command, this.protocolLanes);
    const laneId = assigned.laneId ?? 0;
    const responseTimeoutMs = nativeResponseTimeoutMs(assigned, this.timeoutMs);
    // FerricStore enforces advertised credits on data opcodes. Control opcodes
    // bypass the server counters, which also lets WINDOW_UPDATE reopen zero.
    if (command.opcode < OPCODES.commandExec && command.opcode !== OPCODES.pipeline) {
      return this.sendAcquiredRequest(assigned, laneId, responseTimeoutMs, false, false, waitingLane);
    }
    if (this.flowControl.tryAcquire(laneId)) {
      return this.sendAcquiredRequest(assigned, laneId, responseTimeoutMs, true, false, waitingLane);
    }
    return this.waitForCreditAndSend(assigned, laneId, Date.now(), responseTimeoutMs, waitingLane);
  }

  private async waitForCreditAndSend(
    command: ProtocolCommand,
    laneId: number,
    startedAtMs: number,
    responseTimeoutMs: number | undefined,
    waitingLane?: number
  ): Promise<unknown> {
    try {
      await this.flowControl.wait(laneId, Math.min(this.timeoutMs, responseTimeoutMs ?? this.timeoutMs));
    } catch (error) {
      this.giveBackWaitingLane(waitingLane);
      throw error;
    }
    if (this.closed || this.draining) {
      this.flowControl.release(laneId);
      this.giveBackWaitingLane(waitingLane);
      throw unsentConnectionClosedError();
    }
    const remainingMs = responseTimeoutMs == null
      ? undefined
      : responseTimeoutMs - (Date.now() - startedAtMs);
    if (remainingMs != null && remainingMs <= 0) {
      this.flowControl.release(laneId);
      this.giveBackWaitingLane(waitingLane);
      throw new RequestTimeoutError(responseTimeoutMs ?? this.timeoutMs, "unsent");
    }
    return await this.sendAcquiredRequest(command, laneId, remainingMs, true, false, waitingLane);
  }

  private sendAcquiredRequest(
    command: ProtocolCommand,
    laneId: number,
    timeoutMs: number | undefined,
    hasFlowControlCredit = true,
    admitted = false,
    waitingLane?: number
  ): Promise<unknown> {
    if (!hasFlowControlCredit && this.pendingControlRequests >= this.maxPendingControlRequests) {
      this.giveBackWaitingLane(waitingLane);
      return Promise.reject(new OverloadedError(
        "FerricStore client control request limit is full",
        { reason: "client_control_requests_full" }
      ));
    }
    // Behind socket backpressure a data request waits for room before it
    // encodes its frame, within its own timeout; control frames never wait.
    const room = hasFlowControlCredit && !admitted ? this.writeQueue.room(timeoutMs) : undefined;
    if (room != null) {
      return room.then(
        (waited) => this.sendAcquiredRequest(
          command,
          laneId,
          timeoutMs == null ? undefined : Math.max(1, timeoutMs - waited),
          true,
          true,
          waitingLane
        ),
        (error: unknown) => {
          this.flowControl.release(laneId);
          this.giveBackWaitingLane(waitingLane);
          throw error;
        }
      );
    }
    if (admitted && (this.closed || this.draining)) {
      this.flowControl.release(laneId);
      this.writeQueue.admitted();
      this.giveBackWaitingLane(waitingLane);
      return Promise.reject(unsentConnectionClosedError());
    }
    let requestId: bigint;
    let frame: Buffer;
    try {
      requestId = this.requestScheduler.nextRequestId();
      frame = encodeNativeRequest(
        withFlowQueryDeadline(command, timeoutMs),
        requestId,
        this.capabilities.requestFrameBytes
      );
    } catch (error) {
      if (hasFlowControlCredit) this.flowControl.release(laneId);
      if (admitted) this.writeQueue.admitted();
      this.giveBackWaitingLane(waitingLane);
      return Promise.reject(error instanceof Error ? error : requestNotSentError(error));
    }

    return new Promise<unknown>((resolve, reject) => {
      const timer = timeoutMs == null ? undefined : setLongTimeout(() => {
        this.timeoutPending(requestId, timeoutMs);
      }, timeoutMs);
      timer?.unref();

      if (!hasFlowControlCredit) this.pendingControlRequests += 1;
      this.pending.set(
        requestId,
        pendingRequest(command, { hasFlowControlCredit, laneId, timeoutMs, timer, waitingLane }, resolve, reject)
      );
      this.writeQueue.write(requestId, frame);
      if (admitted) this.writeQueue.admitted();
    });
  }

  private giveBackWaitingLane(waitingLane: number | undefined): void {
    if (waitingLane != null) this.requestScheduler.giveBackWaitingLane(waitingLane);
  }

  private timeoutPending(requestId: bigint, timeoutMs: number): void {
    timeoutNativePendingRequest({
      discardRequest: (id) => this.chunkAssembler.discardRequest(id),
      getPending: (id) => this.pending.get(id),
      isWriteQueued: (id) => this.writeQueue.has(id),
      retireConnection: (error) => {
        this.failAll(error, true, error.message);
        this.socket.destroy(error);
      },
      takePending: (id) => this.takePending(id)
    }, requestId, timeoutMs);
  }

  private finishDrainIfIdle(): void {
    if (!this.draining || this.pending.size > 0 || this.closed) {
      return;
    }
    this.closed = true;
    this.responseHandler.stop();
    this.heartbeat.stop();
    this.flowControl.close(unsentConnectionClosedError());
    this.socket.destroy();
    this.resolveClosedWaiters();
  }

  private failAll(reason: unknown, connectionClosed = false, dispatchedMessage?: string): void {
    if (this.closed) return;
    this.closed = true;
    this.responseHandler.stop();
    this.resolveClosedWaiters();
    this.heartbeat.stop();
    const cause = reason instanceof Error ? reason : classifyServerError(String(reason), reason);
    const unsentError = unsentConnectionClosedError(cause);
    const dispatchedError = connectionClosed
      ? possiblySentConnectionClosedError(cause, dispatchedMessage)
      : cause;
    this.flowControl.close(unsentError);
    for (const [requestId, pending] of this.pending) {
      pending.lateResponseTimer?.cancel();
      if (pending.hasFlowControlCredit) this.flowControl.release(pending.laneId);
      this.giveBackWaitingLane(pending.waitingLane);
      pending.reject(this.writeQueue.has(requestId) ? unsentError : dispatchedError);
    }
    this.pending.clear();
    this.pushRegistry.failAll(dispatchedError);
    this.pendingControlRequests = 0;
    this.writeQueue.clear();
    this.chunkAssembler.clear();
  }

  /** @internal Gracefully stop new requests and close after correlated requests settle. */
  async retire(): Promise<void> {
    if (!this.closed) {
      this.beginDraining();
    }
    if (this.closed) {
      return;
    }
    await new Promise<void>((resolve) => this.closedWaiters.add(resolve));
  }

  private beginDraining(): void {
    this.draining = true;
    const unsentError = unsentConnectionClosedError();
    const possiblySentError = possiblySentConnectionClosedError();
    this.flowControl.cancelQueued(unsentError);
    this.writeQueue.rejectQueued(unsentError);
    // Reject only infinite server blocks; finite requests retain graceful drain semantics.
    for (const [requestId, pending] of [...this.pending]) {
      if (pending.indefinite) {
        const error = this.writeQueue.has(requestId) ? unsentError : possiblySentError;
        this.takePending(requestId)?.reject(error);
      }
    }
    this.finishDrainIfIdle();
  }

  private resolveClosedWaiters(): void {
    for (const resolve of this.closedWaiters) resolve();
    this.closedWaiters.clear();
  }

  private takePending(requestId: bigint): PendingRequest | undefined {
    const pending = this.pending.get(requestId);
    if (pending == null) return undefined;
    pending.lateResponseTimer?.cancel();
    this.pending.delete(requestId);
    this.writeQueue.cancel(requestId);
    this.chunkAssembler.discardRequest(requestId);
    if (pending.hasFlowControlCredit) this.flowControl.release(pending.laneId);
    else this.pendingControlRequests = Math.max(0, this.pendingControlRequests - 1);
    this.giveBackWaitingLane(pending.waitingLane);
    this.finishDrainIfIdle();
    return pending;
  }

  private applyFlowControlLimits(value: unknown): void {
    const limits = flowControlLimits(value);
    if (limits.connection == null && limits.lane == null) return;
    this.flowControl.updateLimits(limits.connection, limits.lane);
  }

  private applyStartupLimits(value: unknown): void {
    recordStartupServerClock(this, value);
    this.applyFlowControlLimits(value);
    const capabilities = this.capabilities.apply(value);
    if (capabilities.maxResponseBytes != null) {
      this.responseHandler.updateMaxResponseBytes(capabilities.maxResponseBytes);
    }
    if (capabilities.laneQueue != null) {
      this.flowControl.updateLaneQueueLimit(capabilities.laneQueue);
    }
    if (capabilities.lanes != null) {
      this.protocolLanes = Math.max(
        1,
        Math.min(this.protocolLanes, maxDataLanesForServer(capabilities.lanes))
      );
      this.requestScheduler.limitLanes(capabilities.lanes, this.protocolLanes);
    }
    if (capabilities.pipelineCommands != null) {
      this.maxPipelineCommands = capabilities.pipelineCommands;
    }
  }
}
