import { Buffer } from "node:buffer";
import {
  executeCommandArgs,
  type CommandExecutor,
  type ExecutePipelineOptions,
  type ReconnectOptions
} from "./adapters.js";
import { ConnectionClosedError, FerricStoreError, RequestNotSentError } from "./errors.js";
import { sleep, type Command, type CommandArgument } from "./internal.js";
import { snapshotCommandArguments } from "./command-snapshot.js";
import {
  executeCommandArraysIndividually,
  pipelineFallbackOptions,
  snapshotPipelineCommands,
  snapshotPipelineOptions
} from "./pipeline-execution.js";
import { assertCommandHasStableConnectionState } from "./protocol.js";
import type { RoutingRoute, RoutingTopology } from "./topology.js";
import { isCasMutation } from "./command-retry-policy.js";
import { routesByKey } from "./executor-routing.js";
import { linkRuntimeMeta } from "./client-runtime-meta.js";
import { isPermanentAuthRejection } from "./worker-login-keeper.js";

/**
 * Wraps a connection and makes a new one when it is lost.
 *
 * {@link FerricStoreClient.fromUrl} does this for you. Use it to give an executor of your own the
 * same behaviour. Commands that belong to one connection, such as `AUTH`, are refused, because a
 * new connection would not remember them.
 *
 * @example Reconnect a connection you made by hand
 * ```ts
 * const executor = new ReconnectingExecutor(
 *   async (signal) => await NativeAdapter.fromUrl("ferric://127.0.0.1:6388", { signal }),
 *   { maxRetries: 5 }
 * );
 * await executor.ready();
 * const client = new FerricStoreClient(executor);
 * ```
 */
export class ReconnectingExecutor implements CommandExecutor {
  private readonly baseDelayMs: number;
  private closed = false;
  private closePromise?: Promise<void>;
  private readonly jitterPct: number;
  private readonly maxDelayMs: number;
  private readonly maxRetries: number;
  private readonly retryAbortController = new AbortController();
  private executorPromise: Promise<CommandExecutor>;
  private reconnectPromise?: Promise<CommandExecutor>;

  /**
   * Starts the first connection at once. Call {@link ready} to learn whether it worked.
   *
   * @param createExecutor - Makes one connection. It gets a signal that aborts when the executor is
   *   closed.
   * @param options - How often to try again and how long to wait in between.
   */
  constructor(
    private readonly createExecutor: (signal?: AbortSignal) => Promise<CommandExecutor>,
    options: ReconnectOptions = {}
  ) {
    const captured = { ...options };
    this.baseDelayMs = normalizeNonNegativeInteger(captured.baseDelayMs ?? 25, 25);
    this.maxDelayMs = Math.max(
      this.baseDelayMs,
      normalizeNonNegativeInteger(captured.maxDelayMs ?? 1_000, 1_000)
    );
    this.jitterPct = Math.min(100, normalizeNonNegativeInteger(captured.jitterPct ?? 20, 20));
    this.maxRetries = normalizeNonNegativeInteger(captured.maxRetries ?? 1, 1);
    this.executorPromise = createExecutor(this.retryAbortController.signal).then((executor) => {
      linkRuntimeMeta(this, executor);
      return executor;
    });
    void this.executorPromise.catch(() => undefined);
  }

  /**
   * Sends a command, on a new connection when the old one is gone.
   *
   * A command that was certainly not sent is repeated. One that may have been sent is not.
   *
   * @param args - The command name and its arguments.
   * @returns The answer, undecoded.
   * @throws {@link ConnectionClosedError} when the connection was lost and the command may have
   *   run.
   *
   * @example Ping through a restart of the server
   * ```ts
   * const executor = new ReconnectingExecutor(async () => await NativeAdapter.fromUrl("ferric://127.0.0.1:6388"));
   * console.log(String(await executor.executeCommand("PING")));
   * ```
   */
  async executeCommand(...args: CommandArgument[]): Promise<unknown> {
    return await this.executeCommandArgs(args);
  }

  async executeCommandArgs(args: readonly CommandArgument[]): Promise<unknown> {
    const snapshot = snapshotCommandArguments(args);
    assertCommandHasStableConnectionState(snapshot);
    const casMutation = isCasMutation(snapshot);
    return await this.withReconnect(
      (executor) => executeCommandArgs(executor, snapshot),
      casMutation ? isClosedConnectionError : isReconnectableClosedConnectionError,
      !casMutation
    );
  }

  /**
   * Waits until the first connection stands.
   *
   * @returns A promise that resolves when it does.
   * @throws The error of the first attempt when it failed.
   *
   * @example Fail at start-up instead of at the first command
   * ```ts
   * const executor = new ReconnectingExecutor(async () => await NativeAdapter.fromUrl("ferric://127.0.0.1:6388"));
   * await executor.ready();
   * ```
   */
  async ready(): Promise<void> {
    await this.executorPromise;
  }

  /**
   * Sends many commands together. A pipeline that breaks off is never repeated, because part of it
   * may have run.
   *
   * @param commands - The commands.
   * @param options - How failures are reported.
   * @returns One answer per command.
   * @throws {@link ConnectionClosedError} when the connection was lost on the way.
   *
   * @example Two reads
   * ```ts
   * const executor = new ReconnectingExecutor(async () => await NativeAdapter.fromUrl("ferric://127.0.0.1:6388"));
   * console.log(await executor.executePipeline([["GET", "price:7"], ["GET", "stock:7"]]));
   * ```
   */
  async executePipeline(
    commands: readonly Command[],
    options: ExecutePipelineOptions = {}
  ): Promise<unknown[]> {
    const snapshot = snapshotPipelineCommands(commands);
    const snapshotOptions = snapshotPipelineOptions(options) ?? {};
    for (const command of snapshot) assertCommandHasStableConnectionState(command);
    if (this.closed) throw new RequestNotSentError("FerricStore client is closed");
    const initialExecutor = await this.executorPromise;
    if (this.closed) throw new RequestNotSentError("FerricStore client is closed");
    if (initialExecutor.executePipeline == null) {
      return await executeCommandArraysIndividually(
        async (command) => await this.executeCommandArgs(command),
        snapshot,
        pipelineFallbackOptions(snapshot, snapshotOptions)
      );
    }
    try {
      return await initialExecutor.executePipeline(snapshot, snapshotOptions);
    } catch (error) {
      // A native pipeline can span requests; never replay possibly confirmed effects.
      if (!this.closed && this.maxRetries > 0 && isReconnectableClosedConnectionError(error)) {
        await this.reconnect(initialExecutor).catch(() => undefined);
      }
      throw error;
    }
  }

  async executeFusedPipeline(
    commands: readonly Command[],
    options: ExecutePipelineOptions = {}
  ): Promise<unknown[] | undefined> {
    const snapshot = snapshotPipelineCommands(commands);
    const snapshotOptions = snapshotPipelineOptions(options) ?? {};
    for (const command of snapshot) assertCommandHasStableConnectionState(command);
    if (this.closed) throw new RequestNotSentError("FerricStore client is closed");
    const initialExecutor = await this.executorPromise;
    if (this.closed) throw new RequestNotSentError("FerricStore client is closed");
    if (initialExecutor.executeFusedPipeline == null) return undefined;
    try {
      return await initialExecutor.executeFusedPipeline(snapshot, snapshotOptions);
    } catch (error) {
      if (!this.closed && this.maxRetries > 0 && isReconnectableClosedConnectionError(error)) {
        await this.reconnect(initialExecutor).catch(() => undefined);
      }
      throw error;
    }
  }

  /**
   * Reads the map of the cluster again, on a new connection when needed.
   *
   * @returns The map.
   * @throws {@link FerricStoreError} when the connection inside does not follow a cluster.
   *
   * @example With a cluster pool inside
   * ```ts
   * const executor = new ReconnectingExecutor(
   *   async () => await TopologyNativeAdapterPool.fromUrls(["ferric://10.0.0.1:6388"])
   * );
   * console.log((await executor.refreshTopology()).shardCount);
   * ```
   */
  async refreshTopology(): Promise<RoutingTopology> {
    return await this.withReconnect(async (executor) => {
      if (executor.refreshTopology == null) {
        throw new FerricStoreError("topology refresh requires a topology-aware native executor");
      }
      return await executor.refreshTopology();
    }, isReadOnlyReconnectableClosedConnectionError);
  }

  async routesByKey(): Promise<boolean> {
    const executor = await this.executorPromise.catch(() => undefined);
    return executor != null && await routesByKey(executor);
  }

  /**
   * Finds the node and shard of a key.
   *
   * @param key - The full key.
   * @returns The route.
   * @throws {@link FerricStoreError} when the connection inside does not follow a cluster.
   *
   * @example With a cluster pool inside
   * ```ts
   * const executor = new ReconnectingExecutor(
   *   async () => await TopologyNativeAdapterPool.fromUrls(["ferric://10.0.0.1:6388"])
   * );
   * console.log((await executor.route("cart:user-42")).shard);
   * ```
   */
  async route(key: string | Buffer): Promise<RoutingRoute> {
    return await this.withReconnect(async (executor) => {
      if (executor.route == null) {
        throw new FerricStoreError("route lookup requires a topology-aware native executor");
      }
      return await executor.route(key);
    }, isReadOnlyReconnectableClosedConnectionError);
  }

  /**
   * Closes the connection and stops trying to make new ones.
   *
   * @returns A promise that resolves when it is closed.
   *
   * @example When you made the executor yourself
   * ```ts
   * const executor = new ReconnectingExecutor(async () => await NativeAdapter.fromUrl("ferric://127.0.0.1:6388"));
   * await executor.close();
   * ```
   */
  async close(): Promise<void> {
    if (this.closePromise != null) {
      await this.closePromise;
      return;
    }
    this.closed = true;
    this.retryAbortController.abort(new RequestNotSentError("FerricStore client is closed"));
    const executorPromise = this.executorPromise;
    const reconnectPromise = this.reconnectPromise;
    this.closePromise = (async () => {
      let closeError: unknown;
      let closeFailed = false;
      const executor = await executorPromise.catch(() => undefined);
      try {
        await Promise.resolve(executor?.close?.());
      } catch (error) {
        closeFailed = true;
        closeError = error;
      }
      await reconnectPromise?.catch(() => undefined);
      if (closeFailed) throw closeError;
    })();
    await this.closePromise;
  }

  private async withReconnect<T>(
    operation: (executor: CommandExecutor) => Promise<T>,
    reconnectable: (error: unknown) => boolean = isReconnectableClosedConnectionError,
    replayAllowed = true
  ): Promise<T> {
    let executor = await this.executorPromise;
    let retries = 0;
    for (;;) {
      if (this.closed) throw new RequestNotSentError("FerricStore client is closed");
      try {
        return await operation(executor);
      } catch (error) {
        if (this.closed || retries >= this.maxRetries || !reconnectable(error)) throw error;
        if (!replayAllowed) {
          await this.reconnect(executor).catch(() => undefined);
          throw error;
        }
        for (;;) {
          retries += 1;
          try {
            executor = await this.reconnect(executor);
            break;
          } catch (reconnectError) {
            if (this.closed || retries >= this.maxRetries || isPermanentAuthRejection(reconnectError)) {
              throw reconnectError;
            }
            await this.waitBeforeReconnect(retries);
          }
        }
      }
    }
  }

  private async waitBeforeReconnect(failedAttempts: number): Promise<void> {
    const exponent = Math.min(30, Math.max(0, failedAttempts - 1));
    const base = Math.min(this.maxDelayMs, this.baseDelayMs * 2 ** exponent);
    const jitter = base * (this.jitterPct / 100) * Math.random();
    try {
      await sleep(Math.min(this.maxDelayMs, base + jitter), this.retryAbortController.signal);
    } catch (error) {
      if (this.closed) throw new RequestNotSentError("FerricStore client is closed", { cause: error });
      throw error;
    }
  }

  private async reconnect(staleExecutor: CommandExecutor): Promise<CommandExecutor> {
    if (this.closed) throw new RequestNotSentError("FerricStore client is closed");
    const competingReconnect = this.reconnectPromise;
    if (competingReconnect != null) return await competingReconnect;
    const observedExecutorPromise = this.executorPromise;
    const currentExecutor = await observedExecutorPromise.catch(() => undefined);
    if (this.closed) throw new RequestNotSentError("FerricStore client is closed");
    if (this.reconnectPromise != null) return await this.reconnectPromise;
    if (this.executorPromise !== observedExecutorPromise) return await this.executorPromise;
    if (currentExecutor != null && currentExecutor !== staleExecutor) return currentExecutor;
    this.reconnectPromise = (async () => {
      await Promise.resolve(staleExecutor.close?.()).catch(() => undefined);
      const nextExecutor = await this.createExecutor(this.retryAbortController.signal);
      if (this.closed) {
        await Promise.resolve(nextExecutor.close?.()).catch(() => undefined);
        throw new RequestNotSentError("FerricStore client is closed");
      }
      linkRuntimeMeta(this, nextExecutor);
      this.executorPromise = Promise.resolve(nextExecutor);
      return nextExecutor;
    })().finally(() => {
      this.reconnectPromise = undefined;
    });
    return await this.reconnectPromise;
  }
}

/**
 * Tells whether an error means "the connection was gone before the command was sent".
 *
 * Only then is it safe to repeat any command. It is what {@link ReconnectingExecutor} uses.
 *
 * @param error - Anything that was thrown.
 * @returns `true` for a {@link ConnectionClosedError} of a request that was certainly not sent.
 *
 * @example Repeat a command by hand
 * ```ts
 * try {
 *   await client.kv.incr("orders");
 * } catch (error) {
 *   if (!isReconnectableClosedConnectionError(error)) throw error;
 *   await client.kv.incr("orders");
 * }
 * ```
 */
export function isReconnectableClosedConnectionError(error: unknown): boolean {
  return error instanceof ConnectionClosedError && error.requestDisposition === "unsent";
}

function isClosedConnectionError(error: unknown): boolean {
  return error instanceof ConnectionClosedError;
}

function isReadOnlyReconnectableClosedConnectionError(error: unknown): boolean {
  const pending: unknown[] = [error];
  const seen = new Set<unknown>();
  for (let visited = 0; visited < 16 && pending.length > 0; visited += 1) {
    const current = pending.pop();
    if (isReconnectableClosedConnectionError(current)) return true;
    if (
      current == null ||
      (typeof current !== "object" && typeof current !== "function") ||
      seen.has(current)
    ) continue;
    seen.add(current);
    if (current instanceof Error && current.cause != null) pending.push(current.cause);
    if (current instanceof FerricStoreError && current.raw != null) pending.push(current.raw);
  }
  return false;
}

function normalizeNonNegativeInteger(value: number, fallback: number): number {
  return Number.isFinite(value) ? Math.max(0, Math.trunc(value)) : fallback;
}
