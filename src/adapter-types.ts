import type { ConnectionOptions } from "node:tls";
import type { Command, CommandArgument } from "./internal.js";
import type { ExecutePipelineOptions } from "./pipeline-execution.js";
import type { EndpointPolicy, RoutingEndpoint, RoutingRoute, RoutingTopology } from "./topology.js";

/**
 * What a client needs to send commands: a connection, a pool, or your own test double.
 *
 * Only {@link executeCommand} is required. Pass an implementation to
 * `new FerricStoreClient(executor)`
 * to test your code without a server, or to add logging around every command.
 *
 * @example Log every command that takes long
 * ```ts
 * function timed(inner: CommandExecutor): CommandExecutor {
 *   return {
 *     async executeCommand(...args) {
 *       const started = performance.now();
 *       try {
 *         return await inner.executeCommand(...args);
 *       } finally {
 *         if (performance.now() - started > 100) console.warn("slow", args[0]);
 *       }
 *     },
 *     close: () => inner.close?.()
 *   };
 * }
 * ```
 */
export interface CommandExecutor {
  /**
   * Sends one command and returns the server's answer undecoded.
   *
   * @param args - The command name and its arguments.
   * @returns The answer.
   * @throws An error when the server refuses the command. The client turns known ones into its own
   *   classes.
   *
   * @example A test double that answers every read with the same price
   * ```ts
   * const fake: CommandExecutor = { executeCommand: async (name) => name === "GET" ? Buffer.from("12.50") : null };
   * console.log(String(await new FerricStoreClient(fake).kv.get("price:book-7"))); // "12.50"
   * ```
   */
  executeCommand(...args: CommandArgument[]): Promise<unknown>;
  /**
   * Does the same with an array, without JavaScript's limit on the number of arguments.
   *
   * @param args - The command name and its arguments.
   * @returns The answer.
   *
   * @example Add it to a wrapper
   * ```ts
   * function wrap(inner: CommandExecutor): CommandExecutor {
   *   return {
   *     executeCommand: (...args) => inner.executeCommand(...args),
   *     executeCommandArgs: (args) => inner.executeCommandArgs?.(args) ?? inner.executeCommand(...args)
   *   };
   * }
   * ```
   */
  executeCommandArgs?(args: readonly CommandArgument[]): Promise<unknown>;
  /**
   * Sends many commands together. Without it, the client sends them one by one.
   *
   * @param commands - The commands.
   * @param options - How failures are reported, and whether order matters.
   * @returns One answer per command, in the same order.
   *
   * @example Count the pipelines of a test
   * ```ts
   * let pipelines = 0;
   * const counting: CommandExecutor = {
   *   executeCommand: async () => null,
   *   executePipeline: async (commands) => { pipelines += 1; return commands.map(() => null); }
   * };
   * ```
   */
  executePipeline?(commands: readonly Command[], options?: ExecutePipelineOptions): Promise<unknown[]>;
  /**
   * Execute all commands in one native transport request. Returning undefined guarantees that no
   * command was submitted, so the caller may fall back.
   *
   * @param commands - The commands.
   * @param options - How failures are reported.
   * @returns One answer per command, or `undefined` when it cannot be done in one request.
   *
   * @example An executor that never can
   * ```ts
   * const simple: CommandExecutor = {
   *   executeCommand: async () => null,
   *   executeFusedPipeline: async () => undefined
   * };
   * ```
   */
  executeFusedPipeline?(
    commands: readonly Command[],
    options?: ExecutePipelineOptions
  ): Promise<unknown[] | undefined>;
  /**
   * Asks the cluster again which node holds what. Only executors that follow a cluster have it.
   *
   * @returns The new map.
   *
   * @example Refresh when the executor can
   * ```ts
   * await client.executor.refreshTopology?.();
   * ```
   */
  refreshTopology?(): Promise<RoutingTopology>;
  /**
   * Tells which node holds a key. Only executors that follow a cluster have it.
   *
   * @param key - The full key.
   * @returns The node and the shard.
   *
   * @example Print the node of a key, if there is a cluster
   * ```ts
   * console.log((await client.executor.route?.("cart:user-42"))?.endpoint.host);
   * ```
   */
  route?(key: string | Buffer): Promise<RoutingRoute> | RoutingRoute;
  /**
   * Whether each command goes to the member owning its key, as a `TopologyNativeAdapterPool` does.
   * A batch over many owners is then sent per owner; otherwise it is sent whole to the one
   * endpoint.
   *
   * @returns `true` for a cluster-aware executor.
   *
   * @example Tell the client that a wrapper follows the cluster
   * ```ts
   * function named(inner: CommandExecutor): CommandExecutor {
   *   return {
   *     executeCommand: (...args) => inner.executeCommand(...args),
   *     routesByKey: () => inner.routesByKey?.() ?? false
   *   };
   * }
   * ```
   */
  routesByKey?(): Promise<boolean> | boolean;
  /**
   * Closes whatever the executor opened. The client calls it from its own `close()`.
   *
   * @example Nothing to close
   * ```ts
   * const fake: CommandExecutor = { executeCommand: async () => null, close: () => undefined };
   * ```
   */
  close?(): Promise<void> | void;
}

/**
 * A message the server sent on its own, not as an answer to a command.
 *
 * You get these in {@link NativeAdapterOptions.onEvent} for the events you asked for.
 *
 * @example Read the event's name
 * ```ts
 * function log(event: NativeProtocolEvent): void {
 *   console.log(event.opcode, event.value);
 * }
 * ```
 */
export interface NativeProtocolEvent {
  /** The flag bits of the frame, as in the native protocol. */
  readonly flags: number;
  /** The lane it came on. Management events use lane 0. */
  readonly laneId: number;
  /** The number of the message type. */
  readonly opcode: number;
  /** The decoded content, for example an object with the field `event`. */
  readonly value: unknown;
}

/**
 * How one native connection is made: signing in, time limits, buffers and TLS.
 *
 * Pass these as `nativeOptions` to {@link FerricStoreClient.fromUrl}. The defaults suit most
 * programs;
 * the first ones to look at are `username`, `password`, `clientName` and `timeoutMs`.
 *
 * @example Sign in, show a name, and give up after five seconds
 * ```ts
 * const client = await FerricStoreClient.fromUrl("ferrics://store.example.com:6389", {
 *   nativeOptions: {
 *     username: "billing-api",
 *     password: process.env.FERRICSTORE_PASSWORD,
 *     clientName: "billing-api",
 *     timeoutMs: 5_000
 *   }
 * });
 * ```
 */
export interface NativeAdapterOptions {
  /** The name an operator sees for this connection. `ferricstore-typescript` by default. */
  clientName?: string;
  /** How long connecting may take, in milliseconds. Left out: the same as `timeoutMs`. */
  connectTimeoutMs?: number;
  /**
   * Cancels connection, STARTUP, or AUTH while the native adapter is being created. It has no
   * effect afterwards.
   */
  signal?: AbortSignal;
  /**
   * How often to check a quiet connection with a ping, in milliseconds. 60,000 by default; `0` or
   * less switches it off. A check that fails closes the connection.
   */
  heartbeatIntervalMs?: number;
  /**
   * Whether the operating system checks that the other side is still there (TCP keep-alive). `true`
   * by default.
   */
  keepAlive?: boolean;
  /**
   * How long the connection must be quiet before the first of those checks, in milliseconds. 30,000
   * by default.
   */
  keepAliveInitialDelayMs?: number;
  /** The most bytes held while a large answer arrives in pieces, 64 MiB by default. */
  maxChunkBytes?: number;
  /** The most pieces held while large answers arrive, 65,536 by default. */
  maxChunkFrames?: number;
  /** The largest single message in bytes, 16 MiB by default. The server may set a lower limit. */
  maxFrameBytes?: number;
  /** The largest answer in bytes, 64 MiB by default. A larger one fails and closes the connection. */
  maxResponseBytes?: number;
  /** The most control requests waiting for an answer, 4,096 by default. */
  maxPendingControlRequests?: number;
  /**
   * The most requests that wait in this process while the server is busy, 65,536 by default. Past
   * it a request fails with {@link OverloadedError}; `0` never lets one wait.
   */
  maxQueuedRequests?: number;
  /**
   * Encoded request bytes waiting locally behind socket backpressure (default 64 MiB). Past it, a
   * request waits for room before it is encoded, within its timeout; `0` rejects it at once with
   * `OverloadedError` instead.
   */
  maxQueuedWriteBytes?: number;
  /**
   * Native management events requested during STARTUP: `GOAWAY`, `TOPOLOGY_CHANGED`,
   * `BACKPRESSURE_CHANGED`, `AUTH_INVALIDATED` or `FLOW_WAKE`. FerricStore 0.12.26 refuses events
   * on a connection that signs in with a password.
   */
  events?: readonly string[];
  /** Called with every event the server sends. Return quickly. */
  onEvent?: (event: NativeProtocolEvent) => unknown;
  /**
   * Over how many lanes the requests of one connection are spread, 8 by default. Requests on
   * different lanes do not wait for each other.
   */
  protocolLanes?: number;
  /**
   * How long to wait for an answer, in milliseconds. 30,000 by default. The waiting time of a
   * blocking command is added. Afterwards {@link RequestTimeoutError} is thrown.
   */
  timeoutMs?: number;
  /** The user to sign in as. Left out: the one in the URL, or `default` when there is a password. */
  username?: string;
  /**
   * The user's password. Left out: the one in the URL. Prefer this option to the URL, because URLs
   * end up in logs.
   */
  password?: string;
  /**
   * Node.js TLS settings for a `ferrics://` URL, such as `ca` for your own certificate authority,
   * or `cert` and `key` when the server asks for a client certificate.
   */
  tlsOptions?: ConnectionOptions;
}

/**
 * Connection options for a cluster: also which nodes to trust and how many to use at once.
 *
 * The client learns the addresses of the other nodes from the first one it reaches. These options
 * decide which of those addresses it may connect to, because it sends them your password.
 *
 * @example Trust two more hosts by name
 * ```ts
 * const client = await FerricStoreClient.fromUrls(["ferrics://fs0.example.com:6389"], {
 *   nativeOptions: { trustedHosts: ["fs1.example.com", "fs2.example.com"], warmConnections: true }
 * });
 * ```
 */
export interface TopologyNativeAdapterOptions extends NativeAdapterOptions {
  /** Which learned nodes to trust, `"seed_hosts"` by default; see {@link EndpointPolicy}. */
  endpointPolicy?: EndpointPolicy;
  /**
   * Your own check for each learned node. Return `false` to refuse it. It can only narrow the
   * policy, not widen it.
   *
   * @example Accept only the usual port
   * ```ts
   * const client = await FerricStoreClient.fromUrls(["ferric://10.0.0.1:6388"], {
   *   nativeOptions: { endpointPolicy: "any", endpointValidator: (endpoint) => endpoint.nativePort === 6388 }
   * });
   * ```
   */
  endpointValidator?: (endpoint: RoutingEndpoint) => boolean | void;
  /** Host names to trust besides the ones you connect to. */
  trustedHosts?: readonly string[];
  /** How many nodes to talk to at the same time for one call that needs several, 16 by default. */
  topologyConcurrency?: number;
  /**
   * `true` connects to every node at the start, so the first command to each does not wait. `false`
   * by default: a node is connected when it is first needed.
   */
  warmConnections?: boolean;
}

/**
 * Options accepted by FerricStoreClient.fromUrl(s), including client-side HA and reconnect policy.
 *
 * @example Follow a cluster from one known node, and retry longer
 * ```ts
 * const client = await FerricStoreClient.fromUrl("ferric://fs0.example.com:6388", {
 *   nativeOptions: {
 *     haRouting: true,
 *     seeds: ["ferric://fs1.example.com:6388"],
 *     autoReconnect: { maxRetries: 5 }
 *   }
 * });
 * ```
 */
export interface NativeClientOptions extends TopologyNativeAdapterOptions {
  /**
   * Whether to connect again after the connection is lost, or how. `true` by default. The option
   * `reconnect` of the client goes before it.
   */
  autoReconnect?: boolean | ReconnectOptions;
  /**
   * `true` makes {@link FerricStoreClient.fromUrl} follow a cluster: it learns the other nodes and
   * sends each command to the node that holds its key. `false` by default;
   * {@link FerricStoreClient.fromUrls} always does it. FerricStore 0.12.26 refuses such a client
   * when it signs in with a password.
   */
  haRouting?: boolean;
  /** More nodes to try when the first URL cannot be reached. Giving any switches cluster routing on. */
  seeds?: readonly string[];
}

/**
 * How to connect again after the connection is lost.
 *
 * A command that was certainly not sent is repeated on the new connection. One that may have
 * reached
 * the server is not: its error is thrown, and the next command uses the new connection.
 *
 * @example Survive a server restart of a few seconds
 * ```ts
 * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
 *   reconnect: { maxRetries: 10, baseDelayMs: 100, maxDelayMs: 2_000 }
 * });
 * ```
 */
export interface ReconnectOptions {
  /**
   * Wait after the first failed attempt, in milliseconds. It doubles with each further one. 25 by
   * default.
   */
  baseDelayMs?: number;
  /**
   * Adds up to this percentage at random to each wait, so that many clients do not come back at the
   * same moment. 20 by default.
   */
  jitterPct?: number;
  /** The longest wait between two attempts, in milliseconds. 1,000 by default. */
  maxDelayMs?: number;
  /** How many attempts one command may cause, 1 by default. `0` throws the error at once. */
  maxRetries?: number;
}
