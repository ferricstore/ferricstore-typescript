import { Buffer } from "node:buffer";
import type { Codec } from "./codecs.js";
import { RawCodec } from "./codecs.js";
import { maybeAutoBatchExecutor } from "./auto-batch.js";
import { ErrorMappingExecutor } from "./client-executor.js";
import { routesByKey } from "./executor-routing.js";
import { finiteNonNegativeInteger, finiteNonNegativeNumber } from "./client-helpers.js";
import type { FerricStoreClientOptions } from "./client-options.js";
import { snapshotClientOptions } from "./client-config.js";
import {
  executeCommandArraysIndividually,
  executeCommandArgs,
  pipelineFallbackOptions,
  snapshotPipelineCommands,
  snapshotPipelineOptions,
  validatePipelineResponse,
  type CommandExecutor,
  type ExecutePipelineOptions
} from "./adapters.js";
import type { Command, CommandArgument } from "./internal.js";
import type { RoutingRoute, RoutingTopology } from "./topology.js";
import type { BackpressurePolicy } from "./types.js";
import { RequestNotSentError } from "./errors.js";
import { assertAtomicKeyValueCommandSharesSlot } from "./key-slot-validation.js";
import { linkRuntimeMeta, setClientCloseSignal } from "./client-runtime-meta.js";

const DEFAULT_FLOW_MANY_BATCH_LIMIT = 1_000;

/** Resources a client stops after its executor closes, such as an embedded node. */
const owned = new WeakMap<FerricStoreClientBase, (() => Promise<void>)[]>();

/** @internal Has `client.close()` run `close` once the client's executor has closed. */
export function ownResource(client: FerricStoreClientBase, close: () => Promise<void>): void {
  const list = owned.get(client) ?? [];
  list.push(close);
  owned.set(client, list);
}
const DEFAULT_LEGACY_CLAIM_HYDRATION_CONCURRENCY = 16;

/**
 * The connection-level part of every FerricStore client: raw commands, pipelines, routing and
 * closing.
 *
 * You get these members on {@link FerricStoreClient}; there is no reason to construct this class
 * yourself.
 *
 * @example Send one command that has no method of its own
 * ```ts
 * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388");
 * try {
 *   console.log(await client.command("PING"));
 * } finally {
 *   await client.close();
 * }
 * ```
 */
export class FerricStoreClientBase {
  /**
   * What sends the commands: the connection, pool or router given to the client, wrapped with the
   * client's error mapping and automatic batching.
   */
  readonly executor: CommandExecutor;
  /**
   * Turns your values into the bytes the server stores, and back. {@link RawCodec} unless you
   * passed another one.
   */
  readonly codec: Codec;
  /**
   * How the client waits and tries again when the server says it is overloaded, with every default
   * filled in.
   */
  readonly backpressure: Required<BackpressurePolicy>;
  /**
   * The most items one bulk Flow command may carry, 1,000 by default. Larger bulk calls are split
   * into several commands.
   */
  readonly flowManyBatchLimit: number;
  /** How many Flows are read at the same time when a claim answered with ids only, 16 by default. */
  readonly legacyClaimHydrationConcurrency: number;
  /** The executor as given, before the client's own wrappers. */
  private readonly given: CommandExecutor;
  private readonly closeAbortController = new AbortController();
  private closePromise?: Promise<void>;

  /**
   * Wraps an executor you made yourself. Most programs use {@link FerricStoreClient.fromUrl} or
   * `FerricStoreClient.embedded` instead.
   *
   * @param executor - The connection, pool or test double that sends the commands. The client
   *   closes it.
   * @param options - Codec, batching and waiting rules. Left out: raw bytes, no automatic batching,
   *   8 retries on overload.
   * @throws `TypeError` when a limit is not a positive whole number.
   */
  constructor(executor: CommandExecutor, options: FerricStoreClientOptions = {}) {
    const captured = snapshotClientOptions(options);
    this.given = executor;
    linkRuntimeMeta(this, executor);
    setClientCloseSignal(this, this.closeAbortController.signal);
    this.executor = maybeAutoBatchExecutor(new ErrorMappingExecutor(executor), captured.autoBatch);
    this.codec = captured.codec ?? new RawCodec();
    this.flowManyBatchLimit = normalizeFlowManyBatchLimit(captured.flowManyBatchLimit);
    this.legacyClaimHydrationConcurrency = normalizeLegacyClaimHydrationConcurrency(
      captured.legacyClaimHydrationConcurrency
    );
    this.backpressure = {
      baseDelayMs: finiteNonNegativeInteger(captured.backpressure?.baseDelayMs, 25),
      jitterPct: finiteNonNegativeNumber(captured.backpressure?.jitterPct, 20),
      maxDelayMs: finiteNonNegativeInteger(captured.backpressure?.maxDelayMs, 1_000),
      maxRetries: finiteNonNegativeInteger(captured.backpressure?.maxRetries, 8)
    };
  }

  /**
   * Sends one command and returns the answer as the server gave it.
   *
   * Use it for a command this SDK has no method for. Text in the answer arrives as `Buffer`, and
   * your codec is not applied: encode and decode values yourself.
   *
   * @param args - The command name, followed by its arguments, each one separate.
   * @returns The server's answer, undecoded.
   * @throws {@link FerricStoreError} or one of its more specific errors when the server refuses the
   *   command.
   *
   * @example Ask which role this node has
   * ```ts
   * const role = await client.command("CLUSTER.ROLE");
   * console.log(String(role)); // "voter"
   * ```
   */
  async command(...args: CommandArgument[]): Promise<unknown> {
    assertAtomicKeyValueCommandSharesSlot(args);
    return await executeCommandArgs(this.executor, args);
  }

  /**
   * Sends one command that you already have as an array.
   *
   * It does the same as {@link command}, without JavaScript's limit on the number of arguments of a
   * call. Use it when the list can hold many thousands of items.
   *
   * @param args - The command name, followed by its arguments.
   * @returns The server's answer, undecoded.
   * @throws {@link FerricStoreError} or one of its more specific errors when the server refuses the
   *   command.
   *
   * @example Delete a long list of keys
   * ```ts
   * const removed = await client.commandArgs(["DEL", ...expiredSessionKeys]);
   * console.log(`${removed} sessions removed`);
   * ```
   */
  async commandArgs(args: readonly CommandArgument[]): Promise<unknown> {
    assertAtomicKeyValueCommandSharesSlot(args);
    return await executeCommandArgs(this.executor, args);
  }

  /**
   * Sends many commands together, so they cost about one round trip instead of one each.
   *
   * A pipeline is not a transaction: other clients' commands may run in between, and when one
   * command fails the others still run. Answers come back undecoded.
   *
   * @param commands - The commands, each an array of name and arguments.
   * @param options - Set `throwOnItemError: false` to get the failures inside the result array.
   *   Left out: the first failure is thrown, although the other commands did run.
   * @returns One answer per command, in the same order.
   * @throws {@link FerricStoreError} when a command failed and `throwOnItemError` is not `false`.
   *
   * @example Read the counters of a dashboard in one trip
   * ```ts
   * const [orders, refunds] = await client.pipeline([
   *   ["GET", "count:orders"],
   *   ["GET", "count:refunds"]
   * ]);
   * console.log(Number(orders), Number(refunds));
   * ```
   */
  async pipeline(commands: readonly Command[], options?: ExecutePipelineOptions): Promise<unknown[]> {
    const snapshot = snapshotPipelineCommands(commands);
    for (const command of snapshot) assertAtomicKeyValueCommandSharesSlot(command);
    const snapshotOptions = snapshotPipelineOptions(options);
    const results = this.executor.executePipeline != null
      ? await this.executor.executePipeline(snapshot, snapshotOptions)
      : await executeCommandArraysIndividually(
        async (command) => await this.commandArgs(command),
        snapshot,
        pipelineFallbackOptions(snapshot, snapshotOptions)
      );
    return validatePipelineResponse(results, snapshot.length);
  }

  /**
   * Closes the connections, and stops the embedded node when the client started one.
   *
   * Call it once when the program ends. Later calls wait for the same close. Commands still waiting
   * to be sent fail with {@link RequestNotSentError}. Let your workers finish first: stop them,
   * then close.
   *
   * @returns A promise that resolves when everything is closed.
   *
   * @example Close the client even when the work fails
   * ```ts
   * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388");
   * try {
   *   await client.kv.set("greeting", "hello");
   * } finally {
   *   await client.close();
   * }
   * ```
   */
  async close(): Promise<void> {
    this.closeAbortController.abort(new RequestNotSentError("FerricStore client is closed"));
    this.closePromise ??= (async () => {
      try {
        await this.executor.close?.();
      } finally {
        for (const close of owned.get(this) ?? []) await close();
      }
    })();
    await this.closePromise;
  }

  /** Aborted when the client is closed, so that waiting work stops. For the SDK's own use. */
  protected get closeSignal(): AbortSignal {
    return this.closeAbortController.signal;
  }

  /**
   * Asks the servers again which node holds which keys.
   *
   * The client does this by itself when a node answers that a key has moved. Call it after you
   * changed the cluster and want the next commands to go straight to the right node.
   *
   * @returns The new map of slots, shards and nodes.
   * @throws `Error` when the client was not made to follow a cluster.
   *
   * @example Look at the shards after adding a node
   * ```ts
   * const topology = await cluster.refreshTopology();
   * console.log(`${topology.shardCount} shards on ${topology.endpoints.size} nodes`);
   * ```
   */
  async refreshTopology(): Promise<RoutingTopology> {
    if (this.executor.refreshTopology == null) {
      throw new Error("topology refresh requires a topology-aware native executor");
    }
    return await this.executor.refreshTopology();
  }

  /** Whether commands go to the member owning their key (a topology-aware pool). */
  protected async routesByKey(): Promise<boolean> {
    return await routesByKey(this.given);
  }

  /**
   * Tells which node and shard hold a key.
   *
   * Use it to find out why one node is busy, or to check that keys you want to change together
   * share a shard. Keys with the same text in braces, such as `{order-42}`, always do.
   *
   * @param key - The full key.
   * @returns The slot, the shard and the node's address.
   * @throws `Error` when the client was not made to follow a cluster.
   *
   * @example Find the node that holds a busy key
   * ```ts
   * const route = await cluster.route("cart:user-42");
   * console.log(`shard ${route.shard}`);
   * ```
   */
  async route(key: string | Buffer): Promise<RoutingRoute> {
    if (this.executor.route == null) throw new Error("route lookup requires a topology-aware native executor");
    return await this.executor.route(key);
  }
}

function normalizeFlowManyBatchLimit(value: number | undefined): number {
  if (value == null) return DEFAULT_FLOW_MANY_BATCH_LIMIT;
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new TypeError("flowManyBatchLimit must be a positive safe integer");
  }
  return value;
}

function normalizeLegacyClaimHydrationConcurrency(value: number | undefined): number {
  if (value == null) return DEFAULT_LEGACY_CLAIM_HYDRATION_CONCURRENCY;
  if (!Number.isSafeInteger(value) || value <= 0) {
    throw new TypeError("legacyClaimHydrationConcurrency must be a positive safe integer");
  }
  return value;
}
