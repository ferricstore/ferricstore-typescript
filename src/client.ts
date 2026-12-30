import {
  append,
  appendBool,
  appendEncoded,
  appendNamedValues,
  nowMs,
  type CommandArgument
} from "./internal.js";
import { NativeAdapter } from "./adapters.js";
import { HTTPAdapter } from "./http-adapter.js";
import { ReconnectingExecutor } from "./reconnecting-executor.js";
import { TopologyNativeAdapterPool } from "./topology.js";
import {
  claimedItemFromResp,
  type ClaimedItem,
  type FencedItem,
  type FlowRecord,
  type StateMeta
} from "./types.js";

import type {
  AdvanceOptions,
  FerricStoreClientFromUrlOptions,
  StartAndClaimOptions,
  StepOptions,
  StepResult,
  StepContinueOptions,
  RunStepsItem,
  RunStepsManyOptions
} from "./client-options.js";
export type {
  FlowBatchCompletedItem,
  ClaimHydrationItem,
  AutoBatchOptions,
  AdvanceOptions,
  FerricStoreClientOptions,
  FerricStoreClientFromUrlOptions,
  CreateOptions,
  CreateManyOptions,
  StartAndClaimOptions,
  ClaimDueOptions,
  CompleteManyOptions,
  CompleteJobsAndClaimJobsResult,
  ReclaimOptions,
  FlowStateMode,
  FlowStatePolicy,
  FlowStatePolicyLike,
  FlowPolicyOptions,
  RequestContext,
  RequestContextOptions,
  InvocationCreateOptions,
  MutateOptions,
  LeaseMutationOptions,
  ExtendLeaseOptions,
  TransitionOptions,
  StepContinueOptions,
  StepOptions,
  StepResult,
  RunStepsItem,
  RunStepsManyOptions,
  FlowAdminRecord,
  FlowStatsOptions,
  AttributeQueryOptions,
  ScheduleOptions,
  ScheduleListOptions,
  ScheduleFireDueOptions,
  ScheduleFireOptions,
  ScheduleFireDueResult,
  ScheduleFireResult,
  ScheduleRecord,
  ScheduleCatchupPolicy,
  ScheduleKind,
  ScheduleOverlapPolicy,
  ScheduleState,
  EffectReserveOptions,
  EffectStatusOptions,
  EffectConfirmOptions,
  EffectFailOptions,
  EffectCompensateOptions,
  ApprovalRequestOptions,
  ApprovalListOptions,
  CircuitOpenOptions,
  BudgetReserveOptions,
  BudgetCommitOptions,
  AdminListOptions,
  LimitListOptions,
  LimitLeaseOptions,
  LimitAmountOptions,
  LimitReleaseOptions,
  GovernanceLedgerOptions,
  CompleteOptions,
  ReleaseManyOptions,
  ReleaseOptions,
  RetryOptions,
  FailOptions,
  CancelOptions,
  ReadOptions,
  HistoryOptions,
  SearchStateMeta,
  SearchOptions,
  ManagementPairs
} from "./client-options.js";

import {
  appendStateMeta,
  appendAttributes,
  appendAttributeMutations,
  appendFencedItems,
  assertManyPartitionMatches
} from "./client-helpers.js";
export { completeJobsResultError } from "./client-helpers.js";
export { ClaimHydrationError, FlowBatchError } from "./client-errors.js";
export { groupAutoPartitionItems } from "./client-grouping.js";
import { valueMGetEntries } from "./client-values.js";
import { readChildResults, type ChildGroupResults } from "./flow-child-results.js";
export { valueMGetEntries } from "./client-values.js";
import {
  nativeAdapterOptions,
  snapshotFerricUrls,
  snapshotNativeClientOptions,
  topologyNativeOptions
} from "./client-native-options.js";
import { FerricStoreProducerClient } from "./client-producer.js";
import { embeddedClient, type EmbeddedClientOptions } from "./client-embedded.js";
import { withSentPayload } from "./client-payload-hydration.js";
import { snapshotClientOptions } from "./client-config.js";
import { snapshotFencedItem, snapshotFlowManyOptions } from "./flow-many-snapshot.js";
import { advanceClaim, runDurableStep } from "./client-durable-step.js";
import { stepContinueArguments } from "./client-step-continue.js";
import { recordClientFromUrlMeta, recordClientFromUrlsMeta } from "./client-runtime-meta.js";

/**
 * Your connection to a `ferricstore2` server, and the start of everything in this SDK.
 *
 * It makes, claims and finishes Flows directly. {@link Queue} and {@link Workflow} build on it and
 * are easier for most programs. Legacy key-value helpers (`client.kv`, `client.hash`,
 * `client.lists`, and so on) remain on the class for semver compatibility, though `ferricstore2`
 * is workflow-only.
 *
 * One client serves the whole program: calls may run at the same time. Close it when the program
 * ends.
 *
 * @example Connect, store an order, read it back, close
 * ```ts
 * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
 * await client.create("order-1001", { type: "order", payload: { sku: "book-7" } });
 * console.log(await client.get("order-1001", { payload: true }));
 * await client.close();
 * ```
 */
export class FerricStoreClient extends FerricStoreProducerClient {
  /**
   * Starts a ferricstore2 node inside your program and connects to it. No server to install or run.
   *
   * Good for tests, for tools on one machine and for small services. The node is a child process
   * that stores its data in the directory you give; {@link close} stops it, and the data is there
   * at the next start. Needs the package `@ferricstore/ferricstore2` or a path to the node's
   * program.
   *
   * @param options - Where the data goes, and the settings of the node and the client.
   * @returns A connected client.
   * @throws {@link FerricStoreError} when the node does not start, for example because another one
   *   uses the directory.
   *
   * @example A queue without a server
   * ```ts
   * const client = await FerricStoreClient.embedded({ dataDir: "./flows", codec: new JsonCodec() });
   * try {
   *   await client.enqueue("email-1", { type: "email", payload: { to: "ada@example.com" } });
   * } finally {
   *   await client.close();
   * }
   * ```
   */
  static async embedded(options: EmbeddedClientOptions): Promise<FerricStoreClient> {
    return await embeddedClient(options, async (url, clientOptions) => await FerricStoreClient.fromUrl(url, clientOptions));
  }

  /**
   * Connects to a server.
   *
   * The URL decides how: `ferric://` is the fast native protocol and `ferrics://` the same with
   * TLS; `http://` and `https://` go through proxies and load balancers, without the few things
   * that need a lasting connection. A lost native connection is made again by itself.
   *
   * @param url - Such as `ferric://127.0.0.1:6388`. A native URL may contain a user name and a
   *   password.
   * @param options - The codec, and the settings of the connection.
   * @returns A connected client.
   * @throws {@link ConnectionClosedError} or a network error when the server cannot be reached.
   * @throws `TypeError` for settings that do not fit the URL.
   *
   * @example Connect with TLS and a password from the environment
   * ```ts
   * const client = await FerricStoreClient.fromUrl("ferrics://db.example.com:6389", {
   *   codec: new JsonCodec(),
   *   nativeOptions: { username: "orders-service", password: process.env.FERRICSTORE_PASSWORD }
   * });
   * ```
   */
  static async fromUrl(url: string, options: FerricStoreClientFromUrlOptions = {}): Promise<FerricStoreClient> {
    const clientOptions = snapshotClientOptions(options);
    const scheme = new URL(url).protocol;
    if (scheme === "http:" || scheme === "https:") {
      if (clientOptions.nativeOptions != null) {
        throw new TypeError("nativeOptions are not valid for an HTTP FerricStore URL");
      }
      const executor = await HTTPAdapter.fromUrl(url, clientOptions.httpOptions);
      const client = new FerricStoreClient(executor, clientOptions);
      recordClientFromUrlMeta(client, executor, url, clientOptions);
      return client;
    }
    const nativeOptions = snapshotNativeClientOptions(clientOptions.nativeOptions ?? {});
    const reconnectOptions = clientOptions.reconnect ?? nativeOptions.autoReconnect ?? true;
    const seeds = nativeOptions.seeds ?? [];
    const useTopology = nativeOptions.haRouting === true || seeds.length > 0 ||
      nativeOptions.endpointPolicy != null || nativeOptions.endpointValidator != null ||
      nativeOptions.topologyConcurrency != null || nativeOptions.trustedHosts != null ||
      nativeOptions.warmConnections != null;
    const createExecutor = async (signal?: AbortSignal) => {
      const bootstrapOptions = nativeOptionsForBootstrap(nativeOptions, signal);
      return (
        useTopology
          ? await TopologyNativeAdapterPool.fromUrls([url, ...seeds], topologyNativeOptions(bootstrapOptions))
          : await NativeAdapter.fromUrl(url, nativeAdapterOptions(bootstrapOptions))
      );
    };
    const executor = reconnectOptions === false
      ? await createExecutor()
      : new ReconnectingExecutor(createExecutor, reconnectOptions === true ? {} : reconnectOptions);
    if (executor instanceof ReconnectingExecutor) {
      await executor.ready();
    }
    const client = new FerricStoreClient(executor, clientOptions);
    recordClientFromUrlMeta(client, executor, url, clientOptions);
    return client;
  }

  /**
   * Connects to a cluster through any of several servers, and sends each command to the server that
   * owns its data.
   *
   * One address that answers is enough: the others are found from there, also after the cluster has
   * changed.
   *
   * @param urls - Some of the cluster's native URLs, at least one.
   * @param options - The codec, and the settings of the connection.
   * @returns A connected client.
   * @throws {@link ConnectionClosedError} or another error when none of the servers can be reached.
   *
   * @example Two addresses, in case one server is being restarted
   * ```ts
   * const cluster = await FerricStoreClient.fromUrls(
   *   ["ferrics://db-1.example.com:6389", "ferrics://db-2.example.com:6389"],
   *   { codec: new JsonCodec() }
   * );
   * ```
   */
  static async fromUrls(urls: readonly string[], options: FerricStoreClientFromUrlOptions = {}): Promise<FerricStoreClient> {
    const clientOptions = snapshotClientOptions(options);
    if (urls.length === 0) {
      throw new Error("FerricStoreClient.fromUrls requires at least one URL");
    }
    const seedUrls = snapshotFerricUrls(urls);
    const nativeOptions = snapshotNativeClientOptions(clientOptions.nativeOptions ?? {});
    const reconnectOptions = clientOptions.reconnect ?? nativeOptions.autoReconnect ?? true;
    const createExecutor = async (signal?: AbortSignal) => await TopologyNativeAdapterPool.fromUrls(
      seedUrls,
      topologyNativeOptions(nativeOptionsForBootstrap(nativeOptions, signal))
    );
    const executor = reconnectOptions === false
      ? await createExecutor()
      : new ReconnectingExecutor(createExecutor, reconnectOptions === true ? {} : reconnectOptions);
    if (executor instanceof ReconnectingExecutor) {
      await executor.ready();
    }
    const client = new FerricStoreClient(executor, clientOptions);
    recordClientFromUrlsMeta(client, executor, seedUrls, nativeOptions);
    return client;
  }

  /**
   * Stores a value beside your Flows and returns a reference to it.
   *
   * There are two kinds. A **shared value** has no owner: store a large input once, and let a
   * thousand Flows point at it with `valueRefs`. They must be in the value's partition, so give the
   * same `partitionKey` to both; otherwise the server refuses the Flows with "CROSSSLOT". A **named
   * value** belongs to one Flow (`ownerFlowId` and `name`) and goes when the Flow goes; use it to
   * hand a result from one step to the next.
   *
   * @param value - The value, encoded by the client's codec.
   * @param options - The kind, the partition, and how long to keep it.
   * @returns An object with `ref` (bytes; use `String(ref)`), and for a named value also `name` and
   *   `version`.
   * @throws {@link FlowAlreadyExistsError} when the named value is there with other content and
   *   `override` is not set.
   * @throws `TypeError` for a named value with a `ttlMs`.
   *
   * @example One price list for many shops
   * ```ts
   * const partitionKey = "shops";
   * const prices = { "book-7": 1_999, "pen-2": 250 };
   * const { ref } = await client.valuePut(prices, { partitionKey, ttlMs: 86_400_000 }) as { ref: Buffer };
   * await client.enqueueMany([{ id: "shop-1" }, { id: "shop-2" }], {
   *   type: "reprice",
   *   partitionKey,
   *   valueRefs: { prices: String(ref) }
   * });
   * ```
   */
  async valuePut(
    value: unknown,
    options: {
      /**
       * The partition of the Flows that use the value. Flows elsewhere cannot point at it. Left
       * out, the server chooses one, and your Flows will hardly be in it; so set it for a shared
       * value.
       */
      partitionKey?: string;
      /** The Flow the value belongs to. Goes with `name`. */
      ownerFlowId?: string;
      /** The value's name in that Flow, up to 256 bytes. */
      name?: string;
      /** `true` replaces a named value that is there. `false`, the default, refuses other content. */
      override?: boolean;
      /**
       * Remove a shared value after this time, in milliseconds. Kept for ever by default, so set
       * it.
       */
      ttlMs?: number;
      /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
      nowMs?: number;
    } = {}
  ): Promise<unknown> {
    if (options.ownerFlowId != null && options.name != null && options.ttlMs != null) {
      throw new TypeError("named Flow values cannot have a TTL");
    }
    const args: CommandArgument[] = ["FLOW.VALUE.PUT", this.codec.encode(value)];
    append(args, "NOW", options.nowMs);
    append(args, "PARTITION", options.partitionKey);
    append(args, "OWNER_FLOW_ID", options.ownerFlowId);
    append(args, "NAME", options.name);
    appendBool(args, "OVERRIDE", options.override);
    append(args, "TTL", options.ttlMs);
    return await this.commandArgs(args);
  }

  /**
   * Reads values by their references, several at once.
   *
   * @param refs - References from {@link valuePut}, or from a Flow's `payloadRef` and `valueRefs`.
   * @param options - How large a value may be.
   * @returns One entry for each reference, in order: the decoded value, or `null` when it is gone.
   *   A value larger than the limit comes as `{ ref, value_size, value_omitted: true }`.
   *
   * @example Read a payload that was too large to come with the Flow
   * ```ts
   * const film = await client.get("film-7", { payload: true });
   * if (film?.payloadOmitted && film.payloadRef) {
   *   const [script] = await client.valueMGet([film.payloadRef]);
   *   console.log(script);
   * }
   * ```
   */
  async valueMGet(refs: string[], options: {
    /** Leave out a value larger than this, in bytes. Without it every value comes whole. */
    maxBytes?: number;
  } = {}): Promise<unknown[]> {
    return (await valueMGetEntries(this, refs, options)).map((entry) =>
      entry.found ? entry.value : null
    );
  }

  /**
   * Reads how the children of a Flow ended, and what they returned.
   *
   * Call it in the step that runs after the wait of {@link spawnChildren} or
   * {@link waitForChildren}.
   *
   * @typeParam TResult - The type of the children's results after decoding. It is not checked.
   * @param parentId - The parent's id.
   * @param options - The parent's partition, and which group.
   * @returns Each child with its status, result or error. `undefined` when the parent has no such
   *   group.
   *
   * @example Join the sizes of a film
   * ```ts
   * const group = await client.childResults<{ url: string }>("film-7");
   * for (const child of group?.children ?? []) console.log(child.id, child.status, child.result?.url);
   * ```
   */
  async childResults<TResult = unknown>(parentId: string, options: {
    /** The parent's partition, when it was made with one. */
    partitionKey?: string;
    /** The group's name. `"default"` by default, as in {@link spawnChildren}. */
    groupId?: string;
    /** The largest result to read, in bytes. */
    maxBytes?: number;
  } = {}): Promise<ChildGroupResults<TResult> | undefined> {
    return await readChildResults<TResult>(this, parentId, options);
  }

  /**
   * Tells a Flow that something happened, and can move it on.
   *
   * Use it for news from outside: a payment came in, a person approved. It needs no lease, so any
   * program can send one. A Flow that waits in a state without workers costs nothing until then.
   *
   * @param id - The Flow's id.
   * @param options - What happened, in which state it counts, where the Flow goes then, and values
   *   to leave there.
   * @returns The bytes `OK`. A repeat with the same `idempotencyKey` is answered as the first one
   *   and changes nothing.
   * @throws {@link FlowNotFoundError} when there is no such Flow in that partition.
   * @throws {@link FerricStoreError} with "ERR flow state mismatch" when `transitionTo` is given
   *   and the Flow is not in `ifState`. Often that means the signal came too early or too late.
   *   With "ERR flow signal idempotency conflict" when the `idempotencyKey` was used by another
   *   signal.
   * @throws {@link FlowAlreadyExistsError} when a named value is there with other content and is
   *   not in `overrideValues`.
   *
   * @example The payment service reports the money
   * ```ts
   * await client.signal("order-1001", {
   *   signal: "paid",
   *   ifState: "awaiting-payment",
   *   transitionTo: "pack",
   *   idempotencyKey: webhook.id,
   *   values: { payment: { amount: 1_999 } }
   * });
   * ```
   */
  async signal(id: string, options: {
    /** What happened, in a name of your own, such as `paid`. Kept in the history. */
    signal: string;
    /** The Flow's partition, when it was made with one. */
    partitionKey?: string;
    /**
     * The event's own id. A second signal with it changes nothing, so a webhook that is delivered
     * twice does no harm.
     */
    idempotencyKey?: string;
    /**
     * Move it only from this state, or from one of these. A Flow that a worker holds is in state
     * `running`. Checked only together with `transitionTo`: without it, the servers take the signal
     * in any state.
     */
    ifState?: string | string[];
    /** Move it to this state. Needs `ifState`. It stays where it is by default. */
    transitionTo?: string;
    /** With a move: no worker gets it before this time, in milliseconds since 1970. Now by default. */
    runAtMs?: number;
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
    /** Named values to leave with the Flow, each encoded by the codec. */
    values?: Record<string, unknown>;
    /** Named values that point at bytes stored in the same partition: name to reference. */
    valueRefs?: Record<string, string>;
    /** Names of values to take away. */
    dropValues?: string[];
    /** Names that may replace a value that is there. */
    overrideValues?: string[];
  }): Promise<unknown> {
    const args: CommandArgument[] = ["FLOW.SIGNAL", id, "SIGNAL", options.signal];
    append(args, "PARTITION", options.partitionKey);
    append(args, "IDEMPOTENCY", options.idempotencyKey);
    if (Array.isArray(options.ifState)) {
      for (let index = 0; index < options.ifState.length; index += 1) {
        const state = options.ifState[index];
        if (!Object.hasOwn(options.ifState, index) || typeof state !== "string") {
          throw new TypeError("ifState must be a dense array of strings");
        }
        append(args, "IF_STATE", state);
      }
    } else {
      append(args, "IF_STATE", options.ifState);
    }
    append(args, "TRANSITION_TO", options.transitionTo);
    append(args, "RUN_AT", options.runAtMs);
    append(args, "NOW", options.nowMs);
    appendNamedValues(args, this.codec, options);
    return await this.commandArgs(args);
  }

  /**
   * The same as {@link signal}, under its older name.
   *
   * @param id - The Flow's id.
   * @param options - What happened, and where the Flow goes then.
   * @returns The bytes `OK`.
   *
   * @example A person approved
   * ```ts
   * await client.flowSignal("order-1001", { signal: "approved", ifState: "review", transitionTo: "pack" });
   * ```
   */
  async flowSignal(id: string, options: Parameters<FerricStoreClient["signal"]>[1]): Promise<unknown> {
    return await this.signal(id, options);
  }

  /**
   * Makes a Flow and claims it in one go, to start working on it at once.
   *
   * Use it when the caller waits for the first step, such as taking a payment during checkout, and
   * the rest must still happen if this process stops: then another worker finds the Flow in
   * `initialState`.
   *
   * @param id - Your name for it, unique within its partition.
   * @param options - Its type and first step, your name, and its input.
   * @returns The Flow with its tokens.
   * @throws {@link FlowAlreadyExistsError} when the id is taken.
   *
   * @example Charge now, send the receipt later
   * ```ts
   * const payment = await client.startAndClaim("payment-88", {
   *   type: "payment",
   *   initialState: "charge",
   *   worker: "checkout-1",
   *   payload: { amount: 1_999 }
   * });
   * await chargeCard(payment.id, 1_999);
   * await client.transition(payment.id, {
   *   fromState: "running",
   *   toState: "send-receipt",
   *   leaseToken: payment.leaseToken,
   *   fencingToken: payment.fencingToken
   * });
   * ```
   */
  async startAndClaim(id: string, options: StartAndClaimOptions): Promise<FlowRecord> {
    const partitionKey = options.partitionKey;
    const args: CommandArgument[] = [
      "FLOW.START_AND_CLAIM",
      id,
      "TYPE",
      options.type,
      "INITIAL_STATE",
      options.initialState,
      "WORKER",
      options.worker,
      "LEASE_MS",
      options.leaseMs ?? 30_000
    ];
    append(args, "NOW", options.nowMs);
    append(args, "PARTITION", partitionKey);
    appendEncoded(args, "PAYLOAD", this.codec, options.payload);
    append(args, "PARENT_FLOW_ID", options.parentFlowId);
    append(args, "ROOT_FLOW_ID", options.rootFlowId);
    append(args, "CORRELATION_ID", options.correlationId);
    append(args, "PRIORITY", options.priority);
    append(args, "RETENTION_TTL_MS", options.retentionTtlMs);
    append(args, "MAX_ACTIVE_MS", options.maxActiveMs);
    appendAttributes(args, options.attributes);
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);
    return withSentPayload(await this.recordOrGet(await this.commandArgs(args), id, partitionKey), options.payload);
  }

  /**
   * Goes to the next step of a claimed Flow and keeps it. The low-level form.
   *
   * @deprecated Use {@link advance} to go to the next step, or {@link step} to store the result of
   * a piece of work with it.
   * @param id - The Flow's id.
   * @param options - The step it is at, the next step, and the claim's tokens.
   * @returns The Flow with its new tokens, or the short job with `returnJob: true`.
   * @throws {@link StaleLeaseError} when you no longer hold it.
   * @throws {@link FlowWrongStateError} when `fromState` is not the step it is at. `running` is
   *   never right here.
   *
   * @example The replacement
   * ```ts
   * const next = await client.advance(job, { toState: "charge" });
   * ```
   */
  async stepContinue(id: string, options: StepContinueOptions): Promise<FlowRecord | ClaimedItem> {
    const partitionKey = options.partitionKey;
    const returnJob = options.returnJob === true;
    const type = options.type;
    const args = stepContinueArguments(id, options, this.codec);
    const response = await this.commandArgs(args);
    return returnJob
      ? claimedItemFromResp(response, this.codec, { type })
      : await this.recordOrGet(response, id, partitionKey);
  }

  /**
   * Goes to the next step of a claimed Flow and keeps it, with a fresh lease.
   *
   * Another worker that has to take over later starts at the new step and does not repeat the old
   * ones. Use {@link step} when the piece of work must not run twice, and {@link transition} to
   * give the Flow to others.
   *
   * @param job - The claimed Flow.
   * @param options - The next step, what to store, and how long to hold it.
   * @returns The job with its new tokens. Go on with this one: the old tokens no longer work.
   * @throws {@link StaleLeaseError} when you no longer hold it.
   *
   * @example Two steps by one worker
   * ```ts
   * const charged = await client.advance(job, { toState: "send-receipt", values: { chargeId: "ch_123" } });
   * await sendReceipt(charged.id);
   * await client.complete(charged.id, { ...charged });
   * ```
   */
  async advance(
    job: FlowRecord | ClaimedItem,
    options: AdvanceOptions
  ): Promise<ClaimedItem> {
    return await advanceClaim(this, job, options);
  }

  /**
   * Does a piece of work, stores its result and goes to the next step, so that the work is not
   * repeated.
   *
   * If the Flow comes back after a crash, the stored result of the same `name` is returned and
   * `run` is not called. There is one gap: when the process stops after the work and before the
   * result is stored, it runs again. So give other systems an idempotency key, such as the Flow's
   * id.
   *
   * @typeParam TResult - The type of the result.
   * @param job - The claimed Flow. Its lease is renewed first, so no work starts for a Flow you
   *   have lost.
   * @param options - The step's name, the work, and the next step.
   * @returns The result, and the job with its new tokens. Go on with that job.
   * @throws {@link StaleLeaseError} when you no longer hold the Flow.
   * @throws Whatever `run` throws. Then nothing is stored, and the Flow stays where it is.
   *
   * @example Charge a card, and never twice for the same order
   * ```ts
   * const { job: charged, result: charge } = await client.step(job, {
   *   name: "charge-card",
   *   toState: "send-receipt",
   *   run: () => chargeCard(job.id, 1_999)
   * });
   * console.log("charged", charge.id, "now at", charged.state);
   * ```
   */
  async step<TResult>(
    job: FlowRecord | ClaimedItem,
    options: StepOptions<TResult>
  ): Promise<StepResult<TResult>> {
    return await runDurableStep(this, job, options);
  }

  /**
   * Records many new Flows as finished, with all their steps, in one request.
   *
   * For work that was done elsewhere and should be on record, and for load tests: nothing of your
   * code runs.
   *
   * @param items - The Flows to make: ids, or ids with a partition. Up to 100,000, and also items
   *   times steps.
   * @param options - Their type, and the steps by name or by number.
   * @returns The bytes `OK`.
   * @throws `TypeError` when both `states` and `steps` are given, or neither.
   * @throws {@link FlowAlreadyExistsError} when an id is taken.
   *
   * @example Put yesterday's imports on record
   * ```ts
   * await client.runStepsMany(["import-1", "import-2"], {
   *   type: "import",
   *   states: ["read", "check", "store"],
   *   worker: "importer-1"
   * });
   * ```
   */
  async runStepsMany(
    items: readonly (string | RunStepsItem)[],
    options: RunStepsManyOptions
  ): Promise<unknown> {
    if (items.length === 0) return Buffer.from("OK");
    const hasStates = options.states != null;
    const hasSteps = options.steps != null;
    if (hasStates === hasSteps) {
      throw new Error("runStepsMany requires exactly one of states or steps");
    }
    let states: string[] | undefined;
    if (options.states != null) {
      if (options.states.length === 0) throw new Error("runStepsMany states must be non-empty");
      states = new Array<string>(options.states.length);
      for (let index = 0; index < options.states.length; index += 1) {
        const state = options.states[index];
        if (!Object.hasOwn(options.states, index) || typeof state !== "string" || state.length === 0) {
          throw new TypeError("runStepsMany states must be a dense array of non-empty strings");
        }
        states[index] = state;
      }
    }
    if (options.steps != null && (!Number.isSafeInteger(options.steps) || options.steps <= 0)) {
      throw new Error("runStepsMany steps must be a positive safe integer");
    }
    const normalizedItems = new Array<{ id: string; partition_key?: string }>(items.length);
    for (let index = 0; index < items.length; index += 1) {
      const item = items[index];
      if (!Object.hasOwn(items, index) || item === undefined) {
        throw new TypeError("runStepsMany items must be dense");
      }
      const value = typeof item === "string" ? { id: item } : item;
      if (value.id.length === 0) throw new Error("runStepsMany item id must be non-empty");
      const partitionKey = value.partitionKey ?? options.partitionKey;
      normalizedItems[index] = partitionKey == null
        ? { id: value.id }
        : { id: value.id, partition_key: partitionKey };
    }
    const args: CommandArgument[] = ["FLOW.RUN_STEPS_MANY", "TYPE", options.type];
    if (states != null) {
      args.push("STATES", states);
    } else {
      args.push("STEPS", options.steps);
    }
    args.push(
      "WORKER", options.worker,
      "LEASE_MS", options.leaseMs ?? 30_000
    );
    append(args, "NOW", options.nowMs);
    appendEncoded(args, "PAYLOAD", this.codec, options.payload);
    appendEncoded(args, "RESULT", this.codec, options.result);
    append(args, "RETENTION_TTL_MS", options.retentionTtlMs);
    args.push("ITEMS", normalizedItems);
    return await this.commandArgs(args);
  }

  /**
   * Moves several Flows from one state to another, in one request. Also for Flows that wait and
   * that nobody holds.
   *
   * @param partitionKey - The partition of all of them, or `undefined` when the items name their
   *   own.
   * @param options - The Flows with their current fencing tokens, the state they are in, and the
   *   state they go to.
   * @returns The bytes `OK`. With `independent: true`, or when some were refused in a batch without
   *   a partition key, one entry for each item: the bytes `ok`, or `["error", message]`.
   * @throws {@link FlowWrongStateError} when one of them is in another state, in a batch for one
   *   partition that is not independent. None is moved then.
   * @throws {@link StaleLeaseError} when one of them has moved on since you read it, in such a
   *   batch.
   * @throws {@link FlowBatchError} when an independent batch was sent in several requests and one
   *   of them failed.
   *
   * @example The strike is over: let the waiting parcels go
   * ```ts
   * const held = await client.list("parcel", { partitionKey: "customer-42", state: "on-hold" });
   * await client.transitionMany("customer-42", {
   *   fromState: "on-hold",
   *   toState: "ship",
   *   items: held.map(({ id, fencingToken }) => ({ id, fencingToken })),
   *   independent: true
   * });
   * ```
   */
  async transitionMany(partitionKey: string | undefined, options: {
    /** The state they are in now: `running` for claimed ones. */
    fromState: string;
    /** The state they go to. Neither `running` nor an end. */
    toState: string;
    /**
     * The Flows. A claimed one needs its lease token; one that waits has none.
     */
    items: FencedItem[];
    /** A new payload for all of them. Unchanged by default. */
    payload?: unknown;
    /** Named values to store with all of them, each encoded by the codec. */
    values?: Record<string, unknown>;
    /** Named values that point at bytes stored in the same partition: name to reference. */
    valueRefs?: Record<string, string>;
    /** Names of values to take away. */
    dropValues?: string[];
    /** Names that may replace a value that is there. */
    overrideValues?: string[];
    /** Attributes to set. Others stay as they are. */
    attributesMerge?: Record<string, CommandArgument>;
    /** Names of attributes to remove. */
    attributesDelete?: string[];
    /** Facts about the state they go to. */
    stateMeta?: StateMeta;
    /**
     * No worker gets them in the new state before this time, in milliseconds since 1970. Now by
     * default.
     */
    runAtMs?: number;
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
    /** A new priority: 0, 1 or 2. Unchanged by default. */
    priority?: number;
    /**
     * `true` decides each Flow on its own. `false`, the default: all or none, for a batch with one
     * `partitionKey`.
     */
    independent?: boolean;
  }): Promise<unknown[] | unknown> {
    if (options.items.length === 0) {
      return [];
    }
    assertManyPartitionMatches(partitionKey, options.items, "FLOW.TRANSITION_MANY");
    if (options.fromState === "running" && options.items.some((item) => (item.leaseToken?.byteLength ?? 0) === 0)) {
      throw new TypeError("transitionMany needs the leaseToken of every claimed Flow");
    }
    if (options.items.length > this.flowManyBatchLimit) {
      if (options.independent !== true) {
        throw this.flowManyLimitError("transitionMany");
      }
      const currentNowMs = options.nowMs ?? nowMs();
      const capturedOptions = snapshotFlowManyOptions(
        { ...options, nowMs: currentNowMs },
        this.codec
      );
      return await this.executeIndependentManyChunks("transitionMany", options.items, snapshotFencedItem, async (batchItems) => await this.transitionMany(
        partitionKey,
        { ...capturedOptions, items: batchItems }
      ));
    }
    const args: CommandArgument[] = ["FLOW.TRANSITION_MANY", partitionKey ?? "MIXED", options.fromState, options.toState];
    appendEncoded(args, "PAYLOAD", this.codec, options.payload);
    append(args, "RUN_AT", options.runAtMs);
    append(args, "PRIORITY", options.priority);
    append(args, "NOW", options.nowMs ?? nowMs());
    appendBool(args, "INDEPENDENT", options.independent);
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);
    appendAttributeMutations(args, options);
    appendFencedItems(args, partitionKey, options.items, "FLOW.TRANSITION_MANY", true);
    return this.recordsOrResponse(await this.commandArgs(args));
  }

}

function nativeOptionsForBootstrap(
  options: ReturnType<typeof snapshotNativeClientOptions>,
  signal: AbortSignal | undefined
): ReturnType<typeof snapshotNativeClientOptions> {
  if (signal == null) return options;
  return {
    ...options,
    signal: options.signal == null ? signal : AbortSignal.any([options.signal, signal])
  };
}
