import { randomUUID } from "node:crypto";
import {
  type FerricStoreClient,
  type FlowPolicyOptions,
  type FlowStatePolicyLike,
  type RunStepsItem,
  type RunStepsManyOptions,
  type StartAndClaimOptions
} from "./client.js";
import {
  type FlowRecord,
  type MaxActiveMs,
  type StateMeta,
  type ValueConfig,
  type WorkerConfig
} from "./types.js";
import { setOwnValue, type CommandArgument } from "./internal.js";
import { createWorkflowStateRegistration } from "./workflow-registration.js";
import { snapshotFlowClientOptions } from "./flow-client-options.js";
import { mergeStatePolicies } from "./flow-policy-args.js";
export { WorkflowContext } from "./workflow-context.js";
export { WorkflowFlowCommands } from "./workflow-flow-commands.js";
import { WorkflowWorker } from "./workflow-worker.js";
export { WorkflowWorker } from "./workflow-worker.js";
import type {
  StateOptions,
  StateRegistration,
  WorkflowHandler,
  WorkflowOptions
} from "./workflow-types.js";

export type {
  StateOptions,
  StateRegistration,
  WorkflowHandler,
  WorkflowOptions,
  WorkflowWorkerResult
} from "./workflow-types.js";

/**
 * The start for workflows: work that goes through several states, each with a handler of its own.
 *
 * Use {@link QueueClient} when one handler does the whole job.
 *
 * @example Two states, one worker
 * ```ts
 * const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
 * orders.state("charge", async (ctx) => {
 *   await chargeCard(ctx.id, 1_999);
 *   return transition("ship");
 * });
 * orders.state("ship", async () => complete({ result: "shipped" }));
 *
 * await orders.start("order-7", { payload: { sku: "book-7" } });
 * const worker = orders.worker();
 * while ((await worker.runOnce()).claimed > 0);
 * ```
 */
export class WorkflowClient {
  /** The client that the workflows use. */
  readonly flow: FerricStoreClient;

  /**
   * Makes workflows on a connected client. It sends nothing.
   *
   * @param flow - A connected client.
   *
   * @example With a client of your own
   * ```ts
   * const workflows = new WorkflowClient(client);
   * ```
   */
  constructor(flow: FerricStoreClient) {
    this.flow = flow;
  }

  /**
   * Describes a workflow. It is a description in this process; the server needs no preparation.
   *
   * @param options - The type, and the state new Flows begin in.
   * @returns The workflow. Add its states next.
   *
   * @example Orders
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
   * ```
   */
  workflow(options: WorkflowOptions): Workflow {
    return new Workflow(this.flow, options);
  }
}

/**
 * One kind of work with its states and handlers.
 *
 * Programs that only start Flows need no handlers; programs that work register them and run a
 * {@link worker}.
 *
 * @example A program that only starts orders
 * ```ts
 * const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
 * await orders.start("order-7", { payload: { sku: "book-7" } });
 * ```
 */
export class Workflow {
  /** The client that the workflow uses. */
  readonly client: FerricStoreClient;
  /** What kind of work it is. */
  readonly type: string;
  /** The state a new Flow starts in. */
  readonly initialState: string;
  /** How named values are read. */
  readonly valueConfig: ValueConfig & {
    /** Whether a value that was read is kept for the rest of the handler's run. */
    localCache: boolean;
  };
  /** The name of workers that give none themselves. */
  readonly defaultWorker: string;
  private readonly states = new Map<string, StateRegistration>();

  /**
   * Describes a workflow on a client. {@link WorkflowClient.workflow} is the shorter way.
   *
   * @param client - A connected client.
   * @param options - The type, and the state new Flows begin in.
   *
   * @example Without a workflow client
   * ```ts
   * const orders = new Workflow(client, { type: "order", initialState: "charge" });
   * ```
   */
  constructor(client: FerricStoreClient, options: WorkflowOptions) {
    const captured = snapshotFlowClientOptions(options, "Workflow");
    this.client = client;
    this.type = captured.type;
    this.initialState = captured.initialState ?? "queued";
    this.valueConfig = {
      localCache: captured.valueConfig?.localCache ?? false,
      valueMaxBytes: captured.valueConfig?.valueMaxBytes
    };
    this.defaultWorker = captured.worker ?? `${this.type}-${randomUUID()}`;
  }

  /**
   * Says what to do with Flows in one state. Calling it again for the same state replaces the
   * handler.
   *
   * @param name - The state's name, up to 64 bytes.
   * @param handler - Your function. What it returns decides where the Flow goes.
   * @param options - How Flows of this state are claimed and retried.
   * @returns The workflow, so that calls can be chained.
   *
   * @example Three states in a chain
   * ```ts
   * new WorkflowClient(client).workflow({ type: "order" })
   *   .state("queued", async () => transition("pack"))
   *   .state("pack", async () => transition("ship"))
   *   .state("ship", async () => complete());
   * ```
   */
  state(name: string, handler: WorkflowHandler, options: StateOptions = {}): this {
    this.states.set(name, createWorkflowStateRegistration(
      name,
      handler,
      options,
      this.valueConfig.valueMaxBytes
    ));
    return this;
  }

  /**
   * Makes a Flow of this kind in its first state.
   *
   * @param id - Your name for it. One made from the thing it is about, such as the order's number,
   *   also stops doubles.
   * @param options - Its input, and when it is due.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link FlowAlreadyExistsError} when the id is taken. With `idempotent: true` that is
   *   accepted if the content is the same.
   * @throws {@link OverloadedError} when the server still has no room after all repeats.
   *
   * @example Start an order, safe to repeat
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
   * await orders.start("order-7", {
   *   payload: { sku: "book-7", quantity: 2 },
   *   partitionKey: "customer-42",
   *   idempotent: true
   * });
   * ```
   */
  async start(id: string, options: {
    /** Facts to filter and count by, such as `{ region: "eu" }`. Up to 16, and nothing secret. */
    attributes?: Record<string, CommandArgument>;
    /** The work's input, encoded by the client's codec. The handler gets it as `payload`. */
    payload?: unknown;
    /** The state to start in. The workflow's `initialState` by default. */
    state?: string;
    /**
     * The group the Flow belongs to, such as a customer. Give the same key when you read it later.
     * Left out, the server chooses one from the id.
     */
    partitionKey?: string;
    /** A note of the Flow this one came from. It does not make the other Flow wait. */
    parentFlowId?: string;
    /** A note of the first Flow of a family, for {@link FerricStoreClient.byRoot}. */
    rootFlowId?: string;
    /** An id of your own, such as a request id, for {@link FerricStoreClient.byCorrelation}. */
    correlationId?: string;
    /** No worker gets it before this time, in milliseconds since 1970. Now by default. */
    runAtMs?: number;
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
    /**
     * `0`, `1` or `2`; a higher one is claimed first. `0` by default. Not allowed in a `fifo`
     * state.
     */
    priority?: number;
    /**
     * `true` accepts that the same Flow is already there with the same content, so a repeated call
     * is safe. `false` by default.
     */
    idempotent?: boolean;
    /**
     * How long to keep it after it ends, in milliseconds. The policy's time by default, else 7
     * days.
     */
    retentionTtlMs?: number;
    /**
     * Give up on it this long after it was made, in milliseconds, or `"infinity"`. The policy
     * decides by default.
     */
    maxActiveMs?: MaxActiveMs;
    /** Named values to store beside the payload, each encoded by the codec. */
    values?: Record<string, unknown>;
    /**
     * Named values that point at bytes already stored with {@link FerricStoreClient.valuePut}, in
     * the same partition: name to reference.
     */
    valueRefs?: Record<string, string>;
    /** Facts about the state it starts in. */
    stateMeta?: StateMeta;
    /** `true` reads the Flow back and returns it, for one more request. */
    returnRecord?: boolean;
  } = {}): Promise<FlowRecord | Buffer | unknown> {
    return await this.client.create(id, {
      ...options,
      state: options.state ?? this.initialState,
      type: this.type
    });
  }

  /**
   * Makes a Flow of this kind and claims it in one go, to start working on it at once. See
   * {@link FerricStoreClient.startAndClaim}.
   *
   * @param id - Your name for it, unique within its partition.
   * @param options - Your name, its input, and another first step if you want one.
   * @returns The Flow with its tokens.
   * @throws {@link FlowAlreadyExistsError} when the id is taken.
   *
   * @example Charge while the customer waits
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
   * const order = await orders.startAndClaim("order-7", { worker: "checkout-1", payload: { sku: "book-7" } });
   * await client.step(order, { name: "charge", toState: "ship", run: () => chargeCard(order.id, 1_999) });
   * ```
   */
  async startAndClaim(
    id: string,
    options: Omit<StartAndClaimOptions, "type" | "initialState"> & {
      /** The first step. The workflow's own `initialState` by default. */
      initialState?: string;
    }
  ): Promise<FlowRecord> {
    return await this.client.startAndClaim(id, {
      ...options,
      initialState: options.initialState ?? this.initialState,
      type: this.type
    });
  }

  /**
   * Records many Flows of this kind as finished, with all their steps. No handler runs. See
   * {@link FerricStoreClient.runStepsMany}.
   *
   * @param items - The Flows to make: ids, or ids with a partition.
   * @param options - The steps by name or by number.
   * @returns The bytes `OK`.
   *
   * @example Put old orders on record
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * await orders.runStepsMany(["order-1", "order-2"], { states: ["charge", "ship"], worker: "migration" });
   * ```
   */
  async runStepsMany(
    items: readonly (string | RunStepsItem)[],
    options: Omit<RunStepsManyOptions, "type">
  ): Promise<unknown> {
    return await this.client.runStepsMany(items, { ...options, type: this.type });
  }

  /**
   * Makes many Flows of this kind in one request.
   *
   * With a `partitionKey` in the options, and without `independent`, all of them are stored or
   * none; such a batch holds at most `flowManyBatchLimit` (1,000) Flows. Without one a taken id is
   * refused in the answer while the others are stored.
   *
   * @param items - The Flows: an id each, and what differs between them.
   * @param options - What they have in common.
   * @returns The bytes `OK`. With `independent: true`, or when some were refused in a batch without
   *   a partition key, one entry for each item: the bytes `ok`, or `["error", message]`.
   * @throws {@link FlowAlreadyExistsError} when an id is taken in a batch for one partition that is
   *   not independent. Nothing is stored then.
   *
   * @example Two orders of one customer
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
   * await orders.startMany(
   *   [{ id: "order-7", payload: { sku: "book-7" } }, { id: "order-8", payload: { sku: "pen-1" } }],
   *   { partitionKey: "customer-42" }
   * );
   * ```
   */
  async startMany(items: {
    /** Your name for the Flow, unique within its partition. */
    id: string;
    /** The work's input, encoded by the client's codec. The handler gets it as `payload`. */
    payload?: unknown;
    /**
     * The group the Flow belongs to, such as a customer. Give the same key when you read it later.
     * Left out, the server chooses one from the id.
     */
    partitionKey?: string;
    /** Facts to filter by. They must be the same for every item, so put them into the options. */
    attributes?: Record<string, CommandArgument>;
    /** Named values to store beside the payload, each encoded by the codec. */
    values?: Record<string, unknown>;
    /**
     * Named values that point at bytes already stored with {@link FerricStoreClient.valuePut}, in
     * the same partition: name to reference.
     */
    valueRefs?: Record<string, string>;
    /**
     * Facts about the first state. They must be the same for every item, so put them into the
     * options.
     */
    stateMeta?: StateMeta;
  }[], options: {
    /** Facts to filter and count by, such as `{ region: "eu" }`. Up to 16, and nothing secret. */
    attributes?: Record<string, CommandArgument>;
    /** The state to start in. The workflow's `initialState` by default. */
    state?: string;
    /**
     * The group the Flow belongs to, such as a customer. Give the same key when you read it later.
     * Left out, the server chooses one from the id.
     */
    partitionKey?: string;
    /** No worker gets it before this time, in milliseconds since 1970. Now by default. */
    runAtMs?: number;
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
    /**
     * `0`, `1` or `2`; a higher one is claimed first. `0` by default. Not allowed in a `fifo`
     * state.
     */
    priority?: number;
    /**
     * `true` accepts that the same Flow is already there with the same content, so a repeated call
     * is safe. `false` by default.
     */
    idempotent?: boolean;
    /**
     * `true` decides each Flow on its own, so one id that is taken does not stop the others.
     * `false`, the default: all or none, for a batch with one `partitionKey`.
     */
    independent?: boolean;
    /**
     * How long to keep it after it ends, in milliseconds. The policy's time by default, else 7
     * days.
     */
    retentionTtlMs?: number;
    /**
     * Give up on it this long after it was made, in milliseconds, or `"infinity"`. The policy
     * decides by default.
     */
    maxActiveMs?: MaxActiveMs;
    /** Named values to store beside the payload, each encoded by the codec. */
    values?: Record<string, unknown>;
    /**
     * Named values that point at bytes already stored with {@link FerricStoreClient.valuePut}, in
     * the same partition: name to reference.
     */
    valueRefs?: Record<string, string>;
    /** Facts about the state it starts in. */
    stateMeta?: StateMeta;
  } = {}): Promise<unknown[] | unknown> {
    return await this.client.createMany(options.partitionKey, items, {
      ...options,
      state: options.state ?? this.initialState,
      type: this.type
    });
  }

  /**
   * Tells a Flow that something happened, and can move it on. See {@link FerricStoreClient.signal}.
   *
   * @param id - The Flow's id.
   * @param options - What happened, in which state it counts, and where the Flow goes then.
   * @returns The bytes `OK`.
   * @throws {@link FlowNotFoundError} when there is no such Flow in that partition.
   * @throws {@link FerricStoreError} with "ERR flow state mismatch" when it should move, but is not
   *   in `ifState`.
   *
   * @example The payment arrived
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * await orders.signal("order-1001", { signal: "paid", ifState: "awaiting-payment", transitionTo: "pack" });
   * ```
   */
  async signal(id: string, options: Parameters<FerricStoreClient["signal"]>[1]): Promise<unknown> {
    return await this.client.signal(id, options);
  }

  /**
   * Reads one Flow. See {@link FerricStoreClient.get}.
   *
   * @param id - The Flow's id.
   * @param options - The partition, and what to bring along.
   * @returns The Flow, or `undefined` when there is none.
   *
   * @example Where is it?
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * console.log((await orders.get("order-1001"))?.state);
   * ```
   */
  async get(id: string, options: Parameters<FerricStoreClient["get"]>[1] = {}): Promise<FlowRecord | undefined> {
    return await this.client.get(id, options);
  }

  /**
   * Reads what happened to a Flow. See {@link FerricStoreClient.history}.
   *
   * @param id - The Flow's id.
   * @param options - Which events, how many, and in which order.
   * @returns One `[event id, fields]` pair for each event, the oldest first.
   *
   * @example The last ten events
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * console.log(await orders.history("order-1001", { count: 10 }));
   * ```
   */
  async history(id: string, options: Parameters<FerricStoreClient["history"]>[1] = {}): Promise<unknown[]> {
    return await this.client.history(id, options);
  }

  /**
   * Makes a worker for this workflow. It does nothing until you call `run()` or `runOnce()`.
   *
   * @param options - How many Flows at once, which states, and when to stop.
   * @returns The worker.
   *
   * @example A worker for the states that need a graphics card
   * ```ts
   * const films = new WorkflowClient(client).workflow({ type: "film" });
   * films.state("encode", async () => transition("publish"));
   * const worker = films.worker({ states: ["encode"], concurrency: 2 });
   * ```
   */
  worker(options: WorkerConfig & {
    /** Only these states. All registered ones by default. */
    states?: string[];
  } = {}): WorkflowWorker {
    return new WorkflowWorker(this, options);
  }

  /**
   * Sends the retry rules and modes of the registered states to the server.
   *
   * Call it when your program starts: without it `retryPolicy` and `mode` have no effect. Unlike
   * {@link FerricStoreClient.installPolicy} it replaces the type's whole policy, so that rules you
   * have deleted from the code are gone too; give `replace: false` to keep other rules.
   *
   * @param options - Rules for the whole type, such as `retentionTtlMs`, and more rules for its
   *   states, such as `maxRunning`. They are added to those of the registered states.
   * @returns The whole policy after the change.
   * @throws {@link StalePolicyGenerationError} when `expectedGeneration` is given and somebody
   *   changed the policy since.
   *
   * @example At the start of the program
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * orders.state("queued", async () => complete(), { retryPolicy: { maxRetries: 5 } });
   * await orders.installPolicy({ retentionTtlMs: 30 * 86_400_000 });
   * ```
   */
  async installPolicy(options: Omit<FlowPolicyOptions, "maxRunning" | "mode" | "state"> = {}) {
    const states: Record<string, FlowStatePolicyLike> = {};
    for (const registration of this.states.values()) {
      if (registration.mode != null || registration.retryPolicy != null) {
        setOwnValue(states, registration.name, {
          ...(registration.mode == null ? {} : { mode: registration.mode }),
          ...(registration.retryPolicy == null ? {} : { retry: { ...registration.retryPolicy } })
        });
      }
    }
    return await this.client.installPolicy(this.type, {
      ...options,
      replace: Object.hasOwn(options, "replace") ? options.replace ?? true : true,
      states: mergeStatePolicies(states, options.states)
    });
  }

  /**
   * Lists the states that have a handler, in the order they were registered.
   *
   * @returns The names.
   *
   * @example Check that nothing was forgotten
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * orders.state("queued", async () => complete());
   * console.log(orders.stateNames()); // ["queued"]
   * ```
   */
  stateNames(): string[] {
    return [...this.states.keys()];
  }

  /**
   * Shows how one state was registered.
   *
   * @param name - The state's name.
   * @returns The settings with their defaults, or `undefined` when the state has no handler.
   *
   * @example Call a handler's settings back in a test
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * orders.state("queued", async () => complete(), { leaseMs: 5_000 });
   * console.log(orders.stateRegistration("queued")?.leaseMs); // 5000
   * ```
   */
  stateRegistration(name: string): StateRegistration | undefined {
    return this.states.get(name);
  }
}
