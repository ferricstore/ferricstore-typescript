import type { FerricStoreClient, StepContinueOptions } from "./client.js";
import { FerricStoreError } from "./errors.js";
import type { ChildGroupResults } from "./flow-child-results.js";
import type { ChildSpec, ClaimedItem, FlowRecord } from "./types.js";
import type { WorkflowContext } from "./workflow-context.js";

/**
 * Calls for the Flow a handler works on, with its id, partition and tokens filled in. Use them as
 * `ctx.flow`.
 *
 * To move the Flow on or to finish it, return an outcome from the handler instead. After
 * `ctx.flow.transition()`, `complete()`, `retry()` or `fail()` the worker no longer holds the Flow,
 * and does nothing with what the handler returns.
 *
 * @example Look up this Flow's children
 * ```ts
 * new WorkflowClient(client).workflow({ type: "film" }).state("publish", async (ctx) => {
 *   const { children } = await ctx.flow.childResults<{ url: string }>();
 *   return complete({ result: children.map((child) => child.result?.url) });
 * });
 * ```
 */
export class WorkflowFlowCommands {
  /**
   * Made by the context. Use `ctx.flow`.
   *
   * @param ctx - The context to take the tokens from.
   */
  constructor(private readonly ctx: WorkflowContext) {}

  /**
   * Reads this Flow as it is now, or another one.
   *
   * @param id - Another Flow's id. This Flow by default.
   * @param options - The partition, and whether to bring the payload.
   * @returns The Flow, or `undefined` when there is none.
   *
   * @example Has the customer cancelled in the meantime?
   * ```ts
   * new WorkflowClient(client).workflow({ type: "order" }).state("queued", async (ctx) => {
   *   const now = await ctx.flow.get();
   *   return now?.attributes?.cancelled ? fail({ error: "cancelled by customer" }) : transition("ship");
   * });
   * ```
   */
  async get(id = this.ctx.id, options: {
    /** The other Flow's partition. This Flow's partition by default. */
    partitionKey?: string;
    /** `true` also brings the payload, result and error. */
    full?: boolean;
  } = {}): Promise<FlowRecord | undefined> {
    return await this.ctx.client.get(id, {
      ...options,
      partitionKey: options.partitionKey ?? this.ctx.partitionKey
    });
  }

  /**
   * Reads what happened to this Flow, or to another one. See {@link FerricStoreClient.history}.
   *
   * @param id - Another Flow's id. This Flow by default.
   * @param options - Which events, how many, and in which order.
   * @returns One `[event id, fields]` pair for each event, the oldest first.
   *
   * @example Which attempt is this?
   * ```ts
   * new WorkflowClient(client).workflow({ type: "order" }).state("queued", async (ctx) => {
   *   const retries = await ctx.flow.history(undefined, { event: "retry" });
   *   return retries.length > 2 ? fail({ error: "gave up" }) : transition("ship");
   * });
   * ```
   */
  async history(id = this.ctx.id, options: Parameters<FerricStoreClient["history"]>[1] = {}): Promise<unknown[]> {
    return await this.ctx.client.history(id, {
      ...options,
      partitionKey: options.partitionKey ?? this.ctx.partitionKey
    });
  }

  /**
   * Makes another Flow that has nothing to do with this one. To wait for it, return
   * {@link waitForChildren} instead.
   *
   * A repeated attempt runs it again, so give `idempotent: true`.
   *
   * @param id - The new Flow's id.
   * @param options - Its type, state and input. This Flow's type, partition and root by default.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link FlowAlreadyExistsError} when the id is taken and `idempotent` is not set.
   *
   * @example Ask for a review ten days after the order
   * ```ts
   * new WorkflowClient(client).workflow({ type: "order" }).state("ship", async (ctx) => {
   *   await ctx.flow.create(`${ctx.id}:review`, {
   *     type: "email",
   *     runAtMs: Date.now() + 10 * 86_400_000,
   *     idempotent: true
   *   });
   *   return complete();
   * });
   * ```
   */
  async create(id: string, options: Omit<Parameters<FerricStoreClient["create"]>[1], "type"> & {
    /** The new Flow's type. This Flow's type by default. */
    type?: string;
  } = {}): Promise<FlowRecord | Buffer | unknown> {
    return await this.ctx.client.create(id, {
      ...options,
      partitionKey: options.partitionKey ?? this.ctx.partitionKey,
      state: options.state ?? this.ctx.workflow.initialState,
      type: options.type ?? this.ctx.workflow.type
    });
  }

  /**
   * Moves this Flow to another state at once. In a handler return {@link transition} instead.
   *
   * After this call the worker no longer holds the Flow, and does nothing with what the handler
   * returns.
   *
   * @param toState - The next state.
   * @param options - What to store, and when the Flow is due there.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link StaleLeaseError} when the Flow was lost.
   *
   * @example With a context of your own
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * await new WorkflowContext(orders, job, "queued").flow.transition("ship");
   * ```
   */
  async transition(toState: string, options: Partial<Omit<Parameters<FerricStoreClient["transition"]>[1], "toState" | "fromState" | "leaseToken" | "fencingToken">> & {
    /** The state it must be in. `running` by default, which is right for a claimed Flow. */
    fromState?: string;
  } = {}): Promise<FlowRecord | Buffer | unknown> {
    return await this.ctx.endRun(async () => await this.ctx.client.transition(this.ctx.id, {
      ...options,
      fencingToken: this.ctx.fencingToken,
      fromState: options.fromState ?? this.ctx.state,
      leaseToken: this.ctx.leaseToken,
      partitionKey: options.partitionKey ?? this.ctx.partitionKey,
      toState
    }));
  }

  /**
   * Goes to the next step and keeps the Flow. The low-level form.
   *
   * @deprecated Use `ctx.advance(toState)`.
   * @param toState - The next step.
   * @param options - What to store.
   * @returns The Flow with its new tokens, or the short job with `returnJob: true`.
   *
   * @example The replacement
   * ```ts
   * new WorkflowClient(client).workflow({ type: "order" })
   *   .state("queued", async (ctx) => await ctx.advance("ship"));
   * ```
   */
  async stepContinue(
    toState: string,
    options: Partial<Omit<StepContinueOptions, "toState" | "fromState" | "leaseToken" | "fencingToken">> & {
      /** The step it is at now. `ctx.stateName` by default. */
      fromState?: string;
    } = {}
  ): Promise<FlowRecord | ClaimedItem> {
    const stepOptions = this.ctx.withLease(options, toState);
    // The context method intentionally preserves the deprecated low-level surface.
    // eslint-disable-next-line @typescript-eslint/no-deprecated
    return await this.ctx.renewClaim(toState, async () => await this.ctx.client.stepContinue(this.ctx.id, {
      ...stepOptions,
      fencingToken: this.ctx.fencingToken,
      fromState: options.fromState ?? this.ctx.stateName,
      leaseToken: this.ctx.leaseToken,
      partitionKey: options.partitionKey ?? this.ctx.partitionKey,
      type: options.type ?? this.ctx.type,
      toState
    }), stepOptions.leaseMs);
  }

  /**
   * Finishes this Flow at once. In a handler return {@link complete} instead.
   *
   * @param options - The result, and what else to store.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link StaleLeaseError} when the Flow was lost.
   *
   * @example With a context of your own
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * await new WorkflowContext(orders, job, "queued").flow.complete({ result: "shipped" });
   * ```
   */
  async complete(options: Partial<Omit<Parameters<FerricStoreClient["complete"]>[1], "leaseToken" | "fencingToken">> = {}): Promise<FlowRecord | Buffer | unknown> {
    return await this.ctx.endRun(async () => await this.ctx.client.complete(this.ctx.id, {
      ...options,
      fencingToken: this.ctx.fencingToken,
      leaseToken: this.ctx.leaseToken,
      partitionKey: options.partitionKey ?? this.ctx.partitionKey
    }));
  }

  /**
   * Says at once that this attempt failed. In a handler return {@link retry}, or throw, instead.
   *
   * After this call the worker no longer holds the Flow, and does nothing with what the handler
   * returns.
   *
   * @param options - What went wrong, and when to try again.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link StaleLeaseError} when the Flow was lost.
   *
   * @example With a context of your own
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * await new WorkflowContext(orders, job, "queued").flow.retry({ error: "warehouse is closed" });
   * ```
   */
  async retry(options: Partial<Omit<Parameters<FerricStoreClient["retry"]>[1], "leaseToken" | "fencingToken">> = {}): Promise<FlowRecord | Buffer | unknown> {
    return await this.ctx.endRun(async () => await this.ctx.client.retry(this.ctx.id, {
      ...options,
      fencingToken: this.ctx.fencingToken,
      leaseToken: this.ctx.leaseToken,
      partitionKey: options.partitionKey ?? this.ctx.partitionKey
    }));
  }

  /**
   * Ends this Flow at once without success. In a handler return {@link fail} instead.
   *
   * After this call the worker no longer holds the Flow, and does nothing with what the handler
   * returns.
   *
   * @param options - What went wrong.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link StaleLeaseError} when the Flow was lost.
   *
   * @example With a context of your own
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * await new WorkflowContext(orders, job, "queued").flow.fail({ error: "unknown address" });
   * ```
   */
  async fail(options: Partial<Omit<Parameters<FerricStoreClient["fail"]>[1], "leaseToken" | "fencingToken">> = {}): Promise<FlowRecord | Buffer | unknown> {
    return await this.ctx.endRun(async () => await this.ctx.client.fail(this.ctx.id, {
      ...options,
      fencingToken: this.ctx.fencingToken,
      leaseToken: this.ctx.leaseToken,
      partitionKey: options.partitionKey ?? this.ctx.partitionKey
    }));
  }

  /**
   * Leaves a note or values with this Flow while the handler runs. See
   * {@link FerricStoreClient.signal}.
   *
   * @param signal - What happened, in a name of your own.
   * @param options - Values to leave, and an idempotency key.
   * @returns The bytes `OK`.
   *
   * @example Show progress to others
   * ```ts
   * new WorkflowClient(client).workflow({ type: "film" }).state("queued", async (ctx) => {
   *   await ctx.flow.signal("half-done", { values: { progress: 50 } });
   *   return complete();
   * });
   * ```
   */
  async signal(signal: string, options: Omit<Parameters<FerricStoreClient["signal"]>[1], "signal"> = {}): Promise<unknown> {
    return await this.ctx.client.signal(this.ctx.id, {
      ...options,
      partitionKey: options.partitionKey ?? this.ctx.partitionKey,
      signal
    });
  }

  /**
   * Stores a named value with this Flow at once, before the handler returns.
   *
   * It is there even if this attempt fails. `ctx.value()` does not see it in the same run. To store
   * a value together with the move, give `values` to the outcome instead.
   *
   * @param name - The value's name.
   * @param value - The value, encoded by the codec.
   * @param options - `override: true` replaces one that is there, which a repeated attempt needs.
   * @returns An object with `ref`, `name` and `version`.
   * @throws {@link FlowAlreadyExistsError} when it is there with other content and `override` is
   *   not set.
   *
   * @example Keep a draft, whatever happens next
   * ```ts
   * new WorkflowClient(client).workflow({ type: "summary" }).state("queued", async (ctx) => {
   *   await ctx.flow.putValue("draft", "Once upon a time", { override: true });
   *   return transition("review");
   * });
   * ```
   */
  async putValue(name: string, value: unknown, options: Parameters<FerricStoreClient["valuePut"]>[1] = {}): Promise<unknown> {
    return await this.ctx.client.valuePut(value, {
      ...options,
      name,
      ownerFlowId: options.ownerFlowId ?? this.ctx.id,
      partitionKey: options.partitionKey ?? this.ctx.partitionKey
    });
  }

  /**
   * Reads one named value of this Flow. The same as {@link WorkflowContext.value}.
   *
   * @param name - The value's name.
   * @param defaultValue - What to return when there is none.
   * @param options - Whether to keep it for this run.
   * @returns The decoded value, or `defaultValue`.
   *
   * @example The draft of the state before
   * ```ts
   * new WorkflowClient(client).workflow({ type: "summary" })
   *   .state("review", async (ctx) => complete({ result: await ctx.flow.value("draft", "") }));
   * ```
   */
  async value(name: string, defaultValue?: unknown, options: {
    /**
     * Whether to keep the value for the rest of this run. The workflow's `valueConfig` decides by
     * default.
     */
    localCache?: boolean;
  } = {}): Promise<unknown> {
    return await this.ctx.value(name, defaultValue, options);
  }

  /**
   * Reads several named values of this Flow with one request. The same as
   * {@link WorkflowContext.valueMany}.
   *
   * @param names - The values' names.
   * @param options - Whether to keep them for this run.
   * @returns The decoded values by name. A missing one is `undefined`.
   *
   * @example Draft and notes together
   * ```ts
   * new WorkflowClient(client).workflow({ type: "summary" }).state("review", async (ctx) => {
   *   const { draft, notes } = await ctx.flow.values(["draft", "notes"]);
   *   return complete({ result: { draft, notes } });
   * });
   * ```
   */
  async values(names: string[], options: {
    /**
     * Whether to keep the values for the rest of this run. The workflow's `valueConfig` decides by
     * default.
     */
    localCache?: boolean;
  } = {}): Promise<Record<string, unknown>> {
    return await this.ctx.valueMany(names, options);
  }

  /**
   * Starts smaller Flows for this one at once. In a handler return {@link waitForChildren} instead.
   *
   * After this call the worker no longer holds the Flow, and does nothing with what the handler
   * returns: the Flow is in `waitState`, or already in `success` with `wait: "none"`.
   *
   * @param children - The Flows to start.
   * @param options - The group's name, and what happens to it when this Flow ends.
   * @returns The bytes `OK`.
   * @throws {@link FlowAlreadyExistsError} when a child's id is taken.
   *
   * @example Start thumbnails, and do not wait for them
   * ```ts
   * new WorkflowClient(client).workflow({ type: "film" }).state("queued", async (ctx) => {
   *   await ctx.flow.spawnChildren([{ id: `${ctx.id}:thumbnail`, type: "thumbnail" }], {
   *     wait: "none",
   *     success: "publish",
   *     onParentClosed: "abandon_children"
   *   });
   * });
   * ```
   */
  async spawnChildren(children: ChildSpec[], options: Parameters<FerricStoreClient["spawnChildren"]>[2] = {}): Promise<unknown> {
    return await this.ctx.endRun(async () => await this.ctx.client.spawnChildren(this.ctx.id, children, {
      ...options,
      fencingToken: options.fencingToken ?? this.ctx.fencingToken,
      leaseToken: options.leaseToken ?? this.ctx.leaseToken,
      partitionKey: options.partitionKey ?? this.ctx.partitionKey
    }));
  }

  /**
   * Reads how the children of this Flow ended, and what they returned.
   *
   * @typeParam TResult - The type of the children's results after decoding.
   * @param groupId - The group's name. `"default"` by default.
   * @param options - The largest result to read.
   * @returns Each child with its status, result or error.
   * @throws {@link FerricStoreError} when this Flow has no such group.
   *
   * @example In the state after the wait
   * ```ts
   * new WorkflowClient(client).workflow({ type: "film" }).state("publish", async (ctx) => {
   *   const { children, summary } = await ctx.flow.childResults<{ url: string }>();
   *   console.log(`${summary.completed} of ${summary.total} sizes`);
   *   return complete({ result: children.map((child) => child.result?.url) });
   * });
   * ```
   */
  async childResults<TResult = unknown>(
    groupId = "default",
    options: {
      /** The largest result to read, in bytes. */
      maxBytes?: number;
    } = {}
  ): Promise<ChildGroupResults<TResult>> {
    const group = await this.ctx.client.childResults<TResult>(this.ctx.id, {
      ...options,
      groupId,
      partitionKey: this.ctx.partitionKey
    });
    if (group == null) throw new FerricStoreError(`Flow ${this.ctx.id} has no child group ${groupId}`);
    return group;
  }
}
