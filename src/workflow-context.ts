import {
  valueMGetEntries,
  type AdvanceOptions,
  type FerricStoreClient,
  type StepOptions
} from "./client.js";
import { advanceClaim, answerWasLost, durableMutationMayHaveCommitted, runDurableStep } from "./client-durable-step.js";
import { setOwnValue } from "./internal.js";
import {
  alreadyApplied,
  appliedStep,
  replayedStep,
  type AlreadyAppliedOutcome,
  type WorkflowStepResult
} from "./outcomes.js";
import {
  CLAIMED_ITEM_WIRE,
  type ClaimedItem,
  type FencingToken,
  type FlowRecord
} from "./types.js";
import type { Workflow } from "./workflow.js";
import { WorkflowFlowCommands } from "./workflow-flow-commands.js";
import type { MutationCoordinator } from "./workflow-worker-context.js";
import { valueRefToString } from "./workflow-utilities.js";

const MISSING_VALUE = Symbol("ferricstore.missingValue");

/**
 * The Flow that a handler works on: its input, its values, and ways to move it on.
 *
 * @example Read the input and an earlier step's result
 * ```ts
 * new WorkflowClient(client).workflow({ type: "order" }).state("ship", async (ctx) => {
 *   const { sku } = ctx.payload as { sku: string };
 *   const chargeId = await ctx.value("chargeId");
 *   console.log(`shipping ${sku}, paid with ${String(chargeId)}`);
 *   return complete({ result: { shipped: true } });
 * });
 * ```
 */
export class WorkflowContext {
  /** The workflow this handler belongs to. */
  readonly workflow: Workflow;
  /**
   * The claimed Flow as it came from the server. After {@link step} or {@link advance} the tokens
   * in it are old; use `ctx.leaseToken`.
   */
  readonly job: FlowRecord | ClaimedItem;
  /**
   * Further calls for this Flow with id, partition and tokens filled in. See
   * {@link WorkflowFlowCommands}.
   */
  readonly flow: WorkflowFlowCommands;
  private appliedMutation = false;
  private ended = false;
  private currentStateName: string;
  private leaseJob: ClaimedItem;
  private mutationFailure?: unknown;
  private mutationPhase: "idle" | "committing" | "uncertain" = "idle";
  private mutationCoordinator?: MutationCoordinator;
  private readonly valueCache = new Map<string, unknown>();

  /**
   * Made by the worker for each claimed Flow. Make one yourself only to test a handler.
   *
   * @param workflow - The workflow.
   * @param job - The claimed Flow.
   * @param stateName - The state it was claimed from.
   *
   * @example Call a handler without a worker
   * ```ts
   * const orders = new WorkflowClient(client).workflow({ type: "order" });
   * const ctx = new WorkflowContext(orders, job, "queued");
   * console.log(ctx.id, ctx.stateName);
   * ```
   */
  constructor(
    workflow: Workflow,
    job: FlowRecord | ClaimedItem,
    stateName: string
  ) {
    this.workflow = workflow;
    this.job = job;
    this.leaseJob = job;
    this.currentStateName = stateName;
    this.flow = new WorkflowFlowCommands(this);
  }

  /**
   * Connects the context with the worker that renews its lease. For the SDK's own use.
   *
   * @param leaseJob - The claimed Flow.
   * @param coordinator - Pauses the renewal while a step is stored.
   */
  protected configureWorkerMutation(leaseJob: ClaimedItem, coordinator: MutationCoordinator): void {
    this.leaseJob = leaseJob;
    this.mutationCoordinator = coordinator;
  }

  /** The connected client, for everything the context has no method for. */
  get client(): FerricStoreClient {
    return this.workflow.client;
  }

  /**
   * The state the Flow was claimed from, or the step it went on to. The one to compare in a handler
   * that serves several states.
   */
  get stateName(): string {
    return this.currentStateName;
  }

  /** The Flow's id. A good base for idempotency keys of other systems. */
  get id(): string {
    return this.leaseJob.id;
  }

  /** What kind of work it is. */
  get type(): string {
    return this.leaseJob.type ?? this.workflow.type;
  }

  /** Always `running` while the handler runs. See {@link stateName} for the state you mean. */
  get state(): string {
    return this.leaseJob.state;
  }

  /** Another name for {@link stateName}. */
  get logicalState(): string {
    return this.currentStateName;
  }

  /** The Flow's partition. */
  get partitionKey(): string | undefined {
    return this.leaseJob.partitionKey;
  }

  /**
   * The Flow's input, decoded. `undefined` when it has none, or when the state is registered with
   * `claimPayload: false`.
   */
  get payload(): unknown {
    return this.job.payload;
  }

  /**
   * The named values that came with the claim, as chosen by `claimValues`. Read others with
   * {@link value}.
   */
  get values(): Record<string, unknown> {
    return "values" in this.job && this.job.values != null ? this.job.values : {};
  }

  /** Facts about its states: state to name to value. Text values are bytes; use `String(value)`. */
  get stateMeta(): Record<string, unknown> {
    return "stateMeta" in this.job && this.job.stateMeta != null ? this.job.stateMeta : {};
  }

  /** The state fact that the type's policy indexes, when there is one. */
  get indexedStateMeta(): string | undefined {
    return "indexedStateMeta" in this.job ? this.job.indexedStateMeta : undefined;
  }

  /** The references of its named values, as they were at the claim. */
  get valueRefs(): Record<string, unknown> {
    return "valueRefs" in this.job && this.job.valueRefs != null ? this.job.valueRefs : {};
  }

  /** The current lease token, also after {@link step} and {@link advance}. */
  get leaseToken(): Buffer {
    return Buffer.from(this.leaseJob.leaseToken);
  }

  /** The current fencing token, also after {@link step} and {@link advance}. */
  get fencingToken(): FencingToken {
    return this.leaseJob.fencingToken;
  }

  /** How many changes the Flow had seen when it was claimed. */
  get version(): number {
    return "version" in this.job ? this.job.version : 0;
  }

  /** The Flow it came from, when that was noted or when it is a child. */
  get parentFlowId(): string | undefined {
    return "parentFlowId" in this.job ? this.job.parentFlowId : undefined;
  }

  /** The first Flow of its family. */
  get rootFlowId(): string | undefined {
    return "rootFlowId" in this.job ? this.job.rootFlowId : undefined;
  }

  /** Your own id for it, when it was made with one. */
  get correlationId(): string | undefined {
    return "correlationId" in this.job ? this.job.correlationId : undefined;
  }

  /**
   * Goes to the next state and keeps the Flow. Return the result from the handler; the worker goes
   * on with the next state's handler.
   *
   * Returning {@link transition} is the usual way. This one saves a claim when the same worker does
   * both states.
   *
   * @param toState - The next state.
   * @param options - What to store, and how long to hold the Flow.
   * @returns The outcome to return from the handler.
   * @throws {@link StaleLeaseError} when the Flow was lost.
   *
   * @example Pack and ship without letting go
   * ```ts
   * new WorkflowClient(client).workflow({ type: "order" })
   *   .state("queued", async (ctx) => await ctx.advance("ship", { values: { parcel: "p-1" } }))
   *   .state("ship", async () => complete());
   * ```
   */
  async advance(
    toState: string,
    options: Omit<AdvanceOptions, "toState"> = {}
  ): Promise<AlreadyAppliedOutcome> {
    if (typeof toState !== "string" || toState.length === 0) {
      throw new TypeError("toState must be a non-empty string");
    }
    const current = this.durableClaim();
    const advanceOptions = { ...this.withLease(options, toState), toState };
    await this.beforeCommit();
    let refreshed: ClaimedItem;
    try {
      refreshed = await advanceClaim(this.client, current, advanceOptions);
    } catch (error) {
      this.commitFailed(error);
      throw error;
    }
    this.committed(refreshed, advanceOptions.leaseMs);
    return alreadyApplied(refreshed);
  }

  /**
   * Does a piece of work, stores its result, and goes to the next state, so that the work is not
   * repeated.
   *
   * After a crash the stored result comes back and `run` is not called. One gap is left: when the
   * process stops between the work and the storing, it runs again, so give other systems an
   * idempotency key.
   *
   * If the step ran now (`applied` is `true`), return it: the worker goes on with the next state's
   * handler. If it is a stored one, go on yourself.
   *
   * @typeParam TResult - The type of the result.
   * @param options - The step's name, the work, and the next state.
   * @returns The result, and whether the work ran now.
   * @throws {@link StaleLeaseError} when the Flow was lost.
   * @throws Whatever `run` throws. Then nothing is stored.
   *
   * @example Charge a card, and never twice for the same order
   * ```ts
   * new WorkflowClient(client).workflow({ type: "order" }).state("queued", async (ctx) => {
   *   const charge = await ctx.step({
   *     name: "charge-card",
   *     toState: "send-receipt",
   *     run: () => chargeCard(ctx.id, 1_999)
   *   });
   *   return charge.applied ? charge : transition("send-receipt");
   * });
   * ```
   */
  async step<TResult>(options: StepOptions<TResult>): Promise<WorkflowStepResult<TResult>> {
    let applied = false;
    const stepOptions = this.withLease(options, options.toState);
    const stepped = await runDurableStep(this.client, this.durableClaim(), stepOptions, {
      beforeCommit: async () => await this.beforeCommit(),
      commitFailed: (error) => this.commitFailed(error),
      committed: (job) => {
        applied = true;
        this.committed(job, stepOptions.leaseMs);
      },
      leaseExtended: (leaseMs) => this.mutationCoordinator?.updateLeaseMs?.(leaseMs),
      replayed: (job) => this.replayed(job)
    });
    return applied
      ? appliedStep(stepped.job, stepped.result)
      : replayedStep(stepped.job, stepped.result);
  }

  /**
   * @internal
   *
   * Adds the target state's or worker's lease to options that name none. A shorter one could run
   * out before the worker renews it, and another worker would take the Flow.
   *
   * @param options - What the handler gave.
   * @param toState - The target state, whose configured lease applies when set.
   * @returns The same options, with a lease.
   */
  withLease<T extends { leaseMs?: number }>(options: T, toState?: string): T {
    if (options.leaseMs != null) return options;
    const targetLeaseMs = toState == null ? undefined : this.workflow.stateRegistration(toState)?.leaseMs;
    const leaseMs = this.mutationCoordinator?.leaseMsForState != null
      ? this.mutationCoordinator.leaseMsForState(targetLeaseMs)
      : targetLeaseMs ?? this.mutationCoordinator?.leaseMs;
    return leaseMs == null ? options : { ...options, leaseMs };
  }

  /**
   * @internal
   *
   * Whether this run has already moved the Flow.
   */
  get hasAppliedMutation(): boolean {
    return this.appliedMutation;
  }

  /**
   * @internal
   *
   * The error of a change that may or may not have reached the server.
   */
  get uncertainMutationFailure(): unknown {
    return this.mutationPhase === "uncertain" ? this.mutationFailure : undefined;
  }

  /**
   * @internal
   *
   * Whether such a change exists.
   */
  get hasUncertainMutation(): boolean {
    return this.mutationPhase === "uncertain";
  }

  /**
   * @internal
   *
   * Whether the handler has ended this run by itself, with `ctx.flow`. Nothing is left to settle.
   */
  get hasEnded(): boolean {
    return this.ended;
  }

  /**
   * @internal
   *
   * Sends a change after which this run no longer holds the Flow.
   *
   * @param change - Sends it.
   * @returns What the server answered.
   */
  async endRun<T>(change: () => Promise<T>): Promise<T> {
    await this.beforeCommit();
    try {
      const response = await change();
      this.ended = true;
      this.mutationPhase = "idle";
      return response;
    } catch (error) {
      // A plain refusal is an answer: the Flow is as it was.
      this.commitFailed(error, answerWasLost(error));
      throw error;
    }
  }

  /**
   * @internal
   *
   * Sends a change that gives this run new tokens, and goes on with those.
   *
   * @param toState - The state the Flow goes to.
   * @param change - Sends it.
   * @returns What the server answered.
   */
  async renewClaim<T extends FlowRecord | ClaimedItem>(
    toState: string,
    change: () => Promise<T>,
    leaseMs?: number
  ): Promise<T> {
    await this.beforeCommit();
    try {
      const response = await change();
      this.committed({
        fencingToken: response.fencingToken,
        id: response.id,
        leaseToken: Buffer.from(response.leaseToken),
        partitionKey: this.leaseJob.partitionKey,
        runState: response.runState ?? toState,
        state: response.state,
        type: this.leaseJob.type
      }, leaseMs);
      return response;
    } catch (error) {
      this.commitFailed(error);
      throw error;
    }
  }

  /**
   * @internal
   *
   * Checks that a returned outcome belongs to this run.
   *
   * @param outcome - What the handler returned.
   * @throws An `Error` when it does not.
   */
  assertAppliedOutcome(outcome: AlreadyAppliedOutcome): void {
    if (!this.appliedMutation || !outcome.job.leaseToken.equals(this.leaseJob.leaseToken) ||
        outcome.job.fencingToken !== this.leaseJob.fencingToken) {
      throw new Error("already-applied outcome does not match the workflow's refreshed claim");
    }
  }

  /**
   * Reads one named value of the Flow, for example what an earlier state has stored.
   *
   * It shows the values as they were when the Flow was claimed: one stored during this run is not
   * seen.
   *
   * @param name - The value's name.
   * @param defaultValue - What to return when there is none. `undefined` by default.
   * @param options - Whether to keep it for this run.
   * @returns The decoded value, or `defaultValue`.
   *
   * @example The charge of the step before
   * ```ts
   * new WorkflowClient(client).workflow({ type: "order" }).state("ship", async (ctx) => {
   *   const chargeId = await ctx.value("chargeId", "unknown");
   *   return complete({ result: { chargeId } });
   * });
   * ```
   */
  async value(name: string, defaultValue?: unknown, options: {
    /**
     * Whether to keep the value for the rest of this run. The workflow's `valueConfig` decides by
     * default.
     */
    localCache?: boolean;
  } = {}): Promise<unknown> {
    const useLocalCache = options.localCache ?? this.workflow.valueConfig.localCache;
    if (useLocalCache && this.valueCache.has(name)) {
      const cached = this.valueCache.get(name);
      return cached === MISSING_VALUE ? defaultValue : cached;
    }

    if (Object.hasOwn(this.values, name)) {
      const value = this.values[name];
      if (useLocalCache) {
        this.valueCache.set(name, value);
      }
      return value;
    }

    const ref = valueRefToString(Object.hasOwn(this.valueRefs, name) ? this.valueRefs[name] : undefined);
    if (ref == null) {
      if (useLocalCache) this.valueCache.set(name, MISSING_VALUE);
      return defaultValue;
    }

    const entries = await valueMGetEntries(this.client, [ref], { maxBytes: this.valueMaxBytes() });
    const entry = entries[0];
    if (entry?.found === true) {
      if (useLocalCache) this.valueCache.set(name, entry.value);
      return entry.value;
    }
    if (useLocalCache) this.valueCache.set(name, MISSING_VALUE);
    return defaultValue;
  }

  /**
   * Reads several named values of the Flow with one request.
   *
   * @param names - The values' names.
   * @param options - Whether to keep them for this run.
   * @returns The decoded values by name. A missing one is `undefined`.
   *
   * @example Address and invoice together
   * ```ts
   * new WorkflowClient(client).workflow({ type: "order" }).state("ship", async (ctx) => {
   *   const { address, invoice } = await ctx.valueMany(["address", "invoice"]);
   *   return complete({ result: { address, invoice } });
   * });
   * ```
   */
  async valueMany(names: string[], options: {
    /**
     * Whether to keep the values for the rest of this run. The workflow's `valueConfig` decides by
     * default.
     */
    localCache?: boolean;
  } = {}): Promise<Record<string, unknown>> {
    const result: Record<string, unknown> = {};
    const useLocalCache = options.localCache ?? this.workflow.valueConfig.localCache;
    const namesByRef = new Map<string, string[]>();
    const uniqueNames = new Set<string>();
    for (let index = 0; index < names.length; index += 1) {
      const name = names[index];
      if (!Object.hasOwn(names, index) || typeof name !== "string") {
        throw new TypeError("names must be a dense array of own strings");
      }
      uniqueNames.add(name);
    }

    for (const name of uniqueNames) {
      if (useLocalCache && this.valueCache.has(name)) {
        const cached = this.valueCache.get(name);
        setOwnValue(result, name, cached === MISSING_VALUE ? undefined : cached);
        continue;
      }
      if (Object.hasOwn(this.values, name)) {
        const value = this.values[name];
        setOwnValue(result, name, value);
        if (useLocalCache) this.valueCache.set(name, value);
        continue;
      }
      const ref = valueRefToString(Object.hasOwn(this.valueRefs, name) ? this.valueRefs[name] : undefined);
      if (ref == null) {
        setOwnValue(result, name, undefined);
        if (useLocalCache) this.valueCache.set(name, MISSING_VALUE);
        continue;
      }
      const refNames = namesByRef.get(ref);
      if (refNames == null) {
        namesByRef.set(ref, [name]);
      } else {
        refNames.push(name);
      }
    }

    const refs = [...namesByRef.keys()];
    const entries = await valueMGetEntries(this.client, refs, { maxBytes: this.valueMaxBytes() });
    for (let index = 0; index < refs.length; index += 1) {
      const ref = refs[index];
      if (ref == null) continue;
      const entry = entries[index];
      const value = entry?.found === true ? entry.value : undefined;
      for (const name of namesByRef.get(ref) ?? []) {
        setOwnValue(result, name, value);
        if (useLocalCache) this.valueCache.set(name, entry?.found === true ? value : MISSING_VALUE);
      }
    }
    return result;
  }

  private valueMaxBytes(): number | undefined {
    return this.workflow.stateRegistration(this.currentStateName)?.valueMaxBytes;
  }

  private durableClaim(): ClaimedItem {
    const runState = this.leaseJob.runState ?? (
      this.leaseJob[CLAIMED_ITEM_WIRE] == null ? undefined : this.currentStateName
    );
    if (typeof runState !== "string" || runState.length === 0) {
      throw new TypeError("job.runState must be a non-empty string");
    }
    return {
      ...this.leaseJob,
      leaseToken: Buffer.from(this.leaseJob.leaseToken),
      runState
    };
  }

  private async beforeCommit(): Promise<void> {
    if (this.mutationPhase !== "idle") {
      throw new Error("a durable workflow mutation is already in progress or has an uncertain result");
    }
    await this.mutationCoordinator?.pause();
    this.mutationPhase = "committing";
  }

  private commitFailed(error: unknown, mayHaveCommitted = durableMutationMayHaveCommitted(error)): void {
    if (!mayHaveCommitted) {
      this.mutationFailure = undefined;
      this.mutationPhase = "idle";
      if (!this.ended) this.mutationCoordinator?.resume(this.leaseJob);
      return;
    }
    this.mutationFailure = error;
    this.mutationPhase = "uncertain";
  }

  private committed(job: ClaimedItem, leaseMs?: number): void {
    this.acceptJob(job);
    this.appliedMutation = true;
    this.mutationCoordinator?.resume(job, leaseMs);
  }

  private replayed(job: ClaimedItem): void {
    this.acceptJob(job);
  }

  private acceptJob(job: ClaimedItem): void {
    this.leaseJob = job;
    this.currentStateName = job.runState ?? this.currentStateName;
    this.mutationFailure = undefined;
    this.mutationPhase = "idle";
  }
}
