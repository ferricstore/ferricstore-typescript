import { createHash } from "node:crypto";

import { Command } from "@langchain/langgraph";
import type { RunnableConfig } from "@langchain/core/runnables";

import { complete, fail, transition, type Outcome } from "../outcomes.js";

/**
 * The config of one run of a graph: LangGraph's own, with any further fields.
 *
 * @example Allow more steps
 * ```ts
 * const config: LangGraphInvocationConfig = { recursionLimit: 50, tags: ["support"] };
 * ```
 */
export type LangGraphInvocationConfig = RunnableConfig & {
  /** What the nodes find in `runtime.context`. */
  context?: unknown;
} & Record<string, unknown>;

/**
 * What {@link LangGraphFlow} needs from a graph. The result of LangGraph's `compile()` has it.
 *
 * @typeParam Input - What the graph takes.
 * @typeParam Output - What it returns.
 *
 * @example A stand-in for a test
 * ```ts
 * const graph: InvokableLangGraph<{ question: string }, { answer: string }> = {
 *   invoke: async () => ({ answer: "It arrives on Monday." })
 * };
 * const agent = new LangGraphFlow(graph);
 * ```
 */
export interface InvokableLangGraph<Input = unknown, Output = unknown> {
  /**
   * Runs the graph until it ends or is interrupted.
   *
   * @param input - What to start with, a `Command` to resume, or `null` to continue from the last
   *   checkpoint.
   * @param options - Thread, context and metadata.
   * @returns What the graph gives back.
   *
   * @example A graph of your own making
   * ```ts
   * const echo: InvokableLangGraph<{ question: string }, { answer: string }> = {
   *   invoke: async (input) => ({ answer: input === null ? "continued" : "started" })
   * };
   * ```
   */
  invoke(input: Input | Command | null, options?: LangGraphInvocationConfig): Promise<Output>;
  /**
   * Reads the thread's last checkpoint. It lets {@link LangGraphFlow} see whether a run was begun
   * before. Without it every try starts anew.
   *
   * @param options - Which thread.
   * @returns LangGraph's snapshot of the state.
   *
   * @example Say that nothing was begun
   * ```ts
   * const fresh: InvokableLangGraph<{ question: string }, { answer: string }> = {
   *   invoke: async () => ({ answer: "It arrives on Monday." }),
   *   getState: async () => undefined
   * };
   * ```
   */
  getState?(options: LangGraphInvocationConfig): Promise<unknown>;
}

/**
 * The part of `WorkflowContext` that {@link LangGraphFlow} uses. Any workflow handler's `ctx` fits;
 * build one yourself in a test.
 *
 * @example In a test
 * ```ts
 * const flow: FerricFlowHandlerContext = {
 *   id: "question-1", type: "support", state: "running", logicalState: "asked",
 *   payload: { question: "Where is order-1001?" }, values: {}
 * };
 * const outcome = await new LangGraphFlow(graph).handle(flow);
 * ```
 */
export interface FerricFlowHandlerContext {
  /** The Flow's id. */
  readonly id: string;
  /** The workflow state that the handler is for. */
  readonly logicalState: string;
  /** The group the Flow belongs to. */
  readonly partitionKey?: string;
  /** The Flow's payload, decoded. */
  readonly payload: unknown;
  /** The Flow's state on the server: `running` while a worker holds it. */
  readonly state: string;
  /** What kind of work it is. */
  readonly type: string;
  /** The Flow's named values that came with the claim. */
  readonly values: Record<string, unknown>;
}

/**
 * What the nodes of a graph find in `runtime.context` when {@link LangGraphFlow} runs it: the Flow,
 * and the thread's name.
 *
 * Set `context` in {@link LangGraphFlowOptions} to give them something else.
 *
 * @example A node that uses the Flow's id
 * ```ts
 * const lookUp = async (_state: unknown, runtime: { context?: LangGraphFlowContext }) => {
 *   await sendReceipt(runtime.context?.id ?? "unknown");
 *   return {};
 * };
 * ```
 */
export class LangGraphFlowContext {
  /** The handler's context, with everything it has. */
  readonly flow: FerricFlowHandlerContext;
  /** The LangGraph thread this run belongs to. */
  readonly threadId: string;
  /** The checkpoint namespace of this run; usually empty. */
  readonly checkpointNs: string;

  /**
   * Made by {@link LangGraphFlow} for each run.
   *
   * @param flow - The handler's context.
   * @param threadId - The LangGraph thread.
   * @param checkpointNs - The checkpoint namespace.
   */
  constructor(flow: FerricFlowHandlerContext, threadId: string, checkpointNs: string) {
    this.flow = flow;
    this.threadId = threadId;
    this.checkpointNs = checkpointNs;
  }

  /** The Flow's id. */
  get id(): string { return this.flow.id; }
  /** What kind of work it is. */
  get type(): string { return this.flow.type; }
  /** The Flow's state on the server. */
  get state(): string { return this.flow.state; }
  /** The group the Flow belongs to. */
  get partitionKey(): string | undefined { return this.flow.partitionKey; }
  /** The Flow's payload, decoded. */
  get payload(): unknown { return this.flow.payload; }
  /** The Flow's named values that came with the claim. */
  get values(): Record<string, unknown> { return this.flow.values; }
}

/**
 * How one run of a graph ended: with a result, or with a question to a person. From
 * {@link LangGraphFlow.invoke}.
 *
 * @typeParam Output - What the graph returns.
 *
 * @example Look at it in a mapper
 * ```ts
 * const agent = new LangGraphFlow(graph, {
 *   onInterrupt: (run: LangGraphFlowRun<{ answer: string }>) =>
 *     transition("ask-a-person", { payload: run.interruptValues })
 * });
 * ```
 */
export class LangGraphFlowRun<Output = unknown> {
  /** What the graph returned. */
  readonly value: Output;
  /** The LangGraph thread. */
  readonly threadId: string;
  /** The checkpoint namespace; usually empty. */
  readonly checkpointNs: string;
  /** LangGraph's interrupts. Empty when the graph has ended. */
  readonly interrupts: readonly unknown[];

  /**
   * Made by {@link LangGraphFlow.invoke}.
   *
   * @param value - What the graph returned.
   * @param threadId - The LangGraph thread.
   * @param checkpointNs - The checkpoint namespace.
   * @param interrupts - LangGraph's interrupts.
   */
  constructor(value: Output, threadId: string, checkpointNs: string, interrupts: readonly unknown[]) {
    this.value = value;
    this.threadId = threadId;
    this.checkpointNs = checkpointNs;
    this.interrupts = interrupts;
  }

  /** Whether the graph waits for an answer. */
  get interrupted(): boolean { return this.interrupts.length > 0; }

  /** What the graph passed to `interrupt()`: the questions themselves. */
  get interruptValues(): readonly unknown[] {
    return this.interrupts.map((item) =>
      item != null && typeof item === "object" && "value" in item
        ? (item).value
        : item);
  }
}

/**
 * Decides what becomes of the Flow after a run of the graph.
 *
 * @typeParam Output - What the graph returns.
 *
 * @example Unsure answers go to a person
 * ```ts
 * const decide: LangGraphOutcomeMapper<{ answer: string }> = (run) =>
 *   run.value.answer === "" ? transition("ask-a-person") : complete({ result: run.value });
 * const agent = new LangGraphFlow(graph, { onComplete: decide });
 * ```
 */
export type LangGraphOutcomeMapper<Output> = (
  run: LangGraphFlowRun<Output>,
  flow: FerricFlowHandlerContext
) => Outcome | Promise<Outcome>;

/**
 * How a {@link LangGraphFlow} starts its graph, and what becomes of the Flow afterwards.
 *
 * Everything is optional: the Flow's payload is the input, the graph's result is the Flow's result.
 *
 * @typeParam Input - What the graph takes.
 * @typeParam Output - What it returns.
 *
 * @example Wait for approval
 * ```ts
 * const options: LangGraphFlowOptions<{ question: string }, { answer: string }> = {
 *   input: (flow) => ({ question: String(flow.payload) }),
 *   interruptState: "waiting-for-approval"
 * };
 * const agent = new LangGraphFlow(graph, options);
 * ```
 */
export interface LangGraphFlowOptions<Input, Output> {
  /** Makes the graph's input from the Flow. The Flow's payload by default. */
  input?: (flow: FerricFlowHandlerContext) => Input | Promise<Input>;
  /**
   * Names the LangGraph thread. By default each Flow has its own, which is the same in every try.
   * Name it yourself to share a thread between Flows.
   */
  threadId?: (flow: FerricFlowHandlerContext) => string | Promise<string>;
  /** The checkpoint namespace, or a function that makes it. Empty by default. */
  checkpointNs?: string | ((flow: FerricFlowHandlerContext) => string | Promise<string>);
  /**
   * Further LangGraph config for each run. Wins over `invokeOptions`; `thread_id` and
   * `checkpoint_ns` in it are replaced.
   */
  config?: (flow: FerricFlowHandlerContext) => LangGraphInvocationConfig | undefined | Promise<LangGraphInvocationConfig | undefined>;
  /** What the nodes find in `runtime.context`. A {@link LangGraphFlowContext} by default. */
  context?: (flow: FerricFlowHandlerContext) => unknown | Promise<unknown>;
  /**
   * What becomes of the Flow when the graph has ended. By default it is completed with the graph's
   * result.
   */
  onComplete?: LangGraphOutcomeMapper<Output>;
  /** What becomes of the Flow when the graph asks a question. Not together with `interruptState`. */
  onInterrupt?: LangGraphOutcomeMapper<Output>;
  /**
   * The state the Flow moves to when the graph asks a question. Without this and `onInterrupt` the
   * Flow fails.
   */
  interruptState?: string;
  /**
   * Whether a new try continues from the last checkpoint. `true` by default; `false` starts the
   * graph again with its input.
   */
  recoverExisting?: boolean;
  /** LangGraph config that is the same for every run, such as `recursionLimit`. */
  invokeOptions?: LangGraphInvocationConfig;
}

/**
 * Runs a LangGraph.js graph as a step of a workflow.
 *
 * The Flow gives the graph what LangGraph has not: a lease so that only one worker runs it,
 * retries, timers, signals and a history. A new try continues from the graph's last checkpoint,
 * when the graph has a checkpointer such as {@link FerricStoreSaver}.
 *
 * @typeParam Input - What the graph takes.
 * @typeParam Output - What it returns.
 *
 * @example An agent that may ask for approval
 * ```ts
 * import { LangGraphFlow } from "@ferricstore/ferricstore/langgraph";
 *
 * const agent = new LangGraphFlow(graph, { interruptState: "waiting-for-approval" });
 * const support = new WorkflowClient(client).workflow({ type: "support", initialState: "asked" });
 * support.state("asked", (ctx) => agent.handler(ctx));
 * support.state("approved", (ctx) => agent.resume(ctx, { approved: true }));
 *
 * await support.start("question-1", { payload: { question: "Please refund order-1001." } });
 * await support.worker({ worker: "support-1", states: ["asked", "approved"] }).runOnce();
 * // a person looks at it, then:
 * await client.signal("question-1", { signal: "approve", ifState: "waiting-for-approval", transitionTo: "approved" });
 * ```
 */
export class LangGraphFlow<Input = unknown, Output = unknown> {
  /** The graph it runs. */
  readonly graph: InvokableLangGraph<Input, Output>;
  private readonly options: LangGraphFlowOptions<Input, Output>;

  /**
   * Prepares a graph for use in workflow handlers. Nothing runs yet.
   *
   * @param graph - The compiled graph.
   * @param options - Input, thread, and what becomes of the Flow afterwards.
   * @throws `TypeError` when both `onInterrupt` and `interruptState` are given.
   *
   * @example The payload is the input, the result is the Flow's result
   * ```ts
   * const agent = new LangGraphFlow(graph);
   * ```
   */
  constructor(graph: InvokableLangGraph<Input, Output>, options: LangGraphFlowOptions<Input, Output> = {}) {
    if (options.onInterrupt != null && options.interruptState != null) {
      throw new TypeError("onInterrupt and interruptState are mutually exclusive");
    }
    if (options.interruptState != null) requireText(options.interruptState, "interruptState");
    this.graph = graph;
    this.options = { ...options };
  }

  /**
   * Makes the LangGraph config for a Flow, without running anything. Use it to look at the same
   * thread with LangGraph's own methods.
   *
   * @param flow - The handler's context.
   * @param graphContext - What the nodes find in `runtime.context`, instead of what the options
   *   say.
   * @returns The config, with the thread's name in `configurable.thread_id` and the Flow's id, type
   *   and state in `metadata`.
   * @throws `TypeError` when a name is empty or `configurable` or `metadata` is not an object.
   *
   * @example Which thread belongs to this Flow?
   * ```ts
   * const agent = new LangGraphFlow(graph);
   * const handler: WorkflowHandler = async (ctx) => {
   *   const { configurable } = await agent.config(ctx);
   *   console.log(ctx.id, configurable?.thread_id);
   *   return await agent.handle(ctx);
   * };
   * ```
   */
  async config(flow: FerricFlowHandlerContext, graphContext?: unknown): Promise<LangGraphInvocationConfig> {
    const invokeOptions = this.options.invokeOptions ?? {};
    const additional = await this.options.config?.(flow) ?? {};
    const baseConfigurable = invokeOptions.configurable ?? {};
    if (typeof baseConfigurable !== "object" || Array.isArray(baseConfigurable)) {
      throw new TypeError("LangGraph invokeOptions configurable must be an object");
    }
    const rawConfigurable = additional.configurable ?? {};
    if (typeof rawConfigurable !== "object" || Array.isArray(rawConfigurable)) {
      throw new TypeError("LangGraph config configurable must be an object");
    }
    const baseMetadata = invokeOptions.metadata ?? {};
    if (typeof baseMetadata !== "object" || Array.isArray(baseMetadata)) {
      throw new TypeError("LangGraph invokeOptions metadata must be an object");
    }
    const rawMetadata = additional.metadata ?? {};
    if (typeof rawMetadata !== "object" || Array.isArray(rawMetadata)) {
      throw new TypeError("LangGraph config metadata must be an object");
    }
    const threadId = requireText(
      await (this.options.threadId?.(flow) ?? defaultThreadId(flow)),
      "threadId"
    );
    const checkpointNsOption = this.options.checkpointNs ?? "";
    const checkpointNs = requireText(
      await (typeof checkpointNsOption === "function" ? checkpointNsOption(flow) : checkpointNsOption),
      "checkpointNs",
      true
    );
    const context = graphContext === undefined
      ? this.options.context != null
        ? await this.options.context(flow)
        : Object.hasOwn(additional, "context")
          ? additional.context
          : Object.hasOwn(invokeOptions, "context")
            ? invokeOptions.context
            : new LangGraphFlowContext(flow, threadId, checkpointNs)
      : graphContext;
    return {
      ...invokeOptions,
      ...additional,
      configurable: {
        ...baseConfigurable,
        ...rawConfigurable,
        checkpoint_ns: checkpointNs,
        thread_id: threadId
      },
      context,
      metadata: {
        ...baseMetadata,
        ...rawMetadata,
        ferricflow_id: flow.id,
        ferricflow_state: flow.logicalState,
        ferricflow_type: flow.type
      }
    };
  }

  /**
   * Runs the graph and gives back how it ended, without deciding about the Flow. Use
   * {@link LangGraphFlow.handle} unless you want to decide yourself.
   *
   * @param flow - The handler's context.
   * @param graphInput - The input, a `Command`, or `null` to continue. When left out: `null` if the
   *   thread has a checkpoint, else the usual input.
   * @param graphContext - What the nodes find in `runtime.context`, instead of what the options
   *   say.
   * @returns The result and the interrupts. Errors of the graph are thrown on, so that the worker
   *   retries.
   *
   * @example Two graphs in one step
   * ```ts
   * const research = new LangGraphFlow(graph, { threadId: (flow) => `${flow.id}:research` });
   * const review = new LangGraphFlow(graph, { threadId: (flow) => `${flow.id}:review` });
   * const handler: WorkflowHandler = async (ctx) => {
   *   const found = await research.invoke(ctx);
   *   return await review.handle(ctx, { question: `Is this right? ${found.value.answer}` });
   * };
   * ```
   */
  async invoke(
    flow: FerricFlowHandlerContext,
    graphInput?: Input | Command | null,
    graphContext?: unknown
  ): Promise<LangGraphFlowRun<Output>> {
    const config = await this.config(flow, graphContext);
    let input = graphInput;
    if (input === undefined) {
      let hasCheckpoint = false;
      if ((this.options.recoverExisting ?? true) && this.graph.getState != null) {
        hasCheckpoint = snapshotHasCheckpoint(await this.graph.getState(config));
      }
      input = hasCheckpoint
        ? null
        : this.options.input == null
          ? flow.payload as Input
          : await this.options.input(flow);
    }
    const value = await this.graph.invoke(input, config);
    const configurable = config.configurable;
    return new LangGraphFlowRun(
      value,
      requireText(configurable?.thread_id, "thread_id"),
      requireText(configurable?.checkpoint_ns ?? "", "checkpoint_ns", true),
      interrupts(value)
    );
  }

  /**
   * Turns a finished run into the outcome for the Flow, by the rules in the options.
   *
   * @param run - From {@link LangGraphFlow.invoke}.
   * @param flow - The handler's context.
   * @returns What the handler should return.
   *
   * @example Look at the result in between
   * ```ts
   * const agent = new LangGraphFlow(graph);
   * const handler: WorkflowHandler = async (ctx) => {
   *   const run = await agent.invoke(ctx);
   *   console.log(ctx.id, run.interrupted ? "has a question" : run.value.answer);
   *   return await agent.outcome(run, ctx);
   * };
   * ```
   */
  async outcome(run: LangGraphFlowRun<Output>, flow: FerricFlowHandlerContext): Promise<Outcome> {
    const mapper = run.interrupted ? this.options.onInterrupt : this.options.onComplete;
    if (mapper != null) return await mapper(run, flow);
    const stateMeta = {
      langgraph_checkpoint_ns: run.checkpointNs,
      langgraph_interrupt_count: run.interrupts.length,
      langgraph_interrupted: run.interrupted,
      langgraph_thread_id: run.threadId
    };
    if (!run.interrupted) return complete({ result: run.value, stateMeta });
    if (this.options.interruptState != null) {
      return transition(this.options.interruptState, { stateMeta });
    }
    return fail({
      error: {
        checkpointNs: run.checkpointNs,
        interruptCount: run.interrupts.length,
        threadId: run.threadId,
        type: "unhandled_langgraph_interrupt"
      },
      stateMeta
    });
  }

  /**
   * Runs the graph and returns the outcome for the Flow. For a handler that has its own input for
   * the graph.
   *
   * @param flow - The handler's context.
   * @param graphInput - The input, a `Command`, or `null` to continue. When left out: `null` if the
   *   thread has a checkpoint, else the usual input.
   * @param graphContext - What the nodes find in `runtime.context`, instead of what the options
   *   say.
   * @returns What the handler should return.
   *
   * @example Add what an earlier step found
   * ```ts
   * const agent = new LangGraphFlow(graph);
   * const handler: WorkflowHandler = async (ctx) => {
   *   const customer = await ctx.value("customer");
   *   return await agent.handle(ctx, { question: `${String(ctx.payload)} (customer: ${String(customer)})` });
   * };
   * ```
   */
  async handle(
    flow: FerricFlowHandlerContext,
    graphInput?: Input | Command | null,
    graphContext?: unknown
  ): Promise<Outcome> {
    return await this.outcome(await this.invoke(flow, graphInput, graphContext), flow);
  }

  /**
   * Answers the graph's question and lets it go on.
   *
   * @param flow - The handler's context.
   * @param value - The answer. The node gets it as the result of `interrupt()`.
   * @param graphContext - What the nodes find in `runtime.context`, instead of what the options
   *   say.
   * @returns What the handler should return.
   *
   * @example The handler of the state after the approval
   * ```ts
   * const agent = new LangGraphFlow(graph, { interruptState: "waiting-for-approval" });
   * const support = new WorkflowClient(client).workflow({ type: "support" });
   * support.state("approved", (ctx) => agent.resume(ctx, { approved: true }));
   * support.state("rejected", (ctx) => agent.resume(ctx, { approved: false }));
   * ```
   */
  async resume(flow: FerricFlowHandlerContext, value: unknown, graphContext?: unknown): Promise<Outcome> {
    return await this.handle(flow, new Command({ resume: value }), graphContext);
  }

  /**
   * A workflow handler that runs the graph. The same as {@link LangGraphFlow.handle} with the Flow
   * alone.
   *
   * Pass it as `(ctx) => agent.handler(ctx)`; without the arrow function it loses its object.
   *
   * @param flow - The handler's context.
   * @returns What becomes of the Flow.
   *
   * @example The whole step is the graph
   * ```ts
   * const agent = new LangGraphFlow(graph);
   * new WorkflowClient(client).workflow({ type: "support" }).state("queued", (ctx) => agent.handler(ctx));
   * ```
   */
  async handler(flow: FerricFlowHandlerContext): Promise<Outcome> {
    return await this.handle(flow);
  }
}

function interrupts(value: unknown): readonly unknown[] {
  if (value == null || typeof value !== "object" || !("__interrupt__" in value)) return [];
  const raw = (value as { __interrupt__?: unknown }).__interrupt__;
  if (raw == null) return [];
  return Array.isArray(raw) ? raw : [raw];
}

function snapshotHasCheckpoint(snapshot: unknown): boolean {
  if (snapshot == null || typeof snapshot !== "object") return false;
  const value = snapshot as Record<string, unknown>;
  if (value.config != null && typeof value.config === "object") {
    const configurable = (value.config as { configurable?: unknown }).configurable;
    if (
      configurable != null &&
      typeof configurable === "object" &&
      typeof (configurable as { checkpoint_id?: unknown }).checkpoint_id === "string"
    ) return true;
  }
  return value.createdAt != null || value.metadata != null;
}

function defaultThreadId(flow: FerricFlowHandlerContext): string {
  const identity = Buffer.concat([
    identityComponent(flow.type),
    identityComponent(flow.partitionKey),
    identityComponent(flow.id)
  ]);
  return `ferricflow:${createHash("sha256").update(identity).digest("hex")}`;
}

function identityComponent(value: string | undefined): Buffer {
  if (value == null) return Buffer.concat([Buffer.from("n"), uint64(0)]);
  const payload = Buffer.from(value, "utf8");
  return Buffer.concat([Buffer.from("s"), uint64(payload.length), payload]);
}

function uint64(value: number): Buffer {
  const result = Buffer.allocUnsafe(8);
  result.writeBigUInt64BE(BigInt(value));
  return result;
}

function requireText(value: unknown, name: string, allowEmpty = false): string {
  if (typeof value !== "string" || (!allowEmpty && value.length === 0) || value.includes("\0")) {
    throw new TypeError(`${name} must be ${allowEmpty ? "text" : "non-empty text"} without NUL bytes`);
  }
  return value;
}
