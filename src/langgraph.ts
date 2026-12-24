/**
 * Lets graphs of LangGraph.js keep their progress and their memory in FerricStore, and run inside
 * Flows.
 *
 * - {@link FerricStoreSaver} stores a graph's checkpoints, so that a thread continues after a
 *   restart.
 * - {@link FerricStoreStore} is long-term memory that all threads share.
 * - {@link LangGraphFlow} runs a graph as a step of a workflow, with leases, retries, timers and
 *   signals.
 *
 * Install `@langchain/langgraph` and `@langchain/core` next to this package. The saver and the
 * store need the FerricStore (Elixir) server; ferricstore2 has only Flows.
 *
 * @example A graph that remembers its thread
 * ```ts
 * import { END, MessagesAnnotation, START, StateGraph } from "@langchain/langgraph";
 * import { FerricStoreClient } from "@ferricstore/ferricstore";
 * import { FerricStoreSaver } from "@ferricstore/ferricstore/langgraph";
 *
 * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388");
 * const graph = new StateGraph(MessagesAnnotation)
 *   .addNode("answer", async () => ({ messages: [{ role: "assistant", content: "It arrives on Monday." }] }))
 *   .addEdge(START, "answer")
 *   .addEdge("answer", END)
 *   .compile({ checkpointer: new FerricStoreSaver(client) });
 *
 * await graph.invoke(
 *   { messages: [{ role: "user", content: "Where is order-1001?" }] },
 *   { configurable: { thread_id: "customer-42" } }
 * );
 * ```
 *
 * @packageDocumentation
 */

export {
  FerricStoreSaver,
  type FerricStoreSaverOptions,
  type LangGraphChannelVersions,
  type LangGraphPendingWrite
} from "./langgraph/checkpoint.js";
export {
  FerricStoreStore,
  type FerricStoreStoreOptions
} from "./langgraph/store.js";
export {
  LangGraphFlow,
  LangGraphFlowContext,
  LangGraphFlowRun,
  type FerricFlowHandlerContext,
  type InvokableLangGraph,
  type LangGraphFlowOptions,
  type LangGraphInvocationConfig,
  type LangGraphOutcomeMapper
} from "./langgraph/flow.js";
export type {
  FerricStoreCommandClient,
  FerricStoreLockOptions
} from "./agent-persistence/durability.js";
