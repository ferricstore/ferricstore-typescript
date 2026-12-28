// A LangGraph agent as a step of a workflow. It asks a person before it refunds money, and the
// Flow waits for the answer without a worker.
import { Annotation, END, MemorySaver, START, StateGraph, interrupt } from "@langchain/langgraph";
import { FerricStoreClient, JsonCodec, WorkflowClient } from "@ferricstore/ferricstore";
import { LangGraphFlow } from "@ferricstore/ferricstore/langgraph";

const Refund = Annotation.Root({ euro: Annotation<number>(), approved: Annotation<boolean>() });
const graph = new StateGraph(Refund)
  .addNode("ask", ({ euro }) => ({ approved: interrupt<string, boolean>(`Refund ${euro} euro?`) }))
  .addEdge(START, "ask")
  .addEdge("ask", END)
  // Workers on several machines need a checkpointer that they share, such as PostgresSaver.
  .compile({ checkpointer: new MemorySaver() });

const client = await FerricStoreClient.fromUrl(
  process.env.FERRICSTORE_URL ?? "ferric://127.0.0.1:6388",
  { codec: new JsonCodec() }
);
const refunds = new WorkflowClient(client).workflow({ type: "example-refund", initialState: "decide" });
const agent = new LangGraphFlow(graph, { interruptState: "waiting" });

refunds.state("decide", (ctx) => agent.handler(ctx));
refunds.state("decided", async (ctx) => await agent.resume(ctx, await ctx.value("answer")));

const id = `refund-${Date.now()}`;
await refunds.start(id, { payload: { euro: 140 } });
const worker = refunds.worker();
while ((await client.get(id))?.state !== "waiting") await worker.runOnce();
console.log("waiting for a person");

await refunds.signal(id, {
  signal: "answered",
  ifState: "waiting",
  transitionTo: "decided",
  values: { answer: true }
});
while ((await client.get(id))?.state !== "completed") await worker.runOnce();
console.log((await client.get(id, { payload: true }))?.result);
await client.close();
