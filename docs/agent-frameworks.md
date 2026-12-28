# Agent frameworks

A LangGraph agent stops when its process ends, and nobody starts it again. `LangGraphFlow` runs it
as a step of a [workflow](workflows.md): the server keeps the work, gives it to another worker
when one dies, tries again after an error, and lets it wait days for a person.

| You want | Use |
| --- | --- |
| The agent as a step of a larger job, with retries | [`LangGraphFlow`](#run-a-graph-as-a-step-of-a-workflow) |
| A question to a person in the middle of a graph | [`interruptState`](#ask-a-person-and-go-on) |
| The steps that a graph has done, kept for the next try | [A checkpointer of LangGraph](#where-the-steps-of-a-graph-are-kept) |
| An agent of the OpenAI Agents SDK | [Call it in a handler](#an-agent-of-the-openai-agents-sdk) |

Your nodes, tools and model calls run in your program.

```bash
npm install @ferricstore/ferricstore @langchain/langgraph @langchain/core
```

`LangGraphFlow` has an entry point of its own, `@ferricstore/ferricstore/langgraph`, so the
package loads LangGraph only when you ask for it.

## Run a graph as a step of a workflow

`LangGraphFlow` makes a compiled graph the handler of a state:

```ts run
import { Annotation, END, MemorySaver, START, StateGraph } from "@langchain/langgraph";
import { FerricStoreClient, JsonCodec, WorkflowClient, complete, transition } from "@ferricstore/ferricstore";
import { LangGraphFlow } from "@ferricstore/ferricstore/langgraph";

const Question = Annotation.Root({ question: Annotation<string>(), answer: Annotation<string>() });
const graph = new StateGraph(Question)
  .addNode("reply", ({ question }) => ({ answer: `About "${question}": it arrives on Monday.` })) // your model
  .addEdge(START, "reply")
  .addEdge("reply", END)
  .compile({ checkpointer: new MemorySaver() }); // for a test: see below

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
const support = new WorkflowClient(client).workflow({ type: "support", initialState: "think" });
const agent = new LangGraphFlow(graph, {
  onComplete: (run) => transition("send", { values: { answer: run.value.answer } })
});

support.state("think", (ctx) => agent.handler(ctx));
support.state("send", async (ctx) => {
  console.log("mail:", await ctx.value("answer"));
  return complete();
});

await support.start("question-1", { payload: { question: "Where is order-1001?" } });
const worker = support.worker();
while ((await client.get("question-1"))?.state !== "completed") await worker.runOnce();
await client.close();
```

```text
mail: About "Where is order-1001?": it arrives on Monday.
```

- The payload of the Flow is the input of the graph. The option `input` makes another one.
- Without `onComplete` the Flow is completed with the graph's output as its result. That must be
  something your codec can write: LangChain messages are not JSON, so take the text out.
- An error in the graph means another try, as the state's [retry policy](retries.md) says. The next
  try goes on from the last checkpoint and does not begin again. `recoverExisting: false` begins
  again each time.
- Each Flow has a LangGraph thread of its own, the same in every try. `threadId` chooses another.
- The nodes find the Flow in `runtime.context`: its `id`, `payload` and `values`.

## Ask a person, and go on

A node can stop with `interrupt(question)`. `interruptState` lets the Flow wait in that state,
without a worker, until a [signal](signals.md) brings the answer:

```ts run
import { Annotation, END, MemorySaver, START, StateGraph, interrupt } from "@langchain/langgraph";
import { FerricStoreClient, JsonCodec, WorkflowClient } from "@ferricstore/ferricstore";
import { LangGraphFlow } from "@ferricstore/ferricstore/langgraph";

const Refund = Annotation.Root({ euro: Annotation<number>(), approved: Annotation<boolean>() });
const graph = new StateGraph(Refund)
  .addNode("ask", ({ euro }) => ({ approved: interrupt<string, boolean>(`Refund ${euro} euro?`) }))
  .addEdge(START, "ask")
  .addEdge("ask", END)
  .compile({ checkpointer: new MemorySaver() });

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
const refunds = new WorkflowClient(client).workflow({ type: "refund", initialState: "decide" });
const agent = new LangGraphFlow(graph, { interruptState: "waiting" });

refunds.state("decide", (ctx) => agent.handler(ctx));
refunds.state("decided", async (ctx) => await agent.resume(ctx, await ctx.value("answer")));

await refunds.start("refund-1", { payload: { euro: 140 } });
const worker = refunds.worker();
while ((await client.get("refund-1"))?.state !== "waiting") await worker.runOnce();

// Later, when the manager clicks:
await refunds.signal("refund-1", {
  signal: "answered",
  ifState: "waiting",
  transitionTo: "decided",
  values: { answer: true }
});
while ((await client.get("refund-1"))?.state !== "completed") await worker.runOnce();

const refund = await client.get("refund-1", { payload: true });
console.log(refund?.result);
await client.close();
```

```text
{ euro: 140, approved: true }
```

To keep the question for your screen, give `onInterrupt: (run) => transition("waiting", { values: {
question: run.interruptValues[0] } })` in place of `interruptState`. Without either, a graph that
asks ends the Flow as `failed`.

## Where the steps of a graph are kept

After every step LangGraph stores the state of the graph with a *checkpointer*. The next try reads
it and goes on from there, so the checkpointer has to keep it where every worker finds it:

| Checkpointer | Keeps it | For |
| --- | --- | --- |
| `MemorySaver`, comes with LangGraph | in the memory of this process | tests, and the examples on this page |
| `SqliteSaver`, from `@langchain/langgraph-checkpoint-sqlite` | in a file | a small program on one machine |
| `PostgresSaver`, from `@langchain/langgraph-checkpoint-postgres` | in PostgreSQL | workers on several machines |

With `MemorySaver` an agent whose process died begins again, and one that waits for an answer cannot
go on in another process. The server keeps the Flow in all three cases: its state, its tries, and
the payload that the graph began with.

- **Checkpoints hold everything your agent saw:** prompts, answers, results of tools. Protect them
  like the data of your customers.
- **A checkpoint does not make a tool safe to repeat.** A node that dies after it sent a mail runs
  again. Give the mail service a key that is the same each time, such as `${runtime.context.id}:mail`:
  see [Doing things once](production.md#doing-things-once).

## An agent of the OpenAI Agents SDK

There is no adapter to learn: call the agent in a handler. The Flow keeps the question, tries again
when the model is overloaded, and keeps the answer as its result.

```ts
import { Agent, run } from "@openai/agents";

const agent = new Agent({ name: "Support", instructions: "Help with orders." });
const support = new WorkflowClient(client).workflow({ type: "support", initialState: "asked" });

support.state("asked", async (ctx) => {
  const { finalOutput } = await run(agent, String(ctx.payload));
  return complete({ result: finalOutput });
});
```

Each try calls the model from the beginning. The same rule as above counts for its tools: give every
outside service a key made from `ctx.id`.

## The checkpointer, store and session of this package

`FerricStoreSaver`, `FerricStoreStore` and `FerricStoreSession` are **legacy**. They keep their data
with key-value commands, which `ferricstore2` does not have, also not an [embedded
node](embedded.md): the first call ends with `is not supported by this server`. They stay in the
package for programs that import them. In their place take a [checkpointer of
LangGraph](#where-the-steps-of-a-graph-are-kept), one of its stores for what an agent should know in
all conversations, and a session of the Agents SDK.

## Next

- [langgraph.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/langgraph.ts):
  a whole program
- [Workflows](workflows.md) and [Signals](signals.md)
