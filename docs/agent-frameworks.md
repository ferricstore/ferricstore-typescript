# Agent frameworks

An agent forgets everything when its process ends. These adapters keep its memory in
FerricStore: the checkpoints and the long-term memory of LangGraph.js, and the conversations
of the OpenAI Agents SDK. A third one runs a LangGraph graph as a step of a workflow, with
retries, timers and approvals.

```ts
import { Annotation, END, START, StateGraph } from "@langchain/langgraph";
import { FerricStoreClient } from "@ferricstore/ferricstore";
import { FerricStoreSaver } from "@ferricstore/ferricstore/langgraph";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388");

const State = Annotation.Root({
  visits: Annotation<number>({ reducer: (sum, more) => sum + more, default: () => 0 })
});
const graph = new StateGraph(State)
  .addNode("greet", () => ({ visits: 1 }))
  .addEdge(START, "greet")
  .addEdge("greet", END)
  .compile({ checkpointer: new FerricStoreSaver(client) });

// The second run, perhaps on another machine, knows about the first.
const config = { configurable: { thread_id: "customer-42" } };
await graph.invoke({ visits: 0 }, config);
const { visits } = await graph.invoke({ visits: 0 }, config);
console.log(visits); // 2
await client.close();
```

> **Note on `ferricstore2`:** `LangGraphFlow` runs LangGraph graphs inside `ferricstore2`
> workflows. `FerricStoreSaver`, `FerricStoreStore`, and `FerricStoreSession` use legacy key-value
> and lock commands that are retained for semver compatibility and are not supported by
> `ferricstore2` or the [embedded node](embedded.md).

## Install

They have entry points of their own, so the package loads neither framework unless you ask
for it:

```bash
npm install @ferricstore/ferricstore @langchain/langgraph @langchain/core
```

```bash
npm install @ferricstore/ferricstore @openai/agents
```

| Import from | You get |
| --- | --- |
| `@ferricstore/ferricstore/langgraph` | `FerricStoreSaver`, `FerricStoreStore`, `LangGraphFlow` |
| `@ferricstore/ferricstore/openai-agents` | `FerricStoreSession` |

All of them take the `FerricStoreClient` that you have. Whatever codec it uses, they store
their data in a form of their own.

## Checkpoints

`FerricStoreSaver` is a LangGraph checkpointer: give it to `compile()`, as above. It keeps
every checkpoint of a thread, the namespaces of subgraphs, and writes that are not finished.
It uses LangGraph's serializer, so messages and other objects of the framework come back as
they were.

Several processes can work on the same thread. A checkpoint becomes visible only when all of
it is stored, so a crash in between leaves nothing half done, and the same call can be made
again.

## Long-term memory

`FerricStoreStore` keeps what an agent should know in all conversations:

```ts
import { FerricStoreStore } from "@ferricstore/ferricstore/langgraph";

const store = new FerricStoreStore(client);
await store.put(["customers", "42"], "preferences", { language: "en", newsletter: true });

const readers = await store.search(["customers"], { filter: { newsletter: true } });
console.log(readers.map((item) => item.namespace));
```

Filters know `$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in` and `$nin`. A search by
meaning, with `query`, throws an error: there is no vector index, and it does not pretend to
have one.

## A graph as a step of a workflow

A checkpointer lets a graph go on where it was. But who starts it again after a crash, tries
again when the model is overloaded, or wakes it when a person has approved? A Flow does.
`LangGraphFlow` connects the two:

```ts
import { LangGraphFlow } from "@ferricstore/ferricstore/langgraph";

const agent = new LangGraphFlow(graph, { interruptState: "waiting-for-approval" });
const support = new WorkflowClient(client).workflow({ type: "support", initialState: "asked" });

support.state("asked", (ctx) => agent.handler(ctx));
support.state("approved", (ctx) => agent.resume(ctx, { approved: true }));

await support.start("question-1", { payload: { question: "Please refund order-1001." } });
```

- The Flow's payload is the graph's input, and the graph's result is the Flow's result.
- Each Flow has a LangGraph thread of its own, the same in every try. When it has a checkpoint
  already, the graph goes on from there.
- When the graph calls `interrupt()`, the Flow moves to `interruptState` and waits there
  without a worker. A [signal](signals.md) moves it to `approved`, and `resume()` gives the
  graph its answer.
- The nodes find the Flow in `runtime.context`.

Use a checkpointer in such a graph: without one, a new try begins from the start.

Options change each of these: `input`, `threadId`, `context`, `config`, `onComplete` and
`onInterrupt`. `config` wins over `invokeOptions`, also inside `configurable` and `metadata`;
`thread_id`, `checkpoint_ns` and the `ferricflow_*` metadata are always set by the adapter.

## Conversations of the OpenAI Agents SDK

```ts
import { Agent, run } from "@openai/agents";
import { FerricStoreSession } from "@ferricstore/ferricstore/openai-agents";

const agent = new Agent({ name: "Support", instructions: "Help with orders." });
const session = new FerricStoreSession(client, { sessionId: "customer-42" });

await run(agent, "My order is order-1001.", { session });
await run(agent, "When will it arrive?", { session }); // knows which order
```

The conversation is one record: a reader sees it before or after a change, never in between,
and a change that is sent twice counts once. It also has the newer abilities of a session,
which the Agents SDK uses by itself: rewriting the history and changing it in one transaction.
`clearSession()` removes everything.

A session keeps the conversation only. When the run itself must survive a crash, call it from
a [workflow](workflows.md).

## Options they share

| Option | Default | |
| --- | --- | --- |
| `keyPrefix` | `langgraph:checkpoint`, `langgraph:store`, `openai:agents:session` | What the keys on the server begin with. Give each application its own |
| `lockTtlMs` | 5 minutes | How long a lock may last when its process has died |
| `lockWaitMs` | 30 seconds | How long a change waits for another one |
| `lockRetryMs` | 10 ms | How often it looks. Less than `lockTtlMs` |

`FerricStoreSaver` and `FerricStoreStore` also have `scanCount`, how many keys are read at a
time when they list, and the saver takes a LangGraph serializer of your own.

A lock saves work, but it is not what keeps the data right: every change also checks that the
record is still the one that was read. So a process that comes back late cannot overwrite
newer data.

If the session history was written by the first version of this adapter, and your servers have
changed their language setting since, name the old settings in `legacyReceiptLocales`, such as
`["de-DE"]`, until all transactions of that time have been repeated.

## Next

- [langgraph.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/langgraph.ts)
  and
  [openai-agents-session.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/openai-agents-session.ts):
  whole programs
- [Workflows](workflows.md) and [Signals](signals.md)
