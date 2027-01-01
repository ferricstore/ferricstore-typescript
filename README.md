# FerricStore for TypeScript

Work that must not be lost: a payment to take, an e-mail to send, a film to encode, an order
that waits three days for an answer. Your program hands it to FerricStore, your workers do it,
and the server remembers where each piece is, who has it and what happened, also after a crash.

Your code stays ordinary TypeScript: a function for a job, or one for each step of a workflow.

## Install

```bash
npm install @ferricstore/ferricstore @ferricstore/ferricstore2
```

You need Node.js 22.22 or newer. The first package is this SDK, with ESM and CommonJS builds. The
second is a small server that the SDK starts inside your program, for macOS and Linux. Leave it
out when you connect to a server.

## A first job

```ts run
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.embedded({ dataDir: "./data", codec: new JsonCodec() });
const emails = new QueueClient(client).queue("email");

// One part of your program puts work in. It is on disk when the call returns.
await emails.enqueue("welcome-42", { payload: { to: "ada@example.com" } });

// Another part does it. If this function throws, the job is tried again later.
await emails.worker().runOnce(async (job) => {
  const { to } = job.payload as { to: string };
  console.log("sending to", to);
  return { sent: true };
});

const email = await client.get("welcome-42", { payload: true });
console.log(email?.state, email?.result);
await client.close();
```

It prints:

```text
sending to ada@example.com
completed { sent: true }
```

To share the work between programs and machines, [start a server](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/quickstart.md#use-a-server)
and change one line:

```ts
const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
```

## A workflow that waits

This order is charged, waits for a message from the warehouse, and then sends a receipt. While it
waits, no program has to run:

```ts
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });

orders.state("charge", async (ctx) => {
  const { id } = await chargeCard(`order:${ctx.id}`, 1_999);
  return transition("waiting-for-parcel", { values: { charge: id } });
});
orders.state("send-receipt", async (ctx) => {
  await sendReceipt(ctx.id);
  return complete();
});

await orders.start("order-7");
await orders.worker().runOnce();

// Later, from the warehouse's program:
await client.signal("order-7", { signal: "sent", ifState: "waiting-for-parcel", transitionTo: "send-receipt" });
```

## Guides

Start with the [Quickstart](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/quickstart.md) and [Concepts](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/concepts.md).

| | |
| --- | --- |
| Do work | [Queues](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/queues.md) · [Workflows](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/workflows.md) · [Check a workflow](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/check.md) · [Retries and errors](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/retries.md) · [Payloads and values](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/payloads.md) · [Children](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/children.md) · [Signals](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/signals.md) · [Schedules](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/schedules.md) · [Limits, budgets, approvals and effects](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/governance.md) · [Push](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/push.md) |
| Look at it | [Queries](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/queries.md) · [History, rewind and forks](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/history.md) · [S3 Flow archive](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/archive.md) · [Troubleshooting](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/troubleshooting.md) |
| Run it | [Connections](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/connections.md) · [Security and temporary logins](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/security.md) · [Embedded node](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/embedded.md) · [Production](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/production.md) · [Testing](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/testing.md) |
| More | [Coming from Temporal](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/coming-from-temporal.md) · [Design](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/design.md) · [Key-value stores (legacy)](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/key-value.md) · [Agent frameworks](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/agent-frameworks.md) |

The [list of guides](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/README.md) says when you need which.

Every class, method and option is explained with an example in your editor, and in the reference:
[the package](https://unpkg.com/@ferricstore/ferricstore/docs/api/modules.html) and
[the agent frameworks](https://unpkg.com/@ferricstore/ferricstore/docs/agent-api/modules.html).

## Examples

Whole programs to read and run:

- [queue-worker.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/queue-worker.ts) and [durable-queue.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/durable-queue.ts): a queue and
  its workers
- [order-workflow.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/order-workflow.ts): an order in several steps
- [drive-workers.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/drive-workers.ts): run the workers yourself, as in a test
- [fanout.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/fanout.ts): split a job into parts and join the results
- [signals.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/signals.ts): wait for news from outside
- [value-refs.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/value-refs.ts) and [large-payloads.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/large-payloads.ts): named values
  and large inputs
- [tenant-sync.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/tenant-sync.ts): a workflow that was moved from Temporal
- [kv-store.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/kv-store.ts): the key-value stores
- [langgraph.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/langgraph.ts) and [openai-agents-session.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/openai-agents-session.ts):
  agents

## Server

TypeScript SDK `0.27.0` targets Rust `ferricstore2` (`v0.2.17` or newer). It runs either:

- **embedded** inside your Node.js process via `@ferricstore/ferricstore2` and `FerricStoreClient.embedded()`; or
- **standalone** (single node or cluster) via `npx @ferricstore/ferricstore2` or the `ferricstore2` release binary, connected with `FerricStoreClient.fromUrl()` / `FerricStoreClient.fromUrls()`.

See [Versions](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/production.md#versions) for details.

## Contributing

[Developing the SDK](https://github.com/ferricstore/ferricstore-typescript/blob/main/docs/development.md) shows how to build and test it.
