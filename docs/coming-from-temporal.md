# Coming from Temporal

For people who know Temporal: what the same things are called here, and what works in
another way.

The main difference: Temporal keeps your workflow function alive by running it again from
the start and filling in what it already knows. Here nothing is run again to restore a
position. A workflow is a set of named states with one function for each. The function
returns where to go, that is stored, and any worker takes the next state.

In Temporal:

```text
async function order(id) {
  await charge(id);
  await sleep("1 hour");
  await sendReceipt(id);
}
```

The same here:

```ts run
import { complete, FerricStoreClient, JsonCodec, transition, WorkflowClient } from "@ferricstore/ferricstore";

async function charge(id: string): Promise<void> { console.log("charge", id); }
async function sendReceipt(id: string): Promise<void> { console.log("receipt for", id); }

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });

orders.state("charge", async (ctx) => {
  await charge(ctx.id);
  return transition("send-receipt", { runAtMs: Date.now() + 100 }); // an hour, in real life
});
orders.state("send-receipt", async (ctx) => {
  await sendReceipt(ctx.id);
  return complete();
});

await orders.start("order-7");
await orders.worker().runOnce();
await orders.worker({ states: ["send-receipt"], blockMs: 1_000 }).runOnce(); // waits until it is due
await client.close();
```

It prints:

```text
charge order-7
receipt for order-7
```

Between the two states there is no program that waits, only a record in the server.

## The words

| Temporal | Here |
| --- | --- |
| Workflow function | A workflow type with a function for each state |
| Workflow id | The Flow's id |
| Task queue | The type and the state: workers claim by them |
| `await` on an activity | A state whose function does the work and returns `transition()` |
| Activity result kept in the history | [`ctx.step()`](workflows.md#do-a-thing-once): stores the result together with the move |
| Local variables across an `await` | [Named values](payloads.md#named-values-from-one-step-to-the-next) |
| `executeChild`, `Promise.all` over children | [`waitForChildren()`](children.md) and `ctx.flow.childResults()` |
| Signal | [`client.signal()`](signals.md) |
| Query | `client.get(id)` for one Flow |
| Search attributes | Attributes, and [queries](queries.md) |
| `sleep`, timers | `transition("next", { runAtMs })` |
| Retry policy | A policy for the type and for each state: [Retries](retries.md) |
| Heartbeat, activity timeout | The lease, renewed by the worker while your function runs |
| Workflow execution timeout | `maxActiveMs` |
| Schedules, cron workflows | [Schedules](schedules.md) |
| Reset | [`rewind`](history.md#go-back-and-do-it-again) |
| `continueAsNew` | Not needed: a long history does not slow a Flow down |
| `patched()`, versioning | Not needed for changed code. [Keep the function](workflows.md#changing-a-workflow-that-is-running) of every state in which Flows still are |
| Web UI, CLI | The dashboard of the server, and the [`ferric` command](https://github.com/ferricstore/command-line) |

## What to expect when you move a workflow

- **You rewrite the workflow function.** Each `await` that has to survive a crash becomes a
  state. The activities stay the ordinary functions they are.
- **A Flow goes on at its state, not inside a function.** When a function calls `step()`
  twice and the worker dies between them, the Flow is at the `toState` of the first step. So
  that state needs a function too.
- **Activities still need idempotency keys**, as they do with Temporal: a worker can die after
  the work and before its result was stored.
- **A stored outcome counts once.** A worker that lost its lease cannot move the Flow, however
  late it answers.
- **There are no rules for the code in a function.** It may read the clock, use random numbers
  and call services, because it is never run again to restore a position.

## When Temporal fits better

A workflow that is mostly program logic, with many awaits in a row, loops over awaits and deep
conditions, is easier to write as one function. Here it would become many small states. Queues,
pipelines, approvals, and work that programs in several languages share fit well here.

The safest way to find out is to move one such workflow first, beside the existing ones.

## A whole example

[tenant-sync.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/tenant-sync.ts)
is a Temporal workflow that was moved: it runs several integrations side by side, waits for all
of them, and branches twice on their results. The original is in the comment at its top.

## Next

- [Workflows](workflows.md)
- [Testing](testing.md)
