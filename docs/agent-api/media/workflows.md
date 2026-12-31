# Workflows

Use a workflow when a job goes through several steps: charge the card, pack the
parcel, ship it, ask for a review ten days later. Each step has its own function, its
own retries, and can run on its own machines. If a program stops in the middle, the
order goes on from the step it was at, not from the start.

```ts run
import { FerricStoreClient, JsonCodec, WorkflowClient, complete, transition } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });

orders.state("charge", async (ctx) => {
  const { amount } = ctx.payload as { amount: number };
  console.log(`charging ${amount} for ${ctx.id}`);
  return transition("ship", { values: { chargeId: "ch_123" } });
});

orders.state("ship", async (ctx) => {
  console.log("shipping, paid with", await ctx.value("chargeId"));
  return complete({ result: { trackingNumber: "1Z999" } });
});

await orders.start("order-7", { payload: { sku: "book-7", amount: 1_999 } });

const worker = orders.worker();
while ((await worker.runOnce()).claimed > 0);

console.log((await orders.get("order-7"))?.state);
await client.close();
```

It prints:

```text
charging 1999 for order-7
shipping, paid with ch_123
completed
```

A real worker calls `run()` and works until it is stopped:

```ts
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
orders.state("charge", async () => transition("ship")).state("ship", async () => complete());

const worker = orders.worker({ concurrency: 20, maxIdleSleepMs: 1_000 });
process.once("SIGTERM", () => void worker.drain());
await worker.run();
```

A worker with several states looks at one after the other. When it finds nothing, it asks again
after a quarter of a second, then waits longer each time, up to `maxIdleSleepMs` (5 seconds by
default). When a state has to start at once, give it a worker of its own, which can wait at the
server: `orders.worker({ states: ["charge"], blockMs: 5_000 })`.

## States

A state is a name and a function. What the function returns decides where the Flow goes:

| Return | What happens |
| --- | --- |
| `transition("ship")` | It goes to the state `ship`, for whichever worker does that |
| `complete({ result })`, a plain value, or nothing | It is done |
| `retry({ error })`, or throw | This attempt failed. It is tried again in the same state |
| `fail({ error })` | It ends as `failed`, without another try |
| `release({ reason })` | This worker cannot do it; another one can |
| `waitForChildren([...], { ... })` | It waits for [smaller Flows](children.md) |

`transition` can also set a time: `transition("ask-for-review", { runAtMs: Date.now() + 10 *
86_400_000 })`. The Flow waits in the server for ten days and costs nothing.

A state needs no function in your program. A Flow can wait in `awaiting-payment` until a
[signal](signals.md) moves it, and `ship` can be done by a program in another language.

## Who does what?

`worker({ states: ["encode"] })` works on some of the states only. This is how the
steps that need a graphics card go to the machines that have one:

```ts
const films = new WorkflowClient(client).workflow({ type: "film", initialState: "encode" });
films.state("encode", async () => transition("publish"));
films.state("publish", async () => complete());

const onGpuMachines = films.worker({ states: ["encode"], concurrency: 2 });
const elsewhere = films.worker({ states: ["publish"], concurrency: 50 });
```

When a worker dies, its Flow comes to the next worker of the workflow that asks for work,
also to one that asked for another state. That worker calls the function of the state the
Flow is **in**. When it does not do that state, it puts the Flow back, and a worker that
does it takes over: a film that was left in `encode` never goes to `publish` like that.

A program that only starts Flows registers no functions at all: `orders.start(id, ...)`
is enough.

## Prefer warm states and coordinate worker pools

On `ferricstore2 0.2.18` or newer, a workflow worker serving several states can prefer whichever
states are warm right now (static list or a function called before each claim), optionally paired
with `preferPartitions` or an opt-in `workerPool`:

```ts
let warmState = "encode";
const worker = workflow.worker({
  partitionKey: "ANY",
  preferStates: () => [warmState],
  preferWindowMs: 60_000,
  workerPool: {
    pool: "media-workers",
    partitionKeys: ["tenant-a", "tenant-b", "tenant-c"]
  }
});
```

- Up to 16 unique non-empty state names (`"running"` and `"any"` are refused), with
  `max(1, preferPartitions.length) * max(1, preferStates.length) <= 64`.
- When both preferred partitions and preferred states are active, partition rank decides before
  state rank inside `preferWindowMs`, and `workerPool` automatically slices assigned partitions to
  fit within the 64-pair limit.

## What the function gets

`ctx` has the id, the payload and the values of the Flow:

- `ctx.id`, `ctx.payload`, `ctx.partitionKey`;
- `ctx.stateName`: the state it was claimed from;
- `await ctx.value("chargeId")` and `ctx.valueMany([...])`: what earlier steps stored;
- `ctx.step(...)` and `ctx.advance(...)`: see below;
- `ctx.flow`: more calls for this Flow, such as `ctx.flow.history()`;
- `ctx.client`: everything else.

Move the Flow by returning something. `ctx.flow.transition()`, `complete()`, `retry()` and `fail()`
do the same at once, in the middle of your function; what the function returns afterwards is
then not used.

## Do a thing once

A function can run twice for the same Flow: a worker can die after it charged the card
and before the server heard of it. `step()` stores what a piece of work returned. In a
second run you get the stored result, and the work is not repeated:

```ts
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });

orders.state("charge", async (ctx) => {
  const step = await ctx.step({
    name: "charge-card",
    toState: "send-receipt",
    run: () => chargeCard(`order:${ctx.id}`, 1_999)
  });
  return step.applied ? step : transition("send-receipt");
});
```

- `applied: true` means that the work ran now, and the Flow is at `send-receipt` already.
  Return the step: the worker goes on with the next state's function.
- `applied: false` means that the result came from an earlier run. The Flow has not
  moved, so say where it goes.

Two rules:

- **The step name must remain stable across retries** and across releases of your program:
  it is how the stored result is found. Use another name for each step.
- One gap remains. If the process stops after the card was charged and before the result
  was stored, the work runs again. So **external systems still need the same stable
  provider idempotency key** each time, such as `order:order-7`. Payment services accept
  one. For systems that do not, see [effects](governance.md#effects).

`step()` first renews the lease. When the Flow was lost to another worker, the work does
not even start.

## Keep the Flow for the next step

After `transition` the Flow goes back, and any worker takes the next step. When the same
worker should go on at once, use `advance`: it saves the way back and the new claim.

```ts
new WorkflowClient(client).workflow({ type: "order" })
  .state("queued", async (ctx) => await ctx.advance("pack", { values: { shelf: "B-12" } }))
  .state("pack", async () => complete());
```

If the worker dies now, the Flow goes on at `pack` and not at `queued`. So every state that
`advance` or `step` moves to needs a function.

`stepContinue()` remains available only as a deprecated low-level migration API. Use
`advance`, or `step` when there is a result to keep.

## Rules for the states

The retries and the `fifo` mode of a state are kept in the server. Send them when your
program starts:

```ts
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
orders.state("charge", async () => transition("ship"), {
  leaseMs: 60_000,
  mode: "fifo",
  retryPolicy: { maxRetries: 5, baseMs: 2_000, maxMs: 60_000 }
});
orders.state("ship", async () => complete());

await orders.installPolicy({ retentionTtlMs: 30 * 86_400_000 });
```

Without `installPolicy()`, `mode` and `retryPolicy` have no effect. It replaces the whole
policy of the type, so that a rule you delete from the code is gone from the server too.
With `replace: false` other rules stay. More rules for a state go under `states`:
`orders.installPolicy({ states: { charge: { maxRunning: 5 } } })` lets five payments run at once,
over all workers.

`leaseMs`, `claimValues` and the other options of a state belong to the worker and need
no installing.

## Waiting costs nothing

A waiting workflow does not occupy a worker. A Flow that waits for a time, a signal or
its children is a record in the server, and your programs can stop in the meantime. When it is
due, any available worker can acquire a fresh lease and go on. Everything that the next
step needs must therefore be in the Flow: in its payload, its values or its attributes,
not in a variable.

## Changing a workflow that is running

Flows can live for weeks, and you will release new code in the meantime. Nothing is
replayed: the server knows only the state's name, and your current code does the rest.

- New states and changed functions need no care.
- Before you delete or rename a state, look whether Flows are still in it:
  `client.countByState("order", "old-state")`. Keep its function until the count is 0, or
  let it return `transition("new-state")`.
- Keep the names of steps.

## Start and work at once

When the caller waits for the first step, make the Flow and claim it in one go. If this
process stops, a worker finds the Flow and finishes it:

```ts
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
const order = await orders.startAndClaim("order-8", { worker: "checkout-1", payload: { amount: 1_999 } });
const { job } = await client.step(order, {
  name: "charge-card",
  toState: "ship",
  run: () => chargeCard(`order:${order.id}`, 1_999)
});
// Hand it on: a worker does the rest.
await client.transition(job.id, { ...job, fromState: "running", toState: "ship" });
```

## Next

- [Check a workflow](check.md): find a state without a function before you run it
- [Retries and errors](retries.md)
- [Signals](signals.md) and [Children](children.md)
- [Security and temporary logins](security.md)
- [Testing](testing.md)
