# Concepts

Seven words explain nearly everything in this SDK. This page follows one order
through them.

```ts run
import { FerricStoreClient, JsonCodec } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });

// A Flow: one piece of work. It has an id, a type and a state.
await client.create("order-7", { type: "order", state: "pack", payload: { sku: "book-7" } });

// A claim: this worker holds the Flow for 30 seconds. That is its lease.
const [order] = await client.claimJobs("order", { worker: "packer-1", limit: 1, leaseMs: 30_000 });
if (!order) throw new Error("nothing to do");
console.log(order.id, "is", order.state, "with fencing token", order.fencingToken);

// The two tokens in `order` prove that we hold it. Move it to the next state.
await client.transition(order.id, { ...order, fromState: "running", toState: "ship" });
console.log("now it waits in", (await client.get("order-7"))?.state);
await client.close();
```

It prints:

```text
order-7 is running with fencing token 1
now it waits in ship
```

Most programs do not call `claimJobs` and `transition` themselves: a
[queue worker](queues.md) or a [workflow worker](workflows.md) does it for them.
But this is what happens underneath.

## Flow

A **Flow** is one piece of work: an order, an e-mail, a film to encode. The server
keeps it on disk until some days after it is done. It has

- an **id** that you choose, such as `order-7`. Two Flows cannot have the same one,
  so an id made from the thing it is about also stops doubles;
- a **payload**: its input;
- a **result** or an **error** once it has ended;
- optionally [named values, attributes and facts about its states](payloads.md).

## Type

The **type** says what kind of work it is: `order`, `email`. Workers ask for work by
type. Rules such as "try five times" are set for a type.

## State

The **state** says where the Flow is. You choose the names: `charge`, `pack`,
`waiting-for-payment`. Four names belong to the server:

| State | Meaning |
| --- | --- |
| `running` | A worker holds it. `runState` says which state it was claimed from |
| `completed` | The end: it worked |
| `failed` | The end: it did not work, or all retries are used up |
| `cancelled` | The end: somebody called it off |

A new Flow is in the state `queued` unless you say otherwise. A Flow that waits
costs nothing: no worker is busy with it, and it can wait for months.

## Due time

A Flow is **due** when a worker may take it: at once, or not before the `runAtMs` you
gave. "Remind the customer in three days" is a move to the state `remind` with
`runAtMs: Date.now() + 3 * 86_400_000`. Among Flows that are due, those of a higher
**priority** (0, 1 or 2) go first, then those that have waited longest.

## Lease

A worker that claims a Flow gets a **lease**: for `leaseMs` (30 seconds by default)
nobody else can take it. If the worker crashes, the lease runs out and another
worker takes over. Nothing has to notice the crash.

Work that takes longer than its lease must extend it. Queue and workflow workers do
that for you as long as your function runs.

## Fencing token

Suppose a worker is not dead, only slow. Its lease ran out, another worker took the
order and shipped it, and now the slow one wakes up and wants to write "failed".

To stop that, each claim raises the Flow's **fencing token** by one. Whoever wants to
change the Flow must show the token of the current claim, together with the lease
token. The slow worker shows an old one and gets a `StaleLeaseError`. It must then
stop: its result no longer counts.

The tokens come with the claim. `{ ...job }` passes them on; workers do it for you.

## Attempts

When the work fails, the Flow is tried again. **Attempts** counts how often. By
default there are three retries, after 1, 2 and 4 seconds, and then the Flow is
`failed`. See [Retries and errors](retries.md).

This means that **your function can run more than once for the same Flow**: after an
error, and also when a worker dies after the work but before it could say so. Give
other systems an idempotency key made from the Flow's id, and look at
[`step()`](workflows.md#do-a-thing-once).

## Partition

A **partition** is a group of Flows that belong together, usually all Flows of one
customer: `partitionKey: "customer-42"`. It is good for three things:

- lists and counts look at one partition: "the open orders of customer 42";
- an id must only be unique within its partition;
- a state in `fifo` mode works through each partition strictly in order.

The partition is part of the Flow's address. If you made it with one, you must name
it in every later call, or the Flow is not found:

```ts
await client.create("order-8", { type: "order", partitionKey: "customer-42" });

await client.get("order-8");                                   // undefined
await client.get("order-8", { partitionKey: "customer-42" });  // the order
```

Workers take Flows without a partition unless you tell them otherwise.
`partitionKey: "ANY"` takes them all.

Leave the partition out when you do not need it. The server then spreads the Flows
by itself.

## What does the server do, and what your program?

The server stores Flows, hands them out, counts attempts and time, and keeps the
history. It never runs your code. Your code is normal TypeScript: a function gets a
Flow and says what happens next. Programs in different languages can share the work:
a TypeScript worker does `charge`, one in Go does `ship`.

## Next

[Queues](queues.md) for work with one step, [Workflows](workflows.md) for more.
