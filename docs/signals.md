# Signals

Use a signal when a Flow must wait for something outside: a payment, a decision by a
person, a message from another system. The Flow waits in the server, for minutes or months,
and no worker is busy with it. The signal moves it on.

```ts run
import { FerricStoreClient, JsonCodec, WorkflowClient, complete } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "awaiting-payment" });

orders.state("pack", async (ctx) => {
  const { amount } = await ctx.value("payment") as { amount: number };
  console.log(`paid ${amount}, packing ${ctx.id}`);
  return complete();
});

// The shop makes the order. No worker takes care of "awaiting-payment".
await orders.start("order-7", { payload: { sku: "book-7" } });

// Later, the payment service calls your webhook.
const webhook = { id: "evt_1", order: "order-7", amount: 1_999 };
await orders.signal(webhook.order, {
  signal: "paid",
  ifState: "awaiting-payment",
  transitionTo: "pack",
  idempotencyKey: webhook.id,
  values: { payment: { amount: webhook.amount } }
});

await orders.worker().runOnce();
await client.close();
```

It prints:

```text
paid 1999, packing order-7
```

## The parts of a signal

| Option | What it does |
| --- | --- |
| `signal` | The name of what happened. It is kept in the history |
| `ifState` | It moves only from this state, or from one of these |
| `transitionTo` | Where the Flow goes. It needs `ifState` |
| `runAtMs` | It is due there at this time, and not at once |
| `idempotencyKey` | The event's own id. A second signal with it changes nothing |
| `values` | What the signal brings along, as named values |

Webhooks are delivered more than once. With the `idempotencyKey` that does no harm. One difference
between the servers: when the first signal moved the Flow, ferricstore2 answers the second like the
first, and FerricStore refuses it with `state mismatch`. Read that as "done before".

A signal needs no lease and no tokens, so any program can send one.

`ifState` is checked only together with `transitionTo`. A signal that does not move the Flow is
taken in any state, also after the Flow has ended.

## Too early or too late

When the signal should move the Flow and it is not in `ifState`, the signal is refused with a `FerricStoreError` that says
`ERR flow state mismatch`. The signal is not kept for later. Two cases are common:

- **Too late**: the order was cancelled while the customer paid. Read the Flow and decide.
- **Too early**: the payment came before the Flow got to its waiting state. Put the Flow into the
  waiting state first, and then start what brings the signal.

While a worker holds a Flow, its state is `running`. A signal that should move it from
`awaiting-payment` is refused then, too.

```ts
try {
  await client.signal("order-7", { signal: "paid", ifState: "awaiting-payment", transitionTo: "pack" });
} catch (error) {
  if (!(error instanceof FerricStoreError)) throw error;
  const order = await client.get("order-7");
  if (order?.state !== "cancelled") throw error;
  console.log("paid, but cancelled: send the money back");
}
```

## Wait, but not for ever

A time limit is a due time in the waiting state. Whoever comes first wins: the signal, or the
worker of that state.

```ts
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "ask-for-payment" });

orders.state("ask-for-payment", async (ctx) => {
  await sendEmail(ctx.id, "Please pay within three days");
  return transition("awaiting-payment", { runAtMs: Date.now() + 3 * 86_400_000 });
});
// Runs only when three days have passed without a signal.
orders.state("awaiting-payment", async () => complete({ result: "not paid" }));
orders.state("pack", async () => complete({ result: "packed" }));
```

## Leave a note without moving

Without `transitionTo` the Flow stays where it is, and the values are stored. This works while a worker
holds it too, for example to show progress or to ask it to stop early:

```ts
await client.signal("film-7", { signal: "stop-soon", values: { stop: true } });
```

Such a value is seen in the next claim, or with `ctx.flow.get()`.

## A person decides

For a decision that must be on record, with who decided and why, add an
[approval](governance.md#approvals). The approval keeps the question, and the signal moves the Flow.

## Next

- [Children](children.md): wait for other Flows.
- [Schedules](schedules.md): wait for a time of the calendar.
