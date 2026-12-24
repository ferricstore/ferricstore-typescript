# Design

Why the SDK works the way it does. Read it when you want to know what you can rely on, or
before you change the SDK itself.

## The Flow is the truth, not your code

A workflow is a record on the server: its type and id, the state it is in, its values, who holds
it, what was tried, and its history. A worker claims the record, runs an ordinary function, and
writes one of five outcomes back:

```ts
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });

orders.state("charge", async (ctx) => {
  const { sku, amount } = ctx.payload as { sku?: string; amount: number };
  if (sku == null) return fail({ error: "nothing was ordered" });
  if (process.env.PAYMENTS === "off") return release({ reason: "payments are off here" });
  const { id } = await chargeCard(`order:${ctx.id}`, amount);
  if (id === "") return retry({ error: "the payment service is busy" });
  return transition("ship", { values: { charge: id } });
});
orders.state("ship", async () => complete({ result: { shipped: true } }));
```

Other systems run your function again from the start to find out where it was. This one does not.
So your code may read the clock, use random numbers and change from one release to the next, and
nothing has to be registered, wrapped or compiled in a special way.

It also means that no program owns a workflow. One state can be handled by a TypeScript worker,
the next by a service in Go and the last in Python.

## What the SDK does

- It turns method calls into `FLOW.*` commands and answers into objects, over the native protocol
  or HTTP. Bytes stay bytes.
- `Queue` and `Workflow` are thin: a claim, your function, an outcome. Everything they do can be
  done with `FerricStoreClient`, and what has no method yet with `client.command()`.
- Payloads are encoded by a codec in your program. The server does not look into them.

## A step is stored together with its result

`step()` checks that the worker still holds the Flow, runs your function, and stores its result
and the move to the next state in one command. When the Flow comes back later, the stored result
is returned and the function is not run. If the process dies before the result was stored, the
function runs again: that gap cannot be closed from here, so services outside need an
idempotency key that stays the same.

The function runs where you call it, in the same thread. The SDK has no pool of threads. For work
that keeps the processor busy, use Node's worker threads or a process of its own.

## Waiting is a record, not a program

A timer, a signal, an approval or a schedule is on disk before the worker lets the Flow go. So a
Flow that waits takes no place in a worker, and any worker can go on with it.

## Speed

- Many calls share one connection.
- Calls for many Flows, such as `enqueueMany` and `completeJobs`, are one request.
- A worker brings the payload along with the claim, and only those named values that you name.
- All the storage is in the server. No other database is involved.
