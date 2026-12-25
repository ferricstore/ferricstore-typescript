# Limits, budgets, circuits, approvals and effects

Most work can be repeated without harm. Some cannot: it costs money, it annoys a customer, or
another company counts your calls. These five tools are for that work.

| You want to … | Use |
| --- | --- |
| charge a card once, whatever happens to the worker | an [effect](#effects) |
| ask a person before something large happens | an [approval](#approvals) |
| spend no more than an amount per day | a [budget](#budgets) |
| make no more than some calls at the same time | a [limit](#limits) |
| leave a broken service alone for a while | a [circuit](#circuits) |

They are records in the server that all your workers share. None of them stops a worker by itself:
your code asks first and then acts on the answer. The one exception is [a limit in the
policy](#a-limit-the-server-keeps), which holds by itself.

```ts run
import { FerricStoreClient, JsonCodec } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });

await client.create("order-7", { type: "order", state: "charge", payload: { amount: 1_999 } });
const [order] = await client.claimJobs("order", { worker: "payments-1", limit: 1 });
if (!order) throw new Error("nothing to do");

const reserve = async () => await client.effectReserve(order.id, "charge", "payment", {
  ...order,
  operationDigest: "sha256:amount=1999;currency=EUR",
  idempotencyKey: "order-7:charge"
});

console.log("first:", String((await reserve()).status));
// … here you call the payment service, which answers with the id ch_123 …
await client.effectConfirm(order.id, "charge", { ...order, externalId: "ch_123" });

// If the work is repeated, the server knows that the card was charged.
console.log("again:", String((await reserve()).status));
await client.close();
```

It prints:

```text
first: reserved
again: confirmed
```

## Effects

An **effect** is something your code does in another system and that the server cannot undo: a charge, a
parcel, a letter. Write down what you are about to do, do it, and write down that it is done.

```ts
const effect = await client.effectReserve(job.id, "charge", "payment", {
  ...job,
  operationDigest: "sha256:amount=1999;currency=EUR",
  idempotencyKey: `${job.id}:charge`
});

if (String(effect.status) !== "confirmed") {
  const charge = await chargeCard(`${job.id}:charge`, 1_999);
  await client.effectConfirm(job.id, "charge", { ...job, externalId: charge.id });
}
```

The answer to `effectReserve` tells you what to do:

| `decision` | `status` | Meaning |
| --- | --- | --- |
| `reserved` | `reserved` | New: go ahead |
| `already_reserved` | `reserved` | An earlier attempt came this far, and nobody knows whether it worked. Ask the other system, or repeat the call with the same idempotency key |
| `already_reserved` | `confirmed` | It is done. Do not do it again |
| `already_reserved` | `failed`, `compensated` | It was tried and did not happen, or was taken back. To try again, reserve an effect with a new name |

`operationDigest` is a hash of what you will do. The same effect with another digest is refused, which
catches an order that was changed in between.

Afterwards there are three ends, and each is final: `effectConfirm`, `effectFail` when it did not happen, and
`effectCompensate` when it was taken back before it was confirmed. To give money back after a confirmed charge,
reserve a new effect such as `refund`.

When do you need this and not [`step()`](workflows.md#do-a-thing-once)? `step()` is enough when the other system
accepts an idempotency key. Effects help when it does not, when you must be able to say later what
was done, or when one Flow does several such things.

`client.governanceLedger(id)` lists everything a Flow did outside, for the day somebody asks why a customer was
charged.

## Approvals

An **approval** is a question to a person: may this refund go out? It keeps who asked, who decided, when and
why.

```ts
// In the workflow: ask, and wait without keeping a worker busy.
await client.approvalRequest("refund-1001", {
  flowId: "order-1001",
  scope: "refunds",
  reason: "refund of 900 EUR",
  timeoutMs: 86_400_000
});
await client.transition(job.id, { ...job, fromState: "running", toState: "waiting-for-approval" });

// In your back office: show what is open …
for (const approval of await client.approvalList({ status: "pending", scope: "refunds" })) {
  console.log(String(approval.id), String(approval.reason));
}

// … and when somebody presses the button, record it and move the Flow on.
await client.approvalApprove("refund-1001", { approver: "team-lead" });
await client.signal("order-1001", {
  signal: "refund-approved",
  ifState: "waiting-for-approval",
  transitionTo: "refund"
});
```

The approval is only the record. The [signal](signals.md) moves the Flow. A second decision about the same
question is refused. After `timeoutMs` the question counts as `expired`.

The server does not check who approves: your back office does.

## Budgets

A **budget** is an amount for a period of time, such as a million tokens a day for one customer. Set aside what
the work may cost, do it, and then say what it did cost.

```ts
const scope = "tokens:customer-42";
const reservationId = `${job.id}:summary`;
try {
  await client.budgetReserve(scope, 2_000, { limit: 1_000_000, windowMs: 86_400_000, reservationId });
  await client.budgetCommit(scope, reservationId, 1_730); // the other 270 go back
} catch (error) {
  if (!(error instanceof FerricStoreError) || error.retryAfterMs == null) throw error;
  // Used up: come back when the next window begins.
  await client.release(job.id, { ...job, reason: "budget used up", runAtMs: Date.now() + error.retryAfterMs });
}
```

`limit` and `windowMs` are needed the first time and are then remembered. Amounts are whole numbers: count
cents, not euros. Reserving again under the same `reservationId` takes nothing more, so a repeated attempt is
safe. If you did not do the work, give the reservation back with `budgetRelease`.

## Limits

A **limit** is a number of things that may happen at the same time, such as 50 calls to one service. Each
worker borrows some credits, uses one for each call, and gives it back when the call is over.

```ts
const shardId = 3; // a number that this worker keeps
await client.limitLease("ocr-calls", { shardId, amount: 10, ttlMs: 60_000, limit: 50 });

const spent = await client.limitSpend("ocr-calls", { shardId, amount: 1 });
try {
  await refreshExchangeRates();
} finally {
  const reservationIds = (spent.reservation_ids as unknown[]).map(String);
  await client.limitRelease("ocr-calls", { shardId, reservationIds });
}
```

You can get fewer credits than you asked for: read the answer. `limitSpend` throws when you have none
left. A worker that disappears loses its credits after `ttlMs`, and others can have them. Give `ttlMs` to
`limitSpend` too when the call may take longer than the rest of the lease.

For "so many calls per minute" and not "at the same time", FerricStore servers also have
[rate limits](key-value.md#rate-limits).

### A limit the server keeps

The server can also limit by itself how many Flows of one state run at once. You then need no credits:

```ts
await client.installPolicy("migration", { states: { queued: { maxRunning: 2 } } });
```

A claim that asks for more than there is room for is refused as a whole, with a `GovernanceError`. Workers
then ask for fewer by themselves, or wait. This needs ferricstore2, or a FerricStore newer than 0.12.26.

## Circuits

A **circuit** is a switch that tells all workers to leave a service alone. The first worker that sees the service
fail opens it, the others look before they call.

```ts
const circuit = await client.circuitGet("payments");
const restsUntil = Number(circuit?.opened_at_ms ?? 0) + Number(circuit?.open_ms ?? 0);

if (String(circuit?.status) === "open" && Date.now() < restsUntil) {
  await client.release(job.id, { ...job, reason: "payments resting", runAtMs: restsUntil });
} else {
  try {
    await chargeCard(job.id, 1_999);
    if (circuit) await client.circuitClose("payments");
  } catch (error) {
    await client.circuitOpen("payments", { openMs: 60_000 });
    throw error;
  }
}
```

The server does not count failures and does not hold work back. It keeps the switch and the time.

## See everything

`client.governanceOverview()` counts effects, approvals, budgets, limits and circuits for a status page.
`budgetList`, `limitList` and `approvalList` give the details.

## When a call is refused

You get a `GovernanceError`, and `error.reason` says which rule it was:

| `error.reason` | It means |
| --- | --- |
| `budget_exhausted` | The budget has not that much left. `error.retryAfterMs` says when it starts anew. |
| `limit_exhausted` | No credits are left, or as many Flows run as the policy allows. |
| `effect_denied` | A policy does not allow this effect. |

Two refusals are no `GovernanceError`, because no rule is behind them: an effect that was reserved with another
digest, and a second answer to an approval. They are a `FerricStoreError`, with the server's code
`GOVERNANCE_CONFLICT` in `error.raw`.

## Next

- [Workflows: do a thing once](workflows.md#do-a-thing-once)
- [Signals](signals.md)
