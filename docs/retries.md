# Retries and errors

Things fail: a mail server is down for a minute, an address does not exist, a machine is
switched off. This page shows what is tried again, when, and which errors your own code
should handle.

```ts run
import { FerricStoreClient, JsonCodec, QueueClient, fail } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });

// Two retries, a tenth of a second apart.
await client.installPolicy("email", {
  retry: { maxRetries: 2, backoff: "fixed", baseMs: 100, maxMs: 100, jitterPct: 0 }
});

const emails = new QueueClient(client).queue("email");
await emails.enqueue("welcome-1", { payload: { to: "ada@example.com" } });
await emails.enqueue("welcome-2", { payload: { to: "nobody" } });

let attempts = 0;
const worker = emails.worker({ blockMs: 500 });
for (let round = 0; round < 4; round += 1) {
  await worker.runOnce(async (job) => {
    const { to } = job.payload as { to: string };
    if (!to.includes("@")) return fail({ error: "not an address" }); // no use in trying again
    attempts += 1;
    throw new Error("mail server is down");                          // this may pass
  });
}

console.log(`welcome-1: ${(await client.get("welcome-1"))?.state} after ${attempts} attempts`);
console.log(`welcome-2: ${(await client.get("welcome-2"))?.state} at once`);
await client.close();
```

It prints:

```text
welcome-1: failed after 3 attempts
welcome-2: failed at once
```

## When your function fails

| Your function … | What happens |
| --- | --- |
| throws | A failed attempt. The server chooses when to try again |
| returns `retry({ error, runAtMs })` | The same, at a time you choose |
| returns `fail({ error })` | It ends as `failed`. For errors that waiting does not cure |
| returns `release({ reason })` | It goes back and counts as no attempt. For reasons that are the worker's own: disk full, shutting down |
| never returns, because the process died | The lease runs out, and another worker takes the Flow |

By default there are three retries, after 1, 2 and 4 seconds, each a little shorter or longer
so that jobs that failed together do not come back together. When they are used up, the Flow ends as `failed`
and is kept with its last error for 7 days.

## Set the rules

Rules belong to a type and live in the server, so all workers follow them. Set them when
your program starts:

```ts
await client.installPolicy("payment", {
  retry: {
    maxRetries: 8,
    backoff: "exponential", // or "linear", "fixed", "none"
    baseMs: 2_000,          // 2 s, 4 s, 8 s …
    maxMs: 300_000,         // … but never more than 5 minutes
    exhaustedTo: "needs-help"
  },
  states: { "send-receipt": { retry: { maxRetries: 3 } } }
});
```

With `exhaustedTo`, a Flow that has used up its retries does not end. It goes to a state of
your own, where a person or another program looks at it.

`client.installPolicy()` changes what you name and leaves the other rules alone; `replace: true` sets
exactly what you give. Two programs that edit the same rules can use `expectedGeneration`, the
number from `client.policyGet()`: the second one gets a `StalePolicyGenerationError` in place of
undoing the first one's work.

A workflow can hold these rules next to its functions: see
[Rules for the states](workflows.md#rules-for-the-states).

## A time limit for the whole

`maxActiveMs` gives up on a Flow a certain time after it was made, whatever it is doing. It ends
as `failed` with the reason `max_active_ms`:

```ts
await client.create("checkout-5", { type: "checkout", maxActiveMs: 10 * 60_000 });
```

## Look at failures

```ts
for (const { id, partitionKey } of await client.failures("payment", { partitionKey: "customer-42" })) {
  const payment = await client.get(id, { partitionKey, payload: true });
  console.log(id, payment?.error);
}
```

A thrown error is stored with its message. The stack is left out, because it can show paths and
secrets; the worker option `includeErrorStack: true` adds it.

When the reason is cured, [`rewind`](history.md#go-back-and-do-it-again) brings a failed Flow
back.

## Errors in your own calls

Every error of the server is a `FerricStoreError` or a class made from it. These are worth
handling:

| Error | Meaning | What to do |
| --- | --- | --- |
| `FlowAlreadyExistsError` | The id is taken | Often fine: the request came twice. `idempotent: true` accepts it |
| `FlowNotFoundError` | No Flow with this id in this partition | Check the `partitionKey` |
| `StaleLeaseError` | You no longer hold the Flow | Stop. Another worker has it, and your result does not count |
| `FlowWrongStateError` | It is not in the state you expected | Read it again and decide anew |
| `OverloadedError` | The server has no room now | Wait and send it again; `create` has already done so |
| `GovernanceError` | A budget is used up, a limit is full, an approval is missing | `reason` says which, `retryAfterMs` when to try again. See [Governance](governance.md#when-a-call-is-refused) |
| `FlowBatchError` | A large batch broke in the middle | `completedItems` says what is stored; send the rest |
| `FlowQueryError` | A query is wrong or too costly | `code`, `detail` and `hint` say what to change |
| `ArchiveError` | An S3 archive pack could not be read, restored, or fully erased | Check `reason`; for `erase_incomplete`, fix the underlying issue and call `archiveErase()` again. See [S3 Flow archive](archive.md) |
| `ConnectionClosedError`, `RequestTimeoutError` | No answer | See below |

```ts
try {
  await client.create("order-1001", { type: "order" });
} catch (error) {
  if (!(error instanceof FlowAlreadyExistsError)) throw error;
  console.log("this order is on its way already");
}
```

`error.code` is a name for programs, `error.message` is for people, and `error.raw` is the
server's answer as it came.

## When there is no answer

After a `RequestTimeoutError` or a `ConnectionClosedError` you do not know whether the server
did what you asked. A `RequestNotSentError` is the good case: the call never left this program.
Make calls so that they can be repeated:

- `create` and `enqueue`: an id made from the thing it is about, and `idempotent: true`;
- `signal`: an `idempotencyKey`;
- `complete`, `retry`, `fail`, `transition`: send the same call with the same tokens. If the
  first one arrived, the second is accepted and changes nothing. If another worker has the
  Flow by then, you get a `StaleLeaseError`, and there is nothing left for you to do.

[Production](production.md#when-an-answer-is-lost) lists every other call.

The client connects again by itself, once per call. It does not send a write again on its own
when the first one may have arrived.

## Errors of the worker itself

`run()` goes on after trouble that passes:

- **The server is away.** The worker asks again after 0.1 seconds, then waits longer each time, up
  to 5 seconds. Whatever it held is given out again when its lease has run out.
- **A job was lost**: its lease ran out and another worker took it, or somebody moved it. The
  outcome does not count. `runOnce()` counts such jobs in the `lost` of its result.
- **The answer to one job is refused**, or cannot be stored. The other jobs keep their outcomes.
- **A limit is full**: the type has [a limit on how many run at once](governance.md#limits). The
  worker asks for fewer, or waits for room.

The first two are told as warnings of the process. Give `onWarning` to do something else with them:

```ts
const worker = queue.worker({
  blockMs: 5_000,
  onWarning: (message, error) => console.warn(message, error)
});
```

`run()` ends with an error when waiting does not help: the password is wrong or a right is missing,
the server was never there, or a command was refused for another reason. Let your process manager
start the program again then, so that you notice it.

## Next

- [Workflows: do a thing once](workflows.md#do-a-thing-once)
- [History](history.md)
- [Troubleshooting](troubleshooting.md)
