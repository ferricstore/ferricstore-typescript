# Testing

Test queues and workflows against a real server, not against a mock: a mock agrees with
whatever you believed. A real one starts in a moment, inside your test.

```ts run
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { complete, FerricStoreClient, JsonCodec, transition, WorkflowClient } from "@ferricstore/ferricstore";

const dataDir = await mkdtemp(join(tmpdir(), "orders-test-"));
const client = await FerricStoreClient.embedded({ dataDir, codec: new JsonCodec() });

// The program under test takes its services as parameters, so a test can pass its own.
const charged: string[] = [];
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });
orders.state("charge", async (ctx) => {
  charged.push(ctx.id);
  return transition("ship");
});
orders.state("ship", async () => complete({ result: { shipped: true } }));

await orders.start("order-7");
const worker = orders.worker();
while ((await worker.runOnce()).claimed > 0);

const order = await orders.get("order-7", { payload: true });
assert.deepEqual(charged, ["order-7"]);
assert.equal(order?.state, "completed");
console.log("one charge,", order?.result);

await client.close();
await rm(dataDir, { recursive: true });
```

It prints:

```text
one charge, { shipped: true }
```

`embedded()` needs the package `@ferricstore/ferricstore2` as a development dependency;
see [Embedded node](embedded.md). For code that uses the [key-value
stores](key-value.md), start a [server in Docker](quickstart.md#use-a-server).

## Drive the workers yourself

`run()` works until it is stopped, which a test does not want. `runOnce()` claims once,
runs the functions, and returns what it did:

```ts
const { claimed, completed, retried } = await queue.worker().runOnce(async () => ({ sent: true }));
console.log(claimed, completed, retried);
```

A workflow needs one round for each step: repeat until nothing is claimed, as above.
[drive-workers.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/drive-workers.ts)
is a whole program that does it.

## See the error

A worker turns an error in your function into a retry. In a test you want to see it:

```ts
await queue.worker({ exceptionPolicy: "raise" }).runOnce(async (job) => {
  await sendEmail(String(job.payload), "Hello");
});
```

Now `runOnce()` throws the error.

## Skip the waiting

A reminder after an hour, tested in a moment. Start the node with `clientClock: true`, so
that it believes the time you give, and claim with a worker whose clock is ahead:

```ts run
import { complete, FerricStoreClient, JsonCodec, transition, WorkflowClient } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.embedded({ dataDir: "./test-data", clientClock: true, codec: new JsonCodec() });
const trial = new WorkflowClient(client).workflow({ type: "trial", initialState: "started" });
trial.state("started", async () => transition("remind", { runAtMs: Date.now() + 3_600_000 }));
trial.state("remind", async () => complete());

await trial.start("trial-1");
await trial.worker().runOnce();

const now = await trial.worker().runOnce();
const inAnHour = await trial.worker({ nowMs: Date.now() + 3_600_001 }).runOnce();
console.log(now.claimed, inAnHour.claimed);
await client.close();
```

It prints:

```text
0 1
```

Without `clientClock` the node goes by its own clock and ignores `nowMs`. A FerricStore
server accepts `nowMs` as it is.

Test retries in the same way: let the first try throw, then claim with a later `nowMs`.

## Give each test its own data

- One node for a test file is enough. Use other ids or another partition in every test.
- Tests on a shared server: put something random into the type, such as
  `` `order-${randomUUID()}` ``, so that two runs do not take each other's jobs.

## Test the crash

What happens when a worker dies in the middle? Claim a job, do not finish it, and let the
lease run out:

```ts
await client.claimJobs("email", { worker: "crashed", leaseMs: 1_000 });
await new Promise((resolve) => setTimeout(resolve, 1_100));

const [again] = await client.claimJobs("email", { worker: "next" });
console.log(again?.id); // the same job
```

Then call your function twice for the same job and look whether anything happened twice
that must not. [Do a thing once](workflows.md#do-a-thing-once) shows how to prevent it.

## Next

- [Check a workflow](check.md): what can be found without running it
- [Production](production.md)
- [tenant-sync.ts](https://github.com/ferricstore/ferricstore-typescript/blob/main/examples/tenant-sync.ts):
  a workflow with parallel parts whose services are parameters
