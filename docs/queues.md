# Queues

Use a queue when one function does the whole job: send an e-mail, resize a photo,
call a webhook. Jobs go in at one end, and each is done by one of your workers, on
whatever machine it runs.

When a job has several steps, use a [workflow](workflows.md).

```ts run
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
const photos = new QueueClient(client).queue("resize-photo");

await photos.enqueueMany([
  { id: "photo-1", payload: { file: "cat.jpg", width: 800 } },
  { id: "photo-2", payload: { file: "dog.jpg", width: 800 } }
]);

const round = await photos.worker({ concurrency: 2 }).runOnce(async (job) => {
  const { file, width } = job.payload as { file: string; width: number };
  return { url: `https://photos.example.com/${width}/${file}` };
});
console.log(`${round.completed} photos done`);

const photo = await client.get("photo-1", { payload: true });
console.log(photo?.result);
await client.close();
```

It prints:

```text
2 photos done
{ url: 'https://photos.example.com/800/cat.jpg' }
```

## Put jobs in

`enqueue(id, options)` stores one job. When the call returns, the job is on disk.

```ts
await queue.enqueue("receipt:order-1001", {
  payload: { to: "ada@example.com" },
  runAtMs: Date.now() + 5 * 60_000, // not before five minutes from now
  idempotent: true                  // a repeated request is fine
});
```

Choose the id from the thing the job is about. A second job with the same id is
refused with a `FlowAlreadyExistsError`. With `idempotent: true` the same job with the
same content is accepted, so a caller that got no answer can ask again.

`enqueueMany(items, options)` stores as many as you like in one call. Each job is
decided on its own: one id that is taken does not stop the others.

```ts
const answers = await queue.enqueueMany(emails) as unknown[];
const refused = answers.filter((answer) => Array.isArray(answer));
console.log(`${refused.length} were refused`);
```

The answers are in the order of the items: the bytes `ok`, or `["error", message]`. In
one call either all items name a partition or none does. If the connection breaks in
the middle of a very large call, `FlowBatchError.completedItems` says what is stored.

## Do the jobs

A worker claims jobs, calls your function, keeps the leases while it runs, and stores
the outcome. It has three ways to run:

| Method | Use it for |
| --- | --- |
| `run(handler)` | A service: works until it is stopped |
| `runOnce(handler)` | A cron job, a test, or a loop of your own: one claim, then it returns |
| `runBatchOnce(handler)` | Work that is cheaper together: your function gets all jobs of the claim at once |

What your function returns decides about the job:

```ts
await queue.worker().runOnce(async (job) => {
  const { to } = job.payload as { to: string };
  if (!to.includes("@")) return fail({ error: "not an address" }); // ends it, no retries
  await sendEmail(to, "Hello");                                    // a thrown error is retried
  return { sentAt: Date.now() };                                   // done, with a result
});
```

- a plain value, or nothing: the job is done, and the value is its result;
- `fail({ error })`: it cannot be done, so do not try again;
- `retry({ error, runAtMs })`: try again, at a time you choose;
- `release({ reason })`: this worker cannot do it, another one can;
- a thrown error: a failed attempt. It is tried again by the rules of the type.

## How many at once?

`concurrency` is how many functions run at the same time in this worker, 1 by default.
JavaScript has one thread, so more helps when your function waits for something: a
database, a web service. For work that needs the processor, start more processes.

`batchSize` is how many jobs one claim takes at most, 10 by default. With `run()` a
worker claims no more than it has free places for, so a job never waits behind a slow
one while another worker has nothing to do.

A worker with free places claims again as soon as a job is done. `refillStrategy:
"wave"` waits until all jobs of a claim are done, which is right when they share
something expensive such as a loaded model.

Two workers with `concurrency: 10` do up to twenty jobs together. Nothing has to be
divided between them.

## When there is no work

By default a worker that found nothing asks again after 250 ms, then waits longer
each time, up to 5 seconds. With `blockMs` the server holds the question and answers
as soon as a job is due, in all states of a workflow's worker. Use it in services:

```ts
const worker = queue.worker({ concurrency: 20, blockMs: 5_000 });
```

## Many small jobs

For thousands of short jobs per second, use the `throughput` profile:

```ts
const worker = queue.worker({ profile: "throughput", concurrency: 50 });
```

It claims up to 500 jobs at a time, finishes them in several requests at once, and
does **not** bring the payload: the id has to be enough, or set `claimPayload: true`.

`flowManyBatchLimit` on the client is the most jobs in one request, 1,000 by default.
Change it only together with the server's setting `flow_max_batch_items`.

## One at a time, in order

Some work must be done strictly in order: the changes of one bank account. Put the
state into `fifo` mode, and give each account its own partition:

```ts run
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
await client.installPolicy("account-change", { states: { queued: { mode: "fifo" } } });

const changes = new QueueClient(client).queue("account-change");
await changes.enqueue("change-1", { partitionKey: "account-9", payload: "deposit 50" });
await changes.enqueue("change-2", { partitionKey: "account-9", payload: "withdraw 20" });

const worker = changes.worker({ partitionKey: "ANY", concurrency: 10 });
while ((await worker.runOnce(async (job) => { console.log(job.payload); })).claimed > 0);
await client.close();
```

It prints:

```text
deposit 50
withdraw 20
```

The next change of an account waits until the one before has left the state, retries
included. Different accounts do not wait for each other. `fifo` states need a
partition and cannot have priorities.

## Take some work first

A worker that has a model in memory should take the jobs for that model first:

```ts
const loaded = ["model:llama"];

const worker = queue.worker({
  partitionKey: "ANY",
  preferPartitions: () => loaded, // asked before every claim
  preferWindowMs: 60_000
});
```

- When the preferred partitions have nothing due, the worker takes the oldest job of
  the others.
- A higher priority still goes first.
- No job is passed over for one that became due `preferWindowMs` or more after it. 60
  seconds by default.
- You can name up to 16, and only partitions the worker claims from. An empty list
  prefers nothing. A claim that already waits at the server keeps its list.

When a fleet of workers should automatically split a shared list of partitions without a separate
coordinator (`ferricstore2 0.2.18` or newer), opt into `workerPool` instead of `preferPartitions`:

```ts
const worker = queue.worker({
  partitionKey: "ANY",
  workerPool: {
    pool: "model-pool",
    partitionKeys: ["model:llama", "model:mistral", "model:qwen"],
    ttlMs: 30_000
  }
});
```

`workerPool` is off by default. When enabled, each worker generates a unique pool member name
automatically if `workerPool.worker` is omitted, sends `FLOW.WORKER_HEARTBEAT` every third of
`ttlMs`, adopts the server's rendezvous-hashed partition assignment (respecting `settling`),
keeps claiming if a periodic heartbeat fails, and sends a best-effort `FLOW.WORKER_LEAVE` after
draining held jobs. You can also call `client.workerHeartbeat()`, `client.listWorkers()`, and
`client.workerLeave()` directly.

## A loop of your own

A worker is a convenience. When you need another order of things, claim and finish yourself:

```ts
const jobs = await client.claimJobs("email", { worker: "mailer-1", limit: 50, leaseMs: 60_000 });
const sent: ClaimedItem[] = [];
for (const job of jobs) {
  try {
    await sendEmail(job.id, String(job.payload));
    sent.push(job);
  } catch (error) {
    await client.retry(job.id, { ...job, error: String(error) });
  }
}
await client.completeJobs(sent);
```

- A claimed job brings its `leaseToken`, `fencingToken` and `partitionKey`. Pass them back
  unchanged with every call about it, as `{ ...job }` does. A `fencingToken` can be a `bigint`.
- Nobody renews the lease for you. Call `client.extendLease()` before it runs out.
- `claimJobs` gives the short form. `claimDue` can bring values and attributes along.
- `completeJobsAndClaimJobs()` finishes one batch and takes the next in one request.
- `claimJobs()`, `claimDue()`, and `completeJobsAndClaimJobs()` also accept `preferPartitions`,
  `preferStates` (`ferricstore2 0.2.18` or newer), and `preferWindowMs`; `reclaim()` does not
  accept `preferStates`.

## Stop a worker

Call `drain()` when your process is told to stop. See
[Production](production.md#stopping-without-losing-time). When a worker connects with a
self-renewable [temporary login](security.md), `run()` renews it automatically and drains cleanly
when its maximum lifetime is reached (notifying `onLoginExpiring` if set).

## Next

- [Retries and errors](retries.md)
- [Payloads and values](payloads.md)
- [Testing](testing.md)
