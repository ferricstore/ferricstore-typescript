# Production

What to decide before real work depends on it: how a worker stops, what happens when an
answer is lost, what to watch, and how large things may be.

```ts run
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl(process.env.FERRICSTORE_URL ?? "ferric://127.0.0.1:6388", {
  codec: new JsonCodec(),
  nativeOptions: { clientName: "mail-worker", timeoutMs: 10_000 },
  reconnect: { maxRetries: 10, maxDelayMs: 2_000 } // lives through a restart of the server
});
const worker = new QueueClient(client).queue("email").worker({ concurrency: 20, blockMs: 5_000 });

process.once("SIGTERM", async () => {
  const { released, timedOut } = await worker.drain({ reason: "deploy" });
  console.log(`handed back: ${released}, cut short: ${timedOut}`);
  await client.close();
});

await worker.run(async (job) => {
  console.log("sending", job.id);
});
```

When it is stopped while there is nothing to do, it prints:

```text
handed back: 0, cut short: false
```

## The shape of it

- **Web servers put work in, worker processes take it out.** Do not run a worker inside a
  request: it would live as long as the request. Both sides agree on the type, the states
  and the codec.
- **One client for a process.** It carries many calls at the same time. Make it at the
  start and close it at the end.
- **More workers** need no setup: start another process. How many jobs one process does at
  the same time is its `concurrency`.
- **Policies** are sent when a program starts, by `installPolicy()`, so that they are
  released together with the code.

## Stopping without losing time

A worker that is killed loses no work, but its jobs wait until their leases run out. `drain()`
hands them back, so that another worker takes them at once:

1. It claims nothing new.
2. Claimed jobs that have not started go back at once.
3. Running functions may finish, for up to `timeoutMs`: 25 seconds by default, under the 30
   that Kubernetes gives.
4. What is finished then is stored, and the rest goes back. JavaScript cannot stop a function,
   so it runs on, but the server takes nothing more from it for its Flow.

Handing back counts as no failed attempt. A drained worker can run again. Do not await
`drain()` inside a worker's function: it waits for that function.

One function can hand its own job back too, when the reason is the machine and not the job:

```ts
await queue.worker().runOnce(async (job) => {
  if (!process.env.GPU) return release({ reason: "no gpu here", runAtMs: Date.now() + 5_000 });
  return { encoded: job.id };
});
```

`reason` has 1 to 64 bytes and is kept in the history. When a job was handed back 100 times
without moving on, the next time counts as a failed attempt, so that a job that stops every
worker comes to an end. `client.installPolicy(type, { maxReleases })` sets another number, and
`record.releases` tells how many there were.

**This needs `ferricstore2` 0.2.11 or newer.** In a group of nodes, run `CLUSTER.UPGRADE
FINALIZE` when every node has that version.

## Doing things once

A stored outcome counts once: two workers cannot both finish the same job. The work itself
can run twice, when a worker dies after the e-mail was sent and before the server heard
of it. So make the work repeatable:

- Give other systems a key that is the same each time, such as the Flow's id. Payment and
  mail services accept one as "idempotency key".
- Use [`step()`](workflows.md#do-a-thing-once) to store what a piece of work returned.
- Where the other system has no such key, use an [effect](governance.md#effects).

[`ferricstore-check`](check.md) points at calls and SQL in your workflows that are not safe to
repeat. Let your CI run it.

## When an answer is lost

After a timeout you do not know whether the server did it. Send the same call again. This
is what happens when the first one had arrived:

| Call | The second one |
| --- | --- |
| `create`, `enqueue`, `start` | `FlowAlreadyExistsError`; accepted with `idempotent: true` |
| `complete`, `retry`, `fail`, `release`, `transition` | Accepted, and changes nothing |
| `cancel` | Refused: "flow is terminal" |
| `signal` | Counts twice, unless it has an `idempotencyKey` |
| `claimJobs`, `claimDue` | Gives other jobs. The lost ones come back when their leases run out |
| `step`, `advance`, `startAndClaim` | Refused. Let the lease run out: a worker goes on from what is stored |
| `spawnChildren` | Accepted, with the same group and children. No more children are made |
| `rewind` | Goes back once more, if no worker took the Flow since. With `expectState` it is refused |
| `scheduleCreate` | Refused: it is there. `overwrite: true` replaces it |
| `scheduleFire` | Makes another Flow. Look with `scheduleGet` first |
| `effectReserve`, `budgetReserve` | Accepted, with the same key or `reservationId`. For an effect, `status` says how far the first one came |
| `approvalRequest`, `approvalApprove`, `approvalReject` | Refused. Look with `approvalGet` |
| `limitLease`, `limitSpend` | Takes credits again. The lost ones come back after `ttlMs` |
| `workerHeartbeat`, `workerLeave` | Idempotent; safe to repeat |
| `archiveRestore` | `FlowAlreadyExistsError` once restored |
| `archiveErase` | Safe to repeat until `{ flows: 0, packs: 0 }`; **never** treat a timeout or error as completed |

## Leases

A lease must be longer than the longest time your program can be silent. Workers renew it each
third of its length while your function runs, so 30 seconds are enough for most work of any
length. Give more time when your function keeps the processor busy for many seconds, because
then the renewal cannot run either: `leaseMs: 120_000`, or move the work to a worker thread.

A renewal that fails, because a node restarts for example, is repeated. When another worker has the
Flow, your function goes on, but its result does not count: the worker tells it as a warning.

## What to watch

```ts
const { queued, running, failed } = await client.info("email"); // Flows without a partition
console.log({ queued, running, failed });

const { count } = await client.stats("order", { state: "failed", partitionKey: "customer-42" });
const abandoned = await client.stuck("order", { partitionKey: "customer-42", olderThanMs: 10 * 60_000 });
console.log(count, abandoned.length);
```

| Watch | Because |
| --- | --- |
| `queued`, over time | It grows when there are too few workers |
| `failed` | Work that needs a person. [Look at failures](retries.md#look-at-failures) |
| Errors that end `run()` | The worker has stopped: [see why](retries.md#errors-of-the-worker-itself) |
| Warnings of a worker (`onWarning`), `lost` in the result of `runOnce()` | Now and then is normal. Often: longer leases |
| `released` and `timedOut` after a drain | `timedOut` often: give more time, or cut the work into smaller steps |
| `StaleLeaseError` in your logs | Now and then is normal. Often: longer leases |

`queued` counts Flows that wait for a later time as well. `info` does not count Flows in states of your own,
such as `charge`: ask `stats` for each of them.

The servers have pages for Prometheus and health checks of their own: see the server's
documentation.

## Sizes and limits

| | Limit |
| --- | --- |
| Id, partition key, worker name, correlation id | 256 bytes |
| Type | 128 bytes |
| State | 64 bytes |
| Payload that comes with a claim | 64 KiB; [larger ones](payloads.md#large-payloads) are fetched separately |
| One request | 16 MiB native, 1 MiB over HTTP (`maxRequestBytes`) |
| Attributes | 16 for a Flow; name 64, value 256 bytes; 2 KiB together |
| State facts | 16 for a state |
| Priority | 0, 1 or 2 |
| Flows in one request | 1,000 (`flowManyBatchLimit`); the SDK divides larger independent batches |
| Children of a Flow | 100,000 |
| History of a Flow | 100,000 events |
| Finished Flows | Kept for 7 days (`retentionTtlMs`) |

An administrator can change some of them in the server.

Put large files into a file store and their address into the payload. Values over 64 KiB are
kept on the server's disk and not in its memory, so waiting Flows with large payloads cost
disk space only.

If a handler returns a result or outcome that cannot be encoded by the codec or exceeds the
request size limit, the worker marks only that job or Flow as `failed` and keeps running.

## Security

- `ferrics://` or `https://` wherever others can reach the network.
- A user of its own for each program, with the commands and key names it needs. Keep the
  password in a secret store, not in the URL. For ephemeral or scaled-out workers, issue short-lived
  [temporary logins](security.md): workers automatically renew them up to their hard lifetime cap
  and drain gracefully before expiry.
- Error texts of your functions are stored with the Flow. Do not put secrets into them.
- For payloads that the server must not read, write an [encrypting codec](payloads.md).

## Versions

This version of the SDK, 0.27.0, supports Rust `ferricstore2` `0.2.17` or newer (native protocol
v1). Preferred states, worker heartbeat pools, and the [S3 Flow archive](archive.md) require
`ferricstore2` `0.2.18` or newer and fail fast locally on older servers.

The SDK negotiates capabilities with the server at the start of each connection. Update the
servers first, then the programs.

## Next

- [Troubleshooting](troubleshooting.md)
- [Connections](connections.md)
