# Push subscriptions

A worker normally asks for work: "is there an e-mail to send?" With a push subscription the server sends
the work by itself, on an open connection, as soon as it is due. This is for programs that build
their own worker and need the shortest way from "due" to "started".

**Most programs do not need this.** A normal worker with `blockMs` also starts at once, because the
server holds its question until there is work. It renews leases, retries and drains for you. See
[Queues](queues.md#when-there-is-no-work).

```ts run
import { FerricStoreClient, NativeAdapter } from "@ferricstore/ferricstore";

const url = "ferric://127.0.0.1:6388";
const client = await FerricStoreClient.fromUrl(url);
const connection = await NativeAdapter.fromUrl(url);

const jobs = await connection.openFlowPushSubscription({
  claimCommand: [
    "FLOW.CLAIM_DUE", "email", "STATE", "queued", "WORKER", "mailer-1",
    "LEASE_MS", 30_000, "LIMIT", 10, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT"
  ],
  initialCredits: 10, // the server may send ten jobs …
  maxBatch: 10
});

await client.enqueueMany([{ id: "email-1" }, { id: "email-2" }], { type: "email" });

let sent = 0;
while (sent < 2) {
  const batch = await jobs.next(5_000) as [Buffer, Buffer, Buffer, number][] | undefined;
  if (!batch) break;
  for (const [id, partitionKey, leaseToken, fencingToken] of batch) {
    await client.complete(String(id), { partitionKey: String(partitionKey), leaseToken, fencingToken });
    sent += 1;
  }
  await jobs.grantCredits(batch.length); // … and as many again
}
console.log(`${sent} e-mails sent`);

await jobs.close();
await connection.close();
await client.close();
```

It prints:

```text
2 e-mails sent
```

## How it works

- **The claim command** says which Flows to send, for which worker and with which lease. It is the normal
  `FLOW.CLAIM_DUE` command, written out.
- **Credits** say how many jobs the server may send. It takes one off for each job and stops at zero, so
  you never get more than you can hold. Grant new ones when you have finished some.
- **Each job is claimed for you.** It is an array: id, partition, lease token, fencing token. You must complete, retry,
  fail or release it, and extend its lease if the work takes longer.
- **The payload does not come along.** Read it with `client.get(id, { partitionKey, payload: true })`.

Read with `next(timeoutMs)` as above, or with a loop that ends when the subscription does:

```ts
async function work(jobs: FlowPushSubscription): Promise<void> {
  for await (const batch of jobs) {
    console.log(`${batch.length} jobs came`);
    await jobs.grantCredits(batch.length);
  }
}
```

## Preferred partitions, states, and worker pools

On `ferricstore2 0.2.18` or newer, `openFlowPushSubscription()` accepts `preferPartitions`,
`preferStates`, `preferWindowMs`, and opt-in `workerPool`:

```ts
async function openWarmPush(connection: NativeAdapter): Promise<FlowPushSubscription> {
  const jobs = await connection.openFlowPushSubscription({
    claimCommand: [
      "FLOW.CLAIM_DUE", "film", "WORKER", "gpu-1", "LEASE_MS", 30_000,
      "LIMIT", 4, "PARTITION", "ANY", "RETURN", "JOBS_COMPACT_STATE"
    ],
    initialCredits: 4,
    maxBatch: 4,
    preferStates: ["encode"],
    workerPool: { pool: "gpu-pool", partitionKeys: ["tenant-a", "tenant-b"] }
  });
  await jobs.updatePreferences({ preferStates: ["publish"] });
  return jobs;
}
```

When preferences or worker-pool assignments change, the subscription opens the replacement push
subscription with `0` initial credits and directs all subsequent `grantCredits()` calls to it, while
keeping the previous subscription open until its remaining credits finish draining before
unsubscribing. Until the previous subscription's remaining credits are consumed, up to that many
Flows may still arrive under the old preference (preferences are advisory, and draining prevents
leaking leased Flows).

## When the connection breaks

A subscription belongs to one connection, and a `NativeAdapter` does not connect again by itself. The loop then
throws, and you open a new connection and a new subscription. Jobs that were sent and not finished are
given out again when their lease runs out.

`close()` ends the subscription. Jobs that have arrived stay yours until their lease ends: finish them or hand
them back with `client.releaseMany()`.

## Which servers have it?

```ts
const connection = await NativeAdapter.fromUrl("ferric://127.0.0.1:6388");
if (!connection.supportsFlowPushDelivery()) console.log("use a normal worker");
```

It needs a native connection; HTTP has no push. One connection can hold up to 64 subscriptions, with up to
10,000 jobs in a batch and 100,000 credits.

## Next

- [Connections](connections.md)
- [Security and temporary logins](security.md)
- [Queues](queues.md)
