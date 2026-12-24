# History, rewind and forks

The server writes down everything that happens to a Flow: every claim, step, retry and signal, with the time and
the worker. Use it to find out why something took long or failed, to go back and do it again, and to try
another way on a copy.

```ts run
import { FerricStoreClient, JsonCodec } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });

await client.create("order-7", { type: "order", state: "charge" });
const [job] = await client.claimJobs("order", { worker: "payments-1", limit: 1 });
if (job) await client.fail(job.id, { ...job, error: "card expired" });

for (const [, fields] of await client.history("order-7") as [Buffer, Record<string, unknown>][]) {
  console.log(String(fields.event));
}
await client.close();
```

It prints:

```text
created
claimed
failed
```

## Read it

`client.history(id, options)` gives one `[event id, fields]` pair for each event, the oldest first. An event id is a time and
a version, such as `1770000000000-3`. Useful options:

```ts
await client.history("order-7", { event: "retry", count: 5, values: true }); // the last five failures, with their errors
await client.history("order-7", { worker: "payments-1" });                   // what one worker did
await client.history("order-7", { rev: true, count: 10 });                   // the newest ten, the newest first
await client.history("order-7", { fromMs: Date.now() - 3_600_000 });         // the last hour
```

- Texts are bytes: use `String(fields.event)`.
- Over HTTP the fields come as a `Map` with bytes as keys, and over a native connection as a plain object.
- Payloads, results and errors come only with `values: true`, up to 64 KiB each.
- The server keeps the last 100,000 events of a Flow, and the whole history as long as the Flow.

The history is a record. Nothing is replayed from it, so a long one does not make a Flow slower.

To read chosen fields page by page, use a [query](queries.md) with `FROM events`.

## Go back and do it again

An order failed because of a wrong address. You have corrected it, and now the order should go on from the step before the failure:

```ts
const events = await client.history("order-1001") as [Buffer, { event: Buffer }][];
const before = events.findLast(([, fields]) => String(fields.event) === "created");
if (before) {
  await client.rewind("order-1001", {
    toEvent: String(before[0]),
    expectState: "failed",
    reason: "address corrected"
  });
}
```

The Flow gets the state and the values it had at that event, and is due again. The history keeps everything, and
adds the rewind with its reason (FerricStore 0.11.19 or newer keeps the reason).

- Give the event to go back to: the server requires `toEvent`.
- A Flow that a worker holds cannot be rewound, and neither can parents and children.
- What your code did outside is not undone. A step that charged a card charges it again, unless its
  [stored result](workflows.md#do-a-thing-once) or an [idempotency key](workflows.md#do-a-thing-once) prevents it.

## Try another way on a copy

A fork copies a Flow as it stood at some event. The original does not change, and normal workers never see the copies. Use it to
test a new version of a step on real input (server 0.12.25 or newer):

```ts
const [created] = await client.history("summary-7") as [Buffer, unknown][];

// Five copies that try the new prompt.
const copies = await client.fork("summary-7", {
  toEvent: String(created?.[0]),
  group: "shorter-prompt",
  arm: "prompt-b",
  count: 5
});

// A worker for the experiment names the group and the arm.
const runs = await client.claimDue("summary", {
  worker: "experiment-1",
  forkGroup: copies.group,
  forkArm: copies.arm,
  limit: 5
});
for (const run of runs) {
  await client.complete(run.id, {
    leaseToken: run.leaseToken,
    fencingToken: run.fencingToken,
    partitionKey: run.partitionKey,
    result: "a short summary"
  });
}

// Compare the arms.
const { arms } = await client.forkGet("shorter-prompt");
for (const [arm, { counts }] of Object.entries(arms)) console.log(arm, counts);
```

- `group` is the experiment, and `arm` is one of the ways you compare.
- Copies live in a partition of their own, `__flow_fork__:<group>`, and are kept for 7 days.
- `forkCancel(group)` stops the copies that have not ended.
- Effects of the copied step are real. Point experiments at test accounts.

## Next

- [Queries](queries.md)
- [Troubleshooting](troubleshooting.md)
