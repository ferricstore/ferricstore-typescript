# Schedules

Use a schedule for work at set times: a backup every night, a report every Monday, new prices
every five minutes. The server makes a Flow at each time, and a normal worker does it. Compared
with a cron job on one machine, nothing depends on that machine, a failed run is tried
again, and the history shows every run.

```ts run
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });

const schedule = await client.scheduleCreate("nightly-backup", {
  cron: "0 2 * * *",           // at two o'clock …
  timezone: "Europe/Rome",     // … in Rome
  target: { type: "backup", payload: { kind: "full" } },
  overlapPolicy: "skip",
  overwrite: true
});
console.log(schedule.id, "is", schedule.state);

// Do not wait for the night: run it now, once.
await client.scheduleFire("nightly-backup");

await new QueueClient(client).queue("backup").worker().runOnce(async (job) => {
  console.log("backing up", job.payload);
});
await client.close();
```

It prints:

```text
nightly-backup is active
backing up { kind: 'full' }
```

## When?

Give one of these:

| Option | Fires |
| --- | --- |
| `cron: "0 9 * * MON-FRI"` | At times of the calendar: minute, hour, day of month, month, day of week |
| `everyMs: 300_000` | Again and again, with this time in between |
| `delayMs: 60_000` | Once, a minute from now |
| `atMs: 1_798_761_600_000` | Once, at this time |

Cron times are in UTC unless you set a `timezone`, which also follows summer time.
`startAtMs`, `endAtMs` and `maxFires` limit how long it goes on.

For one job at a later time you need no schedule: `queue.enqueue(id, { runAtMs })` does it.

## What?

`target` describes the Flow, with the server's field names:

```ts
await client.scheduleCreate("daily-report", {
  cron: "0 9 * * MON-FRI",
  target: {
    type: "report",             // the only required one
    state: "collect",           // "queued" by default
    id_prefix: "report",        // ids are report:<time>:<count>
    partition_key: "customer-42",
    payload: { kind: "daily" }
  }
});
```

A schedule that fires more than once needs a new id each time, so it refuses a fixed `id`: give an
`id_prefix`, or leave it out to use the schedule's own name.

The payload is stored as JSON and does not go through your codec. Give an object: workers with a
`JsonCodec` read it as usual. Payload and values together may have 8 KiB.

## When the last run is not done yet

`overlapPolicy` decides what happens when it is time again and the last Flow has not ended:

- `"allow"`, the default: make the next one all the same;
- `"skip"`: leave this time out;
- `"queue_after_previous"`: make it once the last one has ended;
- `"fail_schedule"`: stop the schedule, for a person to look at.

## When the server was down

A `cron` schedule goes on with its next time. An `everyMs` schedule makes one Flow for all the times it
has missed.

## Look after schedules

```ts
for (const schedule of await client.scheduleList({ state: "all" })) {
  const next = schedule.next_run_at_ms ? new Date(schedule.next_run_at_ms).toISOString() : "never";
  console.log(schedule.id, schedule.state, "next:", next, "made so far:", schedule.fire_count);
}

await client.schedulePause("daily-report");
await client.scheduleResume("daily-report");
await client.scheduleDelete("daily-report");
```

A schedule whose next time cannot be worked out stops: its `state` is `failed`, and
`last_planning_error` says why.

Create schedules when your program starts, with `overwrite: true`. Then the code is the one place where
they are defined. Without it, a second creation is refused with a `FlowAlreadyExistsError`.

## In tests

`scheduleFire(id)` makes the Flow now. `scheduleFireDue()` fires everything that is due, without waiting for the
server's next look. Leave out `fireAtMs`: current servers refuse it in the form this SDK sends.

## Next

- [Queues](queues.md): the worker that does the scheduled work.
- [Retries](retries.md): what happens when a run fails.
