# Troubleshooting

Look for what you see. The first question is nearly always the same: what does the server
know about this Flow? Ask it:

```ts run
import { FerricStoreClient, JsonCodec } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
await client.create("order-7", { type: "order", state: "charge", runAtMs: Date.now() + 60_000 });

const flow = await client.get("order-7");
if (flow == null) {
  console.log("no such Flow in this partition");
} else {
  console.log(flow.type, flow.state, flow.partitionKey?.startsWith("__flow_auto__") ? "no partition" : flow.partitionKey);
  const { next_run_at_ms: due } = flow.raw as { next_run_at_ms: number };
  console.log("may be claimed:", due <= Date.now());
}
for (const [, event] of await client.history("order-7") as [Buffer, Record<string, unknown>][]) {
  console.log(String(event.event));
}
await client.close();
```

It prints:

```text
order charge no partition
may be claimed: false
created
```

## No jobs are claimed

The worker runs and finds nothing, although there is work. Compare the Flow with what the
worker asks for:

| Check | |
| --- | --- |
| The type | `queue("email")` does not get Flows of the type `emails` |
| The partition | A worker without `partitionKey` gets only Flows without one. For Flows with a partition give the worker the same key, or `partitionKey: "ANY"` for all |
| The state | A workflow's worker claims only the states that have a function: [the checker](check.md) finds those that have none. A queue's worker claims `queued`, or what its option `state` says |
| The time | A Flow with a `runAtMs` in the future waits, and so does one that will be tried again |
| Somebody has it | The state is `running`: another worker holds it until its lease runs out |
| The order | In a `fifo` state only the first Flow of a partition can be claimed. A Flow that waits for its next try holds up those behind it |
| The priority | A worker with a `priority` gets only Flows with this one |
| Preferred partitions | "server does not support PREFER_PARTITIONS": the option needs ferricstore2 0.2.12 |

## A job was done twice

That can happen, by design: a worker did the work and died before it could say so, or its
lease ran out. Look at the history: two events `claimed` with different workers.

- Give other systems a key that is the same each time: see [Doing things
  once](production.md#doing-things-once).
- Does your function keep the processor busy for a long time? Then the lease cannot be
  renewed. Take a longer `leaseMs`, or move the work to a worker thread.

## StaleLeaseError

Another worker has the Flow, or somebody moved or cancelled it. Your result did not count.

- Now and then: nothing to do. The other worker finishes the job. A worker tells it as a warning and
  goes on.
- After a step: use the lease that the step gave you, `step.job`, and not the old one.

## FlowNotFoundError, or `get()` gives `undefined`

- Was the Flow made with a `partitionKey`? Then every later call needs the same one.
- Has it ended more than 7 days ago? Then it was removed. `retentionTtlMs` keeps it longer.

## FlowAlreadyExistsError

The id is taken. When the same request came twice, that is right: add `idempotent: true`. When
the content is different, it is other work and needs another id.

With named values the same error also means that a value of this name is there: use
`overrideValues`.

## FlowWrongStateError, or "flow state mismatch"

The Flow is not in the state you named: somebody moved it first. Read it and decide anew.

## The worker stopped

`run()` goes on when the server is away for a while or a job was lost. It ends with an error for a
wrong password, a missing right, or a server that was never there: see
[Errors of the worker itself](retries.md#errors-of-the-worker-itself).

An error in your own function does not stop it. The job is tried again, and the error is kept
with the Flow: `client.get(id, { payload: true })` shows it as `error`.

## GovernanceError

The server said no: a budget is used up, a limit is full, an approval is missing. `error.reason` says
which, and `error.retryAfterMs` when to try again, if it is known. See [When a call is
refused](governance.md#when-a-call-is-refused).

## CROSSSLOT

"Flow shared value refs must hash to the Flow shard": a Flow points at a shared value that was stored in another
partition. Give the same `partitionKey` to `valuePut` and to the Flows: see [One value for many
Flows](payloads.md#one-value-for-many-flows).

An `independent` batch does not throw this. It answers `["error", message]` for each Flow, so look at the answer.

## The payload is missing

- `payloadOmitted: true`: it is larger than 64 KiB. Fetch it: see [Large
  payloads](payloads.md#large-payloads).
- A worker with `profile: "throughput"` does not bring the payload: set `claimPayload: true`.
- `client.get(id)` brings it only with `{ payload: true }`.

## The payload looks wrong

- You get a `Buffer`: the client has no codec. Pass `codec: new JsonCodec()`.
- "Unexpected token": the value was written with another codec, or by a program in another
  language that did not write JSON. All programs that share a type need the same format.
- Attributes and state facts are bytes: use `String(value)`.

## The program cannot connect

| Message | Reason |
| --- | --- |
| `ECONNREFUSED` | No server at this address, or the wrong port: 6388 is native, 6389 is native with TLS |
| `ENOTFOUND` | The host name is wrong |
| "wrong version number" | `ferrics://` to a port without TLS |
| "requires authentication but no password was provided" | Pass `username` and `password` in `nativeOptions` or `httpOptions` |
| "WRONGPASS" | The name or the password is wrong, or the user is switched off |
| "NOPERM" | The user may not use this command or this key: see `client.aclSetUser()` |
| "HTTP command request failed" | `http://` to a port that is not HTTP, or the server is down. `error.cause` says more |
| "no FerricStore topology endpoint reachable" | None of the addresses answers. With a password see [A cluster](connections.md#a-cluster) |

## The embedded node does not start

| Message | Reason |
| --- | --- |
| "no ferricstore2 binary for …" | Install `@ferricstore/ferricstore2`. On Windows and on a Linux without glibc 2.35, start a [server](quickstart.md#use-a-server) |
| "another node may hold its data directory" | Another program, or an earlier run that still lives, uses the same `dataDir` |
| "could not start …" | `binaryPath` or `FERRICSTORE_BINARY` points to the wrong place |

## "is not supported by this server"

- With `client.kv`, `client.hash` and the other legacy key-value stores: `ferricstore2` is
  a workflow-only server and does not implement key-value, stream, pub/sub, or legacy admin
  commands.
- With `client.release()`, `drain()`, `preferPartitions`, or temporary logins: make sure your
  `ferricstore2` node is `v0.2.17` or newer ([Versions](production.md#versions)).
- With `preferStates`, `workerPool`, `workerHeartbeat()`, `workerLeave()`, `listWorkers()`, or S3
  archive commands (`archiveStatus()`, `archiveGet()`, `archiveList()`, `iterateArchiveList()`,
  `archiveRestore()`, `archiveErase()`): make sure your `ferricstore2` node is `v0.2.18` or newer
  ([Versions](production.md#versions)).

## Calls time out

- One call is slow: large answers and many Flows in one request take their time. Ask for less,
  or raise `timeoutMs`.
- All calls are slow: do you wait for each call before the next? Send them together with
  `Promise.all`, or use `enqueueMany`.
- `OverloadedError`: the server has no room. Wait `retryAfterMs`, and look whether there are
  enough workers. On an embedded node it can also mean that the disk is nearly full.
- Something blocks your program: a function that keeps the processor busy for seconds also holds
  up all answers.

## A query is refused

`FlowQueryError` says what is wrong and, in `hint`, what to write instead. The most common reason
is a page or a count without `partition_key = …`: it needs exactly one. The table in
[Queries](queries.md#when-a-query-is-refused) has the others, and the two mistakes that give an
empty answer without an error.

## Next

- [Retries and errors](retries.md)
- [Production](production.md)
