# Embedded node

A server inside your program: the SDK starts it, and it stops with your program. Use it
for tools and desktop programs, for a service on one machine, and for tests. There is
nothing to install or to look after, and the work is on disk all the same.

```bash
npm install @ferricstore/ferricstore @ferricstore/ferricstore2
```

```ts run
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const options = { dataDir: "./photo-data", codec: new JsonCodec() };

let client = await FerricStoreClient.embedded(options);
await new QueueClient(client).queue("thumbnail").enqueue("photo-7", { payload: { file: "beach.jpg" } });
await client.close(); // the user closes the program before the work is done

client = await FerricStoreClient.embedded(options); // the next day
await new QueueClient(client).queue("thumbnail").worker().runOnce(async (job) => {
  console.log("making a thumbnail of", job.payload);
});
await client.close();
```

It prints:

```text
making a thumbnail of { file: 'beach.jpg' }
```

## What it is

The node is a program of its own, `ferricstore2`, that runs next to yours on the same
machine. Only this machine can reach it, on a free port, so two programs do not get in
each other's way. When you need several machines later, start a server and use
`fromUrl()` in place of `embedded()`: nothing else changes.

`ferricstore2` has not reached version 1.0 yet.

## What it has

Queues, workflows, retries, children, signals, schedules, queries, history, rewind,
forks, named values, push delivery, limits, budgets, circuits, approvals and effects,
with payloads of any size.

`ferricstore2` is a workflow-only server: it does not implement legacy key-value stores,
streams, pub/sub or transactions. `client.flowQuery()` and `client.flowHistory()` are
deprecated commands that it does not implement either: use `client.query()` and
`client.history()`.

## Where it runs

The package `@ferricstore/ferricstore2` brings the program for macOS (arm64, x64) and
Linux (x64, arm64; glibc 2.35 or newer). If you have the program from elsewhere, say
where it is, with the option `binaryPath` or the variable `FERRICSTORE_BINARY`.

To run a node on its own, for `curl` or for programs in other languages, see
[Quickstart](quickstart.md#use-a-server).

## The data directory

- Everything the client confirmed is on disk in `dataDir` and there again at the next start.
- One node at a time uses a directory. A second start waits for the first node to end
  and gives up after `startTimeoutMs`, 30 seconds by default.
- To start afresh, stop the program and delete the directory.

## When it stops

With `client.close()`, and when your program ends, whatever the reason: a crash and
`kill -9` too. (With a `ferricstore2` older than 0.1.1 only after a normal end.) Work
that was claimed at that moment is given out again when its lease has run out.

## Several clients

`embedded()` makes a node and one client. When you need more clients, or another program
should use the same node, start the node yourself:

```ts
const node = await EmbeddedNode.start({ dataDir: "./data" });
const producer = await FerricStoreClient.fromUrl(node.url, { codec: new JsonCodec() });
const consumer = await FerricStoreClient.fromUrl(node.url, { codec: new JsonCodec() });

await Promise.all([producer.close(), consumer.close()]);
await node.stop();
```

`node.exited` tells you when the node ends by itself.

## Settings

| Option | Default | |
| --- | --- | --- |
| `maxInFlightBytes` | 64 MiB | How many bytes of requests the node holds at once. Further requests wait in your program. A single larger one goes alone |
| `startTimeoutMs` | 30 s | How long to wait for the node to start |
| `stopTimeoutMs` | 10 s | How long to wait for it to stop before it is killed |
| `clientClock` | `false` | `true` lets your program set the time, [for tests](testing.md#skip-the-waiting) |
| `nodeArgs` | none | Further settings of the node, such as `["--shards", "4"]` |

The node takes as much memory as it finds. On a machine that it shares with other
programs, give it a limit in bytes: `nodeArgs: ["--max-memory", "1073741824"]`. It
refuses new Flows as `busy` when it comes near the limit (on Linux), or when the disk is
nearly full.

## Next

- [Testing](testing.md)
- [Production](production.md)
