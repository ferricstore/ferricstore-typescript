# Quickstart

In five minutes: store a job, let a worker do it, and look at the result. The job
is on disk from the first moment, so it is still there after a crash.

## Install

```bash
npm install @ferricstore/ferricstore @ferricstore/ferricstore2
```

You need Node.js 22.22 or newer. The first package is this SDK. The second is a
small server that the SDK starts for you, so there is nothing else to install. It
runs on macOS and Linux; on Windows, [start a server](#use-a-server) instead.

## The first job

Save this as `mail.ts`:

```ts run
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.embedded({ dataDir: "./data", codec: new JsonCodec() });
const emails = new QueueClient(client).queue("email");

// One part of your program puts work in …
await emails.enqueue("welcome-42", { payload: { to: "ada@example.com", template: "welcome" } });

// … and another part does it.
await emails.worker({ worker: "mailer-1" }).runOnce(async (job) => {
  const { to, template } = job.payload as { to: string; template: string };
  console.log(`sending "${template}" to ${to}`);
  return { sent: true };
});

const email = await client.get("welcome-42", { payload: true });
console.log(email?.state, email?.result);

await client.close(); // stops the server too
```

Run it:

```bash
npx tsx mail.ts
```

It prints:

```text
sending "welcome" to ada@example.com
completed { sent: true }
```

What happened:

1. `embedded()` started a server with its data in `./data`.
2. `enqueue()` stored a job named `welcome-42`. When the call returned, it was on disk.
3. The worker claimed the job. For 30 seconds nobody else could take it.
4. Your function returned, and the job was finished with that value as its result.

Run the program again and it stops with a `FlowAlreadyExistsError`: there is a
`welcome-42` already. That is on purpose. An id made from the thing it is about
means that a request that arrives twice does not send two e-mails. Add
`idempotent: true` to accept the repeated call without an error.

## Keep the worker running

`runOnce()` takes what is due and returns. A real worker runs until it is told to
stop:

```ts run
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.embedded({ dataDir: "./data", codec: new JsonCodec() });
const worker = new QueueClient(client).queue("email").worker({
  concurrency: 20,  // twenty e-mails at the same time
  blockMs: 5_000    // when there is no work, let the server wait and answer at once when there is
});

process.once("SIGTERM", () => void worker.drain());

await worker.run(async (job) => {
  console.log("sending", job.id);
});
await client.close();
```

If your function throws, the job is tried again after a second, then after two,
then after four, and after that it is kept as `failed`. [Retries and
errors](retries.md) shows how to change that.

## Use a server

The embedded server belongs to one program. When several programs or machines
share the work, start a server and connect to it:

```bash
docker run -p 6388:6388 \
  -e FERRICSTORE_PROTECTED_MODE=false \
  -v ferricstore_data:/data \
  quay.io/ferricstore/ferricstore:0.12.19@sha256:91364b8a9f1e20fc530154068c9a0dedbf11b2d134b92692b258feeb784eff7d
```

`FERRICSTORE_PROTECTED_MODE=false` lets everybody in who can reach the port: use it
on your own machine only. Then change one line of the program:

```ts
const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
```

This server also has [key-value stores](key-value.md). [Connections](connections.md)
shows passwords, TLS, HTTP and clusters.

Without Docker, the small server from above can also run on its own. It has queues,
workflows and everything else about jobs, but no key-value stores:

```bash
VERSION=0.2.14 PLATFORM=darwin-arm64  # or darwin-x64, linux-x64, linux-arm64
curl -L https://github.com/ferricstore/ferricstore2/releases/download/v$VERSION/ferricstore2-v$VERSION-$PLATFORM.tar.gz | tar -xz
./ferricstore2-v$VERSION-$PLATFORM/ferricstore2 --data-dir ./flows
```

From ferricstore2 0.2.14 on, `npx @ferricstore/ferricstore2 --data-dir ./flows` does the same.

## CommonJS

The package works with `import` and with `require`:

```js
const { FerricStoreClient, JsonCodec } = require("@ferricstore/ferricstore");
```

## Next

- [Concepts](concepts.md) explains the few words that all guides use.
- [Queues](queues.md) and [Workflows](workflows.md) are the two ways to do work.
- [examples/](https://github.com/ferricstore/ferricstore-typescript/tree/main/examples) has whole programs.
