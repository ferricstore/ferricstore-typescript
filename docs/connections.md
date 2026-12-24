# Connections

One client serves a whole program: make it at the start, use it from everywhere at the same time, and close it at the end.

```ts run
import { FerricStoreClient, JsonCodec } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
  codec: new JsonCodec(),
  nativeOptions: { clientName: "billing-api", timeoutMs: 5_000 }
});

console.log(String(await client.ping()));
await client.close();
```

It prints:

```text
PONG
```

`fromUrl` returns when the connection stands and the sign-in has worked, so a wrong password shows at the start of your program.

## Which URL?

| URL | |
| --- | --- |
| `ferric://host:6388` | The native protocol. The fastest, and it can do everything |
| `ferrics://host:6389` | The same with TLS |
| `http://host:8080`, `https://host` | Through web proxies and load balancers, or from functions that live for one request |

There is also a server inside your program: see [Embedded node](embedded.md).

## Sign in, with TLS

```ts
const client = await FerricStoreClient.fromUrl("ferrics://db.example.com:6389", {
  codec: new JsonCodec(),
  nativeOptions: {
    username: "orders-service",
    password: process.env.FERRICSTORE_PASSWORD
  }
});
```

Prefer the options to a password in the URL, because URLs end up in logs. When your certificates come from an authority of your own, or the server
asks for one of yours, add `tlsOptions`:

```ts
import { readFile } from "node:fs/promises";

const client = await FerricStoreClient.fromUrl("ferrics://db.example.com:6389", {
  nativeOptions: {
    tlsOptions: {
      ca: await readFile("ca.pem"),
      cert: await readFile("client.pem"),
      key: await readFile("client.key")
    }
  }
});
```

Give each service its own user with only the rights it needs: see `client.aclSetUser()`.

## HTTP

```ts
const client = await FerricStoreClient.fromUrl("https://store.example.com", {
  codec: new JsonCodec(),
  httpOptions: {
    username: "orders-service",
    password: process.env.FERRICSTORE_PASSWORD, // or bearerToken
    http2: true
  }
});
```

The methods are the same. Each call is a request of its own, so what belongs to a lasting connection is not there: transactions, subscriptions, push,
`CLIENT …`, `AUTH` and `fetchOrCompute`. Such calls fail before anything is sent. `httpCommandDisposition(name)` tells you which ones.

- A password needs `https://`.
- `http2: true` sends all requests over one connection. Without it there is a pool of up to 100.
- A request may have 1 MiB and 1,000 commands, an answer 16 MiB. Change it with `maxRequestBytes`, `maxBatchItems` and `maxResponseBytes`; the server has
  limits of its own.
- Redirects are followed, and they take your password and headers along. Use only addresses you trust, or set `maxRedirects: 0`.

## A cluster

Give several addresses. One that answers is enough: the client learns the others and sends each command to the server that owns its data.

```ts
const client = await FerricStoreClient.fromUrls(
  ["ferric://fs0.example.com:6388", "ferric://fs1.example.com:6388", "ferric://fs2.example.com:6388"],
  { codec: new JsonCodec(), nativeOptions: { warmConnections: true } }
);
console.log((await client.route("cart:user-42")).endpoint.host);
```

- **Which servers are trusted?** The client sends its password to the servers it learns about, so by default it connects only to the hosts you named. Add
  others with `trustedHosts`. `endpointPolicy: "any"` trusts all, for a private network.
- `warmConnections: true` connects to all of them at the start.
- `topologyConcurrency` is how many servers one call may talk to at once, 16 by default.
- All addresses must use the same scheme.

**With a password, this does not work yet**: FerricStore 0.12.26 refuses a cluster client that
signs in, and `fromUrls` fails with "no FerricStore topology endpoint reachable". Until that is
fixed, connect such a program to one address with `fromUrl`, or put the servers behind a private
network without passwords.

## When the connection is lost

The client connects again by itself when the next call comes.

- A call that was certainly not sent is repeated on the new connection.
- A call that may have reached the server is **not** repeated: you get a `ConnectionClosedError`, and `requestDisposition` says `"possibly_sent"`. You decide.
  [Retries and errors](retries.md#when-there-is-no-answer) shows how to make calls safe to repeat.

To live through a restart of the server, allow more attempts:

```ts
const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
  reconnect: { maxRetries: 10, baseDelayMs: 100, maxDelayMs: 2_000 }
});
```

## Time limits

| Option | Default | |
| --- | --- | --- |
| `nativeOptions.timeoutMs`, `httpOptions.timeoutMs` | 30 s | How long to wait for an answer |
| `nativeOptions.connectTimeoutMs` | as `timeoutMs` | How long connecting may take |
| `nativeOptions.heartbeatIntervalMs` | 60 s | How often a quiet connection is checked |

The time that a waiting call may wait, such as a claim with `blockMs`, is added.

## Many calls at once

One connection carries many calls at the same time. When a program makes many small calls in the same moment, let the client put them together:

```ts
const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { autoBatch: true });
await Promise.all(orders.map((order) => client.create(order.id, { type: "order" })));
```

Every call still gets its own answer or its own error. `maxDelayMs: 2` waits two milliseconds for others to join. By default only calls that cannot
affect each other go together.

## When the server is busy

The server tells the client how much it can take. Calls beyond that wait in your program, up to 65,536 calls (`maxQueuedRequests`) and 64 MiB of data
(`maxQueuedWriteBytes`). Waiting counts towards the time limit. When even that is full, calls fail with an `OverloadedError`.

`create`, `createMany`, `enqueue` and `enqueueMany` wait and try again when the server says it is overloaded: 8 times, with pauses from 25 ms to a second. Change it with
`backpressure`:

```ts
const nightJob = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
  backpressure: { maxRetries: 20, maxDelayMs: 10_000 }
});
```

## One fixed connection

The client may open a new connection at any time, so it refuses commands that a connection has to remember: `AUTH`, `MULTI`, `SUBSCRIBE`. Use a
`NativeAdapter` for those:

```ts
const connection = await NativeAdapter.fromUrl("ferric://127.0.0.1:6388");
try {
  await connection.executeCommand("MULTI");
  await connection.executeCommand("DECR", "stock:book-7");
  await connection.executeCommand("INCR", "sold:book-7");
  await connection.executeCommand("EXEC");
} finally {
  await connection.close();
}
```

## Commands without a method

```ts
const role = await client.command("CLUSTER.ROLE");
console.log(String(role));
```

Answers come as the server gave them, texts as bytes.

## Next

- [Production](production.md)
- [Troubleshooting](troubleshooting.md#the-program-cannot-connect)
