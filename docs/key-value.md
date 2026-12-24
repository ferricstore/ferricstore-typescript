# Key-value stores

A FerricStore server is also a store for the small, fast data around your work: caches, sessions, counters, locks, rate limits.
Commands and data types are those that Redis users know.

**This needs the FerricStore (Elixir) server; ferricstore2 has only Flows.** An embedded node cannot run these examples.

```ts run
import { FerricStoreClient, JsonCodec } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });

// A session that ends after an hour.
await client.kv.set("session:9f2c", { userId: "user-42" }, { ex: 3_600 });
console.log(await client.kv.get("session:9f2c"));
console.log(await client.kv.get("session:none"));

// A counter that many programs can raise at once.
await client.kv.del("views:book-7");
await client.kv.incr("views:book-7");
console.log(await client.kv.incr("views:book-7"));

await client.close();
```

It prints:

```text
{ userId: 'user-42' }
null
2
```

Each write is on disk when the call returns, and each command is one step: nobody sees half of it.

## Which store?

| Store | For | Example |
| --- | --- | --- |
| `client.kv` | One value under a key, with an expiry; counters | sessions, cached pages, flags |
| `client.hash` | A record whose fields change one by one | a shopping cart |
| `client.lists` | A line you push to and pop from | the last ten things a user looked at |
| `client.sets` | A group without doubles | who is online |
| `client.zset` | Members in the order of a score | a leaderboard |
| `client.stream` | A log of events, with groups of readers | clicks to analyse |
| `client.geo` | Places and distances | shops within 5 km |
| `client.bitmap` | One bit for each number | who was here today |
| `client.hyperloglog` | About how many different ones | visitors per day |
| `client.bloom`, `client.cuckoo` | "Have I probably seen this?" in little memory | known web addresses |
| `client.cms`, `client.topk` | About how often; the most frequent ones | popular searches |
| `client.tdigest` | Percentiles | the slowest 1 % of requests |

```ts
await client.hash.hset("cart:user-42", { "book-7": 2, "pen-1": 5 });
await client.sets.sadd("online", "user-42");
await client.zset.zadd("leaderboard", [{ score: 1_250, member: "user-42" }]);
await client.stream.xadd("clicks", "*", { page: "/books/7", user: "user-42" });
```

For work that must be done, use a [queue](queues.md) and not a list: a job popped from a list is lost when the worker dies.

## Expiry

```ts
await client.kv.set("page:front", "<html>…</html>", { ex: 60 });  // seconds
await client.kv.set("code:user-42", "493027", { px: 90_000 });    // milliseconds
await client.kv.expire("cart:user-42", 7 * 86_400);               // for a key of any type
console.log(await client.kv.ttl("cart:user-42"));                 // seconds left
```

A plain `set` takes an expiry away. Give `keepTtl: true` to keep it.

## Change safely

- **Only the first one wins**: `set(key, value, { nx: true })` writes only when the key is missing, and tells you whether it did.
- **Compare and set**: `client.cas(key, expected, value)` writes only if nobody has changed the key since you read it.
- **Several keys at once**: `client.kv.mset({ "{user:42}:email": …, "{user:42}:verified": … })` is one step. The keys must live on one
  shard; the same text in braces takes care of that.

## Locks

A lock lets one of several programs do something:

```ts
try {
  await client.lock("lock:nightly-report", "server-3", 60_000);
  try {
    console.log("making the report");
  } finally {
    await client.unlock("lock:nightly-report", "server-3");
  }
} catch (error) {
  if (!(error instanceof LockHeldError)) throw error;
  console.log("another server is at it");
}
```

A lock ends by itself after its time, so that a crash blocks nobody. That also means a slow program can lose it: call `extendLock` during
long work, and stop when it throws a `LockNotOwnedError`. For a job that must happen once and be tried again when it fails, a
[schedule](schedules.md) or a [queue](queues.md) is safer.

## Rate limits

```ts
const limit = await client.rateLimitAdd("api:customer-42", { windowMs: 60_000, max: 100 });
if (!limit.allowed) console.log(`try again in ${Math.ceil(limit.resetMs / 1_000)} s`);
```

The window slides: the limit holds for any 60 seconds, not for each minute of the clock.

## A cache that computes once

When a popular page runs out of the cache, a hundred requests would compute it at the same moment. With `fetchOrCompute` one of them gets the job,
and the others wait for its result:

```ts
const cached = await client.fetchOrCompute<string>("page:front", { ttlMs: 60_000 });
if (cached.shouldCompute && cached.computeToken != null) {
  const html = await renderProductPage("front");
  await client.fetchOrComputeResult("page:front", html, { ttlMs: 60_000, computeToken: cached.computeToken });
}
```

It needs a native connection.

## Messages

`client.publish(channel, message)` reaches everybody who listens at this moment, and nobody else. Listening needs a connection of its own: a
`NativeAdapter` with `onEvent`. For messages that must arrive, use a [queue](queues.md) or `client.stream`.

## Many at once

```ts
const products = await client.kv.mget<{ price: number }>(["product:17", "product:23"]);

const [orders, refunds] = await client.pipeline([["GET", "count:orders"], ["GET", "count:refunds"]]);
```

A pipeline sends many commands together. It is not a transaction: others can come in between, and its answers are not decoded.

Lists of many thousand items are passed as an array, not as single arguments: `client.kv.del(keys)`, `client.tdigest.add(key, values)`. Where an
array could also be one stored value, there is a method of its own: `lpushMany`, `saddMany`, `zremMany`, `maddMany`, `queryMany`.

Transactions with `MULTI` and `EXEC` need one fixed connection: use a `NativeAdapter`. The normal client refuses these commands before anything is
sent.

## Values

Values go through the client's codec. With a `JsonCodec` you store objects; the server keeps them as JSON text and has no commands that look inside.
Counters must be plain numbers, so let `incr` make them.

## Next

- [Connections](connections.md)
- [the reference](https://unpkg.com/@ferricstore/ferricstore/docs/api/modules.html) has every method with an example
