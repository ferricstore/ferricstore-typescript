# Payloads and values

A Flow carries what its workers need: an input, results of single steps, and a few facts to
search by. This page says what to put where, and what to do with large things.

```ts run
import { FerricStoreClient, JsonCodec } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });

await client.create("order-7", {
  type: "order",
  state: "charge",
  payload: { sku: "book-7", quantity: 2 },   // the input
  values: { address: { city: "Turin" } },    // named parts, read one by one
  attributes: { region: "eu" }               // facts to filter and count by
});

const order = await client.get("order-7", { payload: true, values: ["address"] });
console.log(order?.payload);
console.log(order?.values?.address);
console.log(String(order?.attributes?.region));
await client.close();
```

It prints:

```text
{ quantity: 2, sku: 'book-7' }
{ city: 'Turin' }
eu
```

## What goes where?

| | For | Size | Who reads it |
| --- | --- | --- | --- |
| `payload` | The input | up to 64 KiB is best | your code, through the codec |
| `values` | Results of steps, parts that not every step needs | any | your code, by name |
| `result`, `error` | What came out | as the payload | your code |
| `attributes` | Filters and counts: region, campaign | up to 16, values up to 256 bytes | the server and your code |
| `stateMeta` | Facts about one state: who reviewed it | up to 16 for each state | the server and your code |

Attributes and state facts can be read by the server and appear in lists, so put nothing
secret into them. Payloads, values, results and errors are bytes to the server.

Reads and lists do not bring payloads unless you ask: `client.get(id, { payload: true })`.

## The codec

The codec turns your values into bytes and back.

- `JsonCodec`: objects, texts, numbers. What went in as a `Date` comes back as text.
- `RawCodec`, the default: text and bytes go in, `Buffer`s come out.

```ts
const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
```

All programs that share the data must use the same one. For another format, or to encrypt what
you store, write your own: two methods.

```ts
import { createCipheriv, createDecipheriv, randomBytes } from "node:crypto";

const key = Buffer.from(process.env.PAYLOAD_KEY ?? "", "hex"); // 32 bytes

const encrypted: Codec = {
  encode(value) {
    const iv = randomBytes(12);
    const cipher = createCipheriv("aes-256-gcm", key, iv);
    const body = Buffer.concat([cipher.update(JSON.stringify(value)), cipher.final()]);
    return Buffer.concat([iv, cipher.getAuthTag(), body]);
  },
  decode(value) {
    const bytes = Buffer.from(value as Buffer);
    const decipher = createDecipheriv("aes-256-gcm", key, bytes.subarray(0, 12));
    decipher.setAuthTag(bytes.subarray(12, 28));
    return JSON.parse(Buffer.concat([decipher.update(bytes.subarray(28)), decipher.final()]).toString());
  }
};
```

Attributes and state facts do not go through the codec. Their text values come back as bytes:
use `String(value)`.

## Named values: from one step to the next

A step stores what it found out, and a later one reads it:

```ts
const orders = new WorkflowClient(client).workflow({ type: "order", initialState: "charge" });

orders.state("charge", async (ctx) => {
  const charge = await chargeCard(ctx.id, 1_999);
  return transition("ship", { values: { charge } });
});
orders.state("ship", async (ctx) => {
  const charge = await ctx.value("charge") as { id: string };
  return complete({ result: { paidWith: charge.id } });
});
```

- Values and the move are stored together: both or none.
- A name that is already set refuses the change, so that two workers cannot overwrite each
  other unseen. Name it in `overrideValues` when that is what you want, for example in a step
  that can be repeated.
- `claimValues: ["charge"]` on a worker or a state brings the value along with the claim and saves a
  request.
- `dropValues: ["draft"]` takes one away.

`ctx.value()` shows the values as they were when the Flow was claimed.

## One value for many Flows

When a thousand Flows need the same large input, store it once and let them point at it. The value and
the Flows must be in the same partition:

```ts
const partitionKey = "shops";
const { ref } = await client.valuePut({ "book-7": 1_999 }, { partitionKey, ttlMs: 7 * 86_400_000 }) as { ref: Buffer };

await client.enqueueMany([{ id: "shop-1" }, { id: "shop-2" }], {
  type: "reprice",
  partitionKey,
  valueRefs: { prices: String(ref) }
});
```

Without the same `partitionKey` the server refuses the Flows: `CROSSSLOT Flow shared value refs must hash to the Flow
shard`. To the workers a shared value looks like any other named value. A shared value has no owner, so it stays for
ever unless you give it a `ttlMs`. Make that longer than the Flows need.

## Large payloads

A payload of up to 64 KiB comes with the claim. The workers fetch a larger one by themselves with a second
request, so your function sees no difference. `client.get()` does not: it says how large the payload is, and you decide.

```ts
const film = await client.get("film-7", { payload: true });
if (film?.payloadOmitted && film.payloadRef) {
  const [script] = await client.valueMGet([film.payloadRef]);
  console.log(script);
}
```

Give `valueMGet` a `maxBytes` to leave out larger values: you get `{ value_size, value_omitted }` in their place.

Films, pictures and other things of many megabytes belong into a file store such as S3. Put their address into the
payload.

## How long is it kept?

A Flow that has ended is kept for 7 days, with everything that belongs to it, and then removed.
Change this for a type, for one Flow, or at its end:

```ts
await client.installPolicy("order", { retentionTtlMs: 30 * 86_400_000 });
await client.create("order-9", { type: "order", state: "charge", retentionTtlMs: 365 * 86_400_000 });
await client.complete(job.id, { ...job, ttlMs: 3_600_000 });
```

Flows that have not ended are never removed.

## Next

- [Queries](queries.md) search by attributes and state facts.
- [Production](production.md#sizes-and-limits) lists the limits.
