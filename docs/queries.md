# Queries

Use queries to answer questions about your work: which orders of this customer are open, what failed
today, how many e-mails wait. They read what the server has on disk, so a Flow is in the answer as soon as
its write was answered. A query never claims anything.

```ts run
import { FerricStoreClient, JsonCodec } from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });

await client.createMany("customer-42", [{ id: "order-1" }, { id: "order-2" }, { id: "order-3" }], {
  type: "order",
  state: "pack",
  attributes: { region: "eu" }
});

// The ready-made questions …
const open = await client.list("order", { partitionKey: "customer-42", state: "pack" });
console.log(`${open.length} orders to pack`);

// … and your own.
const answer = await client.query(
  "FROM runs WHERE partition_key = @customer AND attribute.region = @region RETURN COUNT",
  { customer: "customer-42", region: "eu" }
);
if (answer.kind === "count") console.log(`${answer.count} orders from the EU`);
await client.close();
```

It prints:

```text
3 orders to pack
3 orders from the EU
```

## One rule first: name the partition

Lists and counts look at **one partition**. There is no question over all of them, because that would mean reading
everything. If you want to see Flows together, give them the same `partitionKey` when you make them: all orders of
a customer, for example. See [Concepts](concepts.md#partition).

A single Flow is found by its id with `client.get(id)`, and by its id and partition if it has one.

## Ready-made questions

| Method | Finds |
| --- | --- |
| `list(type, { state })` | Flows in one state, `queued` unless you say otherwise, `"any"` for all |
| `search(type, { attributes })` | Flows by attributes, or by facts about their states |
| `failures(type)` | What failed, the latest first |
| `terminals(type)` | What has ended, in whatever way |
| `stuck(type, { olderThanMs })` | Flows whose worker is gone and that nobody took over |
| `byParent(id)`, `byRoot(id)` | Children, and whole families |
| `byCorrelation(id)` | What one web request set off |
| `countByState(type, state)` | A number |

All but the last need `partitionKey` and give up to 100 Flows. Payloads are not included: read them with
`client.get(id, { partitionKey, payload: true })`.

```ts
const midnight = new Date().setHours(0, 0, 0, 0);
for (const { id, partitionKey } of await client.failures("order", { partitionKey: "customer-42", fromMs: midnight })) {
  const order = await client.get(id, { partitionKey, payload: true });
  console.log(id, order?.error);
}
```

## Your own questions: FQL

FQL looks like SQL and is much smaller. There are four shapes:

```ts
// One Flow.
await client.query("FROM runs WHERE run_id = @id RETURN RECORD", { id: "order-1" });

// A page of Flows: an order and a limit are required.
await client.query(
  `FROM runs
   WHERE partition_key = @customer AND type = @type AND state IN ('failed', 'cancelled')
   ORDER BY updated_at_ms DESC LIMIT 25
   RETURN RECORDS (run_id, state, updated_at_ms)`,
  { customer: "customer-42", type: "order" }
);

// A number.
await client.query(
  "FROM runs WHERE partition_key = @customer AND state = 'pack' RETURN COUNT",
  { customer: "customer-42" }
);

// What happened to one Flow.
await client.query(
  "FROM events WHERE run_id = @id ORDER BY event_id ASC LIMIT 50 RETURN RECORDS",
  { id: "order-1" }
);
```

**Pass values as `@name`**, never by putting them into the text. Then nothing a user types can change the query.

### What you can ask for

| Field | |
| --- | --- |
| `partition_key`, `run_id`, `type`, `state`, `run_state` | `run_id` is the Flow's id. It comes back as `id` |
| `parent_flow_id`, `root_flow_id`, `correlation_id` | |
| `created_at_ms`, `updated_at_ms`, `next_run_at_ms`, `lease_deadline_ms` | Milliseconds since 1970 |
| `priority`, `attempts`, `version`, `max_active_ms` | |
| `attribute.region`, `attribute['customer.id']` | One attribute. Use brackets for names with a dot or a space |
| `state_meta.review.reviewer`, `state_meta['review']['reviewer']` | A fact about one state |

| Condition | |
| --- | --- |
| `field = @value` | Equal |
| `field IN (@a, @b)` | One of up to 20 |
| `field BETWEEN @a AND @b` | From `a` to `b`, both included |
| `field FROM @a TO @b` | From `a` up to but not including `b`. For the four time fields |
| `field IS NULL`, `attribute.region IS MISSING` | Not set; never given |

Conditions are joined with `AND`. There is no `OR`, `NOT`, `<`, `>` or `LIKE`.

### More than 100: pages

`LIMIT` is a number from 1 to 100, written into the query. If there is more, the answer has a cursor for the next page:

```ts
const query = (cursor?: string) => `FROM runs
  WHERE partition_key = @customer AND type = @type
  ORDER BY updated_at_ms DESC LIMIT 100 ${cursor ? "CURSOR @cursor" : ""} RETURN RECORDS (run_id)`;
const params = { customer: "customer-42", type: "order" };

const ids: string[] = [];
let cursor: string | undefined;
do {
  const page = await client.query(query(cursor), cursor ? { ...params, cursor } : params);
  if (page.kind !== "records") break;
  ids.push(...page.records.map((record) => String(record.id)));
  cursor = page.page.hasMore ? page.page.cursor : undefined;
} while (cursor);
```

A cursor is good for five minutes, for the same query with the same values. Pages show the present state: a Flow that changes
while you read can appear twice or not at all.

### Only some fields

Name the fields after `RETURN RECORD` or `RETURN RECORDS`, up to 32. The answer is smaller; the work in the server is the
same. `projectFlowQuery` writes that part for you and quotes names with odd characters:

```ts
const query = projectFlowQuery(
  "FROM runs WHERE partition_key = @customer AND run_id = @id",
  "record",
  FlowProjection.run.id,
  FlowProjection.run.state,
  FlowProjection.run.attribute("customer.id")
);
await client.query(query, { customer: "customer-42", id: "order-1" });
```

Texts in records are bytes: use `String(record.state)`.

## Counts by attribute

For a menu such as "EU (12), US (7)", let the type's policy index the attribute, and then ask for its values:

```ts
await client.installPolicy("order", { indexedAttributes: ["region"] });

const regions = await client.attributeValues("order", "region", { partitionKey: "customer-42", state: "any" });
for (const { value, count } of regions) console.log(String(value), count);
```

Without a `state`, only Flows in the state `queued` are counted.

Up to three attributes of a type can be indexed. Queries can filter by all attributes, indexed or not.

## Fast and slow queries

`partition_key`, `type`, `state` and a range on `updated_at_ms` choose what is read. All other conditions are checked on every Flow
that was read. So put `type` and `state` beside an attribute, and order by `updated_at_ms` when you can.

`client.explain(query, params)` shows the plan without running it. `client.explainAnalyze()` runs it and shows how many entries
were read. `client.queryIndexes()` shows whether all indexes are ready, for example after an upgrade.

## When a query is refused

A refused query throws a `FlowQueryError` that says what is wrong, where, and what to write instead:

```ts
try {
  await client.query("FROM runs WHERE state = 'failed' RETURN COUNT");
} catch (error) {
  if (!(error instanceof FlowQueryError)) throw error;
  console.error(error.message); // everything in one line, for a log
  console.error(error.code, error.hint, error.position); // the parts, for a program
}
```

| You wrote | Write |
| --- | --- |
| `SELECT * FROM runs` | `FROM runs WHERE …`: there is no `SELECT` |
| no `partition_key = …` | Pages and counts need exactly one. `IN` does not count |
| `WHERE id = …` | `run_id` |
| `attr.region` | `attribute.region` |
| `run_at_ms` | `next_run_at_ms` |
| `ORDER BY updated_at_ms` | `ORDER BY updated_at_ms DESC`: the direction is required |
| `LIMIT @n` or `LIMIT 500` | A number from 1 to 100, and then the cursor |
| `updated_at_ms > 1000` | `updated_at_ms BETWEEN 1001 AND @now` |
| `state = "failed"` | Single quotes, or a parameter |
| `state = 'a' OR state = 'b'` | `state IN ('a', 'b')` |

Two mistakes give an empty answer and no error:

- The Flow was made with a partition, and the query for its `run_id` does not name it.
- The attribute was stored as the text `"5"` and is compared with the number `5`, or the other way round.

`client.flowQuery()` and `client.flowHistory()` are deprecated legacy calls unsupported on `ferricstore2`. Use `query()` and
`history()`.

## Next

- [History, rewind and forks](history.md)
- [Payloads and values](payloads.md): attributes and state facts
