# Children

Use children to split one job into parts that run side by side: encode a film in three
sizes, translate a book chapter by chapter, call ten suppliers. The parent waits without
keeping a worker busy, and goes on when the parts are done.

```ts run
import {
  FerricStoreClient, JsonCodec, QueueClient, WorkflowClient, complete, waitForChildren
} from "@ferricstore/ferricstore";

const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });

const films = new WorkflowClient(client).workflow({ type: "film", initialState: "split" });
films.state("split", async (ctx) => waitForChildren(
  ["480p", "720p", "1080p"].map((size) => ({ id: `${ctx.id}:${size}`, type: "encode", payload: { size } })),
  { waitState: "waiting-for-sizes", success: "publish", failure: "clean-up" }
));
films.state("publish", async (ctx) => {
  const { children } = await ctx.flow.childResults<{ url: string }>();
  return complete({ result: children.map((child) => child.result?.url) });
});
films.state("clean-up", async () => complete({ result: "one size failed" }));

const encode = new QueueClient(client).queue("encode");

await films.start("film-7");
await films.worker().runOnce();                                            // splits the film
await encode.worker({ partitionKey: "ANY", concurrency: 3 }).runOnce(async (job) => {
  const { size } = job.payload as { size: string };
  return { url: `https://films.example.com/7/${size}.mp4` };
});
await films.worker().runOnce();                                            // joins the results

console.log((await client.get("film-7", { payload: true }))?.result);
await client.close();
```

It prints:

```text
[
  'https://films.example.com/7/1080p.mp4',
  'https://films.example.com/7/480p.mp4',
  'https://films.example.com/7/720p.mp4'
]
```

What happened:

1. `split` returned `waitForChildren`. In one write the server stored three new Flows and
   put the parent into the state `waiting-for-sizes`.
2. Workers of the type `encode` did the children like any other job. Children are normal
   Flows with their own retries.
3. When the last one was done, the server moved the parent to `publish`.
4. `childResults()` gave the results, in the order of the children's ids.

## Rules

- **Make the children's ids from the parent's id**, such as `film-7:480p`. If the step runs
  again, it asks for the same children and starts nothing twice.
- **Give `waitState` a name without a function**, so that no worker claims the waiting parent.
- Children go into the partition of their parent. Even a parent made without a partition has one
  that the server chose, so workers of the children need `partitionKey: "ANY"` or the parent's
  partition.
- A child that names another partition than its parent's is usually refused with `CROSSSLOT`,
  because the server keeps a family in one place.
- One step can start up to 100,000 children.

## Wait for all, or for the first?

| Option | Values |
| --- | --- |
| `wait` | `"all"`, the default: until every child has ended. `"any"`: until one has completed |
| `onChildFailed` | `"fail_parent"`, the default: one failed child sends the parent to `failure`. `"ignore"`: a failed child counts as ended |
| `onParentClosed` | When the parent ends first: `"cancel_children"`, the default, or `"abandon_children"`, which lets them go on |

Ask ten suppliers and take what comes back:

```ts
const quotes = new WorkflowClient(client).workflow({ type: "quote", initialState: "ask" });

quotes.state("ask", async (ctx) => waitForChildren(
  ["north", "south", "west"].map((supplier) => ({ id: `${ctx.id}:${supplier}`, type: "ask-supplier" })),
  {
    waitState: "waiting-for-suppliers",
    success: "choose",
    failure: "choose",
    onChildFailed: "ignore",
    maxActiveMs: 60_000 // a supplier who needs longer than a minute has failed
  }
));
quotes.state("choose", async (ctx) => {
  const { children, summary } = await ctx.flow.childResults<{ price: number }>();
  console.log(`${summary.completed} of ${summary.total} answered`);
  const prices = children.flatMap((child) => child.result ? [child.result.price] : []);
  return complete({ result: prices.length > 0 ? Math.min(...prices) : null });
});
```

A child that is past its `maxActiveMs` ends when a worker next claims its type, at the latest ten minutes
later. As long as a worker for `ask-supplier` runs, the parent goes on in time.

## Give all children the same input

`values` go to every child. A large input is better stored once and shared:

```ts
const books = new WorkflowClient(client).workflow({ type: "book" });
books.state("queued", async (ctx) => {
  const { ref } = await ctx.client.valuePut(ctx.payload, {
    partitionKey: ctx.partitionKey,
    ttlMs: 86_400_000
  }) as { ref: Buffer };
  return waitForChildren(
    [1, 2, 3].map((chapter) => ({ id: `${ctx.id}:${chapter}`, type: "translate", payload: { chapter } })),
    { waitState: "translating", success: "bind", failure: "clean-up", valueRefs: { book: String(ref) } }
  );
});
```

## Several groups

A parent can split its work more than once. Give each group a name, and ask for its results by
that name:

```ts
const films = new WorkflowClient(client).workflow({ type: "film" });
films.state("queued", async (ctx) => waitForChildren(
  [{ id: `${ctx.id}:subtitles`, type: "subtitles" }],
  { groupId: "texts", waitState: "waiting-for-texts", success: "texts-done", failure: "clean-up" }
));
films.state("texts-done", async (ctx) => {
  const { children } = await ctx.flow.childResults("texts");
  return complete({ result: children.length });
});
```

## Start work and do not wait

When the new work has nothing to do with this Flow's own end, make a normal Flow. An attempt that is
repeated asks again, so add `idempotent: true`:

```ts
const orders = new WorkflowClient(client).workflow({ type: "order" });
orders.state("queued", async (ctx) => {
  await ctx.flow.create(`${ctx.id}:review`, {
    type: "ask-for-review",
    runAtMs: Date.now() + 10 * 86_400_000,
    idempotent: true
  });
  return complete();
});
```

## Without a workflow

`client.spawnChildren(id, children, options)` does the same for a Flow you have claimed yourself, and
`client.childResults(id, { partitionKey })` reads the results from anywhere, also while children still
run.

## Next

- [Signals](signals.md): wait for something that is not a Flow.
- [Queries](queries.md): `client.byParent()` lists children, `client.byRoot()` the whole family.
