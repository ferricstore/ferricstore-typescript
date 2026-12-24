# FerricStore TypeScript SDK

TypeScript SDK for FerricStore and FerricFlow.

FerricFlow is an explicit durable state-machine layer over FerricStore. Your application runs normal TypeScript code. FerricFlow stores the durable workflow state, leases, retry data, values, history, signals, and terminal status.

```text
FLOW.CREATE -> FLOW.CLAIM_DUE -> handler -> FLOW.TRANSITION / COMPLETE / FAIL / RETRY
```

## Install

```bash
npm install @ferricstore/ferricstore
```

Requires Node.js 22.22 or newer. The SDK ships ESM and CommonJS builds and is tested with Node 22, 24, and 26.

Agent framework adapters are optional:

```bash
npm install @ferricstore/ferricstore @langchain/langgraph @langchain/core
# or
npm install @ferricstore/ferricstore @openai/agents
```

Use `@ferricstore/ferricstore/langgraph` for a LangGraph.js checkpointer,
long-term `BaseStore`, and FerricFlow handler bridge. Use
`@ferricstore/ferricstore/openai-agents` for an atomic, idempotent OpenAI
Agents SDK `Session`. See [docs/agent-frameworks.md](docs/agent-frameworks.md).
The generated
[agent framework API reference](https://unpkg.com/@ferricstore/ferricstore/docs/agent-api/modules.html)
covers every public adapter class and option.

## Compatibility

TypeScript SDK `0.23.0` requires FerricStore server `0.11.4` or newer. With
FerricStore 0.11.11 it negotiates compact Stream mode 34 for homogeneous auto-ID
`XADD` pipelines and compact Pub/Sub mode 35 for homogeneous `PUBLISH`
pipelines. Native wire protocol v1 and the generic fallback are unchanged.
Capabilities and response-size limits are negotiated
per connection from the HELLO-shaped startup response rather than inferred from
a server version table. Durable rewind reason attribution requires FerricStore
OSS `0.11.19` or newer; older supported servers still perform the rewind state
transition without persisting the reason reference.

ESM:

```ts
import { FerricStoreClient, JsonCodec } from "@ferricstore/ferricstore";
```

CommonJS:

```js
const { FerricStoreClient, JsonCodec } = require("@ferricstore/ferricstore");
```

## Run FerricStore Locally

```bash
docker run -p 6388:6388 \
  -e FERRICSTORE_PROTECTED_MODE=false \
  -v ferricstore_data:/data \
  quay.io/ferricstore/ferricstore:0.12.19@sha256:91364b8a9f1e20fc530154068c9a0dedbf11b2d134b92692b258feeb784eff7d
```

## Query durable runs

Use parameterized FQL1 (`FLOW.QUERY`) for bounded, partition-scoped reads.
`FROM runs` collections (`RETURN RECORDS`) and counts (`RETURN COUNT`) require
exactly one `partition_key = @p` equality predicate; point reads
(`RETURN RECORD`) require `run_id = @id` (with optional `partition_key = @p`).
`LIMIT` must be an integer literal in `1..=100` (not `@param`).

```ts
const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388");

// Partitioned run list (DESC or ASC must be explicit on each ORDER BY field)
const listQuery = `FROM runs
WHERE partition_key = @partition AND type = @type AND state = @state
ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS`;
const params = { partition: "partition-a", type: "invoice", state: "queued" };

const result = await client.query(listQuery, params);
const plan = await client.explain(listQuery, params);
const analyzed = await client.explainAnalyze(listQuery, params);
const indexes = await client.queryIndexes();
```

Built-in integer `ORDER BY` fields (1–2 distinct fields, each with explicit
`ASC` or `DESC`): `updated_at_ms`, `created_at_ms`, `next_run_at_ms` (not
`run_at_ms`), `lease_deadline_ms`, `version`, `priority`, `attempts`, and
`max_active_ms`.

### Common FQL1 query shapes

```ts
// Point read: run_id = @id is required (partition_key = @partition is optional).
// Note: run_id in WHERE/RETURN maps to "id" in returned record maps.
const point = await client.query(
  "FROM runs WHERE partition_key = @partition AND run_id = @id RETURN RECORD",
  { partition: "partition-a", id: "run-1" }
);

// Exact count within a partition
const counted = await client.query(
  `FROM runs
   WHERE partition_key = @partition AND type = @type AND state = @state
   RETURN COUNT`,
  { partition: "partition-a", type: "invoice", state: "queued" }
);
if (counted.kind === "count") {
  console.log("queued invoices:", counted.count);
}

// Attribute predicate (use attribute.<name> or attribute['<name>'], NOT attr.*;
// state_meta.<state>.<name> / state_meta['<state>']['<name>'] also requires type = @type)
const byAttribute = await client.query(
  `FROM runs
   WHERE partition_key = @partition
     AND type = @type
     AND attribute['customer'] = @customer
     AND state_meta['review']['risk'] = @risk
   ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS`,
  { partition: "partition-a", type: "invoice", customer: "acme", risk: "high" }
);

// Event history via FQL (requires run_id = @id and ORDER BY event_id ASC|DESC LIMIT n)
const fqlEvents = await client.query(
  `FROM events
   WHERE run_id = @id AND partition_key = @partition
   ORDER BY event_id ASC LIMIT 50 RETURN RECORDS`,
  { id: "run-1", partition: "partition-a" }
);
```

### Cursor pagination

Cursors are opaque `@param` tokens (`CURSOR @cursor`) with a 5-minute TTL,
bound to the query digest, and invalidated on server restart. Always reuse the
same query shape and filter parameters across pages:

```ts
const firstPageQuery = `FROM runs
WHERE partition_key = @partition AND type = @type AND state = @state
ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS`;
const nextPageQuery = `FROM runs
WHERE partition_key = @partition AND type = @type AND state = @state
ORDER BY updated_at_ms DESC LIMIT 25 CURSOR @cursor RETURN RECORDS`;
const pageParams = { partition: "partition-a", type: "invoice", state: "queued" };

let cursor: string | undefined;
const allRuns = [];
do {
  const page = cursor == null
    ? await client.query(firstPageQuery, pageParams)
    : await client.query(nextPageQuery, { ...pageParams, cursor });
  if (page.kind !== "records") break;
  allRuns.push(...page.records);
  cursor = page.page.hasMore ? page.page.cursor : undefined;
} while (cursor != null);
```

### Convenience query helpers and `FLOW.HISTORY`

For standard partition-scoped reads, the client compiles typed helpers directly
to FQL1 `FLOW.QUERY`:

- `list(type, options)` — runs by type and state (defaults to `state: "queued"`, newest `updated_at_ms` first).
- `search(type, options)` — runs filtered by indexed `attributes` and/or `stateMeta`.
- `terminals(type, options)` — `completed`, `failed`, or `cancelled` runs for a concrete type.
- `failures(type, options)` — failed runs for a type.
- `byParent(parentFlowId, options)`, `byRoot(rootFlowId, options)`, `byCorrelation(correlationId, options)` — lineage queries.
- `stuck(type, options)` — `running` flows whose `lease_deadline_ms` is at or before `nowMs - olderThanMs`.

Use `client.history(id, options)` for direct `FLOW.HISTORY` audit event reads
(with event, time, and version bounds, reverse order, and payload/value
hydration), or `FROM events` via `client.query()`. Do **not** use the
deprecated legacy `FERRICSTORE.TELEMETRY` methods `client.flowQuery()` or
`client.flowHistory()` — they are legacy Elixir-only commands and are
unsupported on `ferricstore2` and embedded nodes.

### Indexes and result projections

Each index reports `coveringFields`, which identifies the built-in and dynamic
`attribute.*` or `state_meta.*` fields that it can return without record
hydration. Its `format` values are opaque storage-generation identifiers; use
them to detect a rebuild requirement, not to decode server storage. The
`counter` format is absent for indexes without counters.

Select a sparse result map by adding up to 32 source-specific fields after
`RETURN RECORD` or `RETURN RECORDS`, for example
`RETURN RECORDS (run_id, state, attribute['customer'])`. A bare return keeps the
complete public record. Projection runs after authorization, authoritative
recheck, ordering, and cursor calculation: it reduces retained result data,
encoding, network, and client decoding work, but not index scans or hydration.

Use the source-aware builder to avoid hand-quoting result selectors:

```ts
const projected = projectFlowQuery(
  "FROM runs WHERE partition_key = @partition AND run_id = @run",
  "record",
  FlowProjection.run.id,
  FlowProjection.run.state,
  FlowProjection.run.attribute("customer")
);
const result = await client.query(projected, { partition: "partition-a", run: "run-1" });
```

### Common FQL1 Pitfalls (`unsupported_query_shape`)

- **Missing partition scope**: `FROM runs` collections (`RETURN RECORDS`) and
  counts (`RETURN COUNT`) require exactly one `partition_key = @p` equality
  predicate.
- **Wrong timestamp field name**: use `next_run_at_ms`, not `run_at_ms`.
- **Wrong attribute / state metadata prefix**: use `attribute.<name>` or
  `attribute['<name>']` (never `attr.*`), and `state_meta.<state>.<name>` or
  `state_meta['<state>']['<name>']`.
- **Parameterized or out-of-range `LIMIT`**: `LIMIT` must be an integer literal
  from `1` through `100` (not `LIMIT @limit`).
- **Missing `ASC`/`DESC` or invalid `ORDER BY`**: provide 1–2 distinct built-in
  integer `ORDER BY` fields (`updated_at_ms`, `created_at_ms`,
  `next_run_at_ms`, `lease_deadline_ms`, `version`, `priority`, `attempts`,
  `max_active_ms`), each with an explicit `ASC` or `DESC`.
- **Inline cursor string or expired cursor**: `CURSOR @cursor` must be a named
  `@param`; cursors expire after 5 minutes, are bound to the query digest, and
  are invalidated on restart.
- **Range bounds**: `FROM ... TO ...` is half-open `[a, b)` on the four
  timestamp fields only (`updated_at_ms`, `created_at_ms`, `next_run_at_ms`,
  `lease_deadline_ms`); `BETWEEN ... AND ...` is closed `[a, b]`.
- **Returned ID field name**: `run_id` in `WHERE`/`RETURN` maps to `"id"` in
  returned record maps.
- **Unbounded `FROM events`**: `FROM events` requires `run_id = @id` (with
  optional `partition_key = @p`) and `ORDER BY event_id ASC|DESC LIMIT n RETURN RECORDS`.
- **Legacy telemetry helpers**: avoid deprecated `flowQuery()` and
  `flowHistory()`; use `query()` / convenience helpers and `history()`.

### Handling `FlowQueryError`

Server-side FQL1 syntax, planning, and scope errors throw `FlowQueryError`. Its
`message` formats the server message alongside `code`, source `position`,
`detail`, and `hint` so stack traces and logs are immediately actionable, while
structured fields remain available programmatically:

```ts
import { FlowQueryError } from "@ferricstore/ferricstore";

try {
  await client.query(query, params);
} catch (error) {
  if (error instanceof FlowQueryError) {
    console.error(error.message);
    console.error({
      code: error.code,
      detail: error.detail,
      hint: error.hint,
      position: error.position,
      serverMessage: error.serverMessage
    });
  }
  throw error;
}
```

## HTTP transport

`fromUrl` accepts `http://` and `https://` without changing the command API.
HTTP/1.1 uses a persistent keep-alive pool. Set `http2: true` to use one
multiplexed HTTP/2 session per origin:

```ts
const client = await FerricStoreClient.fromUrl(
  "https://ferricstore-http.example.com",
  {
    httpOptions: {
      username: "default",
      password,
      http2: true
    }
  }
);

await client.ping();
```

Use `bearerToken` for Bearer authentication. Basic username/password
authentication requires HTTPS; omitting the username uses `default`. One SDK
pipeline becomes one ordered HTTP request. `httpOptions` also bounds request
and response bytes, batch items, HTTP/1.1 sockets or concurrent HTTP/2 streams,
redirects, and the whole request deadline. HTTP/2 honors the peer's advertised
stream limit and queues excess work locally within the same deadline.

The HTTP endpoint is stateless. `AUTH`, `CLIENT`, transactions, Pub/Sub
subscriptions, session state, and cluster/replication session controls require
native TCP and fail before network I/O. Blocking list, sorted-set, and stream
reads remain supported as long-lived HTTP requests, including inside an explicit
ordered pipeline. Their declared server waits are added to the ordinary
whole-request deadline; a zero block disables the SDK request deadline until the
request completes or the client closes. Independently submitted blocking calls
are not auto-coalesced. Redirects intentionally retain authentication and custom
headers across origins, so configure only endpoints and redirect targets you
trust. Use `ferric://` or `ferrics://` whenever connection-local behavior is
required.

Run the complete HTTP-compatible integration surface through a real TLS
listener with ACL authentication using:

```bash
FERRICSTORE_IMAGE=quay.io/ferricstore/ferricstore:0.12.19@sha256:91364b8a9f1e20fc530154068c9a0dedbf11b2d134b92692b258feeb784eff7d \
  npm run test:integration:http
```

The runner creates a private CA, verifies that unauthenticated access and a
restricted user's forbidden `SET` are rejected, and sets
`FERRICSTORE_USERNAME`, `FERRICSTORE_PASSWORD`, and `FERRICSTORE_CA_FILE` for
the tests. Native-only subscriptions, topology, and session controls stay in
the native integration jobs.

## Cluster-aware client

For a single node, use `fromUrl`. For a FerricStore cluster, pass multiple seed URLs. The SDK fetches the server `SHARDS` topology, routes keyed commands to the current shard leader, and refuses learned hosts outside the seed-host trust set by default. The creation promise resolves only after startup and authentication succeed; cluster creation also waits for the initial topology, so connection failures reject the corresponding `await` directly.

Cross-shard pipelines are grouped into one native pipeline per leader/lane and
merged back into caller order. Decomposable multi-key commands (`MGET`,
`EXISTS`, `DEL`, `UNLINK`, and `FLOW.VALUE.MGET`) use the same parallel shard
fan-out; atomic multi-key commands are never split client-side. Pass
`{ ordered: true }` as the second argument to `client.pipeline()` when later
commands depend on earlier ones and the transport may need an individual or
cross-route fallback.

```ts
const flow = await FerricStoreClient.fromUrls(
  [
    "ferric://fs0.example.com:6388",
    "ferric://fs1.example.com:6388",
    "ferric://fs2.example.com:6388"
  ],
  {
    codec: new JsonCodec(),
    nativeOptions: {
      // Use "any" only inside a trusted private network.
      endpointPolicy: "seed_hosts",
      // Bound client-side route fan-out; freed slots refill immediately.
      topologyConcurrency: 16,
      warmConnections: true
    }
  }
);

await flow.refreshTopology();
console.log(await flow.route("tenant-a:order-1"));
```

Learned topology endpoints are checked before connection. The default
`"seed_hosts"` policy permits exact seed endpoints plus `trustedHosts`;
`"none"` permits exact seed endpoints only. Use `"any"` only when every
server-advertised endpoint is already inside a trusted network boundary.
All HA seed URLs must use the same `ferric://` or `ferrics://` transport;
`tlsOptions` configures a secure transport but does not change a URL's scheme.
Each seed connection uses only the credentials embedded in its own URL. The
first complete seed credential pair is reused for learned cluster endpoints,
but never overrides another seed URL, even when that seed is first reached
through learned topology. Duplicate seed endpoints with conflicting effective
credentials are rejected. Explicit `nativeOptions.username` and `password`
remain an intentional cluster-wide override.

The option types follow ownership: `NativeAdapterOptions` contains direct
connection settings, `TopologyNativeAdapterOptions` adds learned-endpoint
policy, and `NativeClientOptions` adds reconnect/HA seed selection. Passing a
higher-layer option to `NativeAdapter.fromUrl()` is rejected instead of being
silently ignored.

`topologyConcurrency` defaults to 16 and bounds client-side per-route work such
as cross-shard fan-out, split pipelines, warm-up, and shutdown. It uses
continuous slot filling: when one route finishes, the next waiting route starts
without waiting for the rest of the current group. This setting is local to one
client process or pod; it does not configure FerricStore server concurrency.

Automatic reconnect retries only an operation rejected before it could be
written. If a connection closes while a request is in flight, the SDK surfaces
that error because the server may already have applied the command; it does not
replay an uncertain mutation. A later request reconnects normally. Use
FerricFlow fencing or command-level idempotency when the caller needs safe
application retries. `ConnectionClosedError.requestDisposition` exposes this
decision as `"unsent"` or `"possibly_sent"` when the transport can classify it;
unclassified failures are treated conservatively as possibly sent.
`RequestTimeoutError.requestDisposition` provides the same retry-safety signal:
timeouts while waiting for a local flow-control or write-queue slot are
`"unsent"`, while a request whose frame entered the socket is
`"possibly_sent"`. Do not automatically retry a possibly-sent mutation.
HTTP `408` responses, truncated responses, stream resets, and other failures
after dispatch are also treated as uncertain even if an intermediary labels
them retry-safe. Local HTTP validation, encoding, size-limit, closed-client,
and unsupported-command failures are marked `"unsent"` and perform no network
exchange.
`autoReconnect` accepts `maxRetries`, `baseDelayMs`, `maxDelayMs`, and
`jitterPct`; backoff is applied only after a reconnect attempt itself fails.

Topology-aware clients retry one routed command or one physical fused pipeline
after a successful topology refresh only when the server's typed reroute error
explicitly reports both `retryable: true` and `safe_to_retry: true`. Producer
backpressure follows the same flags and honors `retry_after_ms` within the
configured delay cap. Split or scattered pipelines and uncertain connection
failures are never replayed.

Connection-local state mutations (`AUTH`, `CLIENT SETNAME`, `QUIT`, `RESET`,
and related native controls) are rejected on reconnecting and topology clients
because they cannot be applied atomically to every current and future socket.
Configure `nativeOptions.username`, `password`, `clientName`, and `events` when
creating those clients, and use `close()` for shutdown. A directly managed
single `NativeAdapter` retains connection-local command semantics. Native
`CLIENT TRACKING` and `CLIENT CACHING` are unsupported; use native event
subscriptions instead.

### Deployment integration tests

The default integration suite targets one local development server. Real HA,
TLS, and authentication deployments can be verified with the opt-in deployment
suite:

```bash
FERRICSTORE_HA_URLS=ferric://fs0:6388,ferric://fs1:6388 npm run test:integration:deployment

FERRICSTORE_TLS_URL=ferrics://fs0:6389 \
FERRICSTORE_TLS_CA_FILE=/path/to/ca.pem \
npm run test:integration:deployment

FERRICSTORE_AUTH_URL=ferric://app:secret@fs0:6388 \
npm run test:integration:deployment
```

The HA fixture must advertise at least two reachable leader endpoints. The auth
fixture must require credentials even for the default user. Set
`FERRICSTORE_TLS_PLAINTEXT_URL` as well to verify that a TLS-only deployment
rejects its plaintext listener. HA TLS/auth options are available through
`FERRICSTORE_HA_TLS_CA_FILE`, `FERRICSTORE_HA_TLS_SERVERNAME`,
`FERRICSTORE_HA_USERNAME`, and `FERRICSTORE_HA_PASSWORD`.

You can also keep one primary URL and add seeds:

```ts
const flow = await FerricStoreClient.fromUrl("ferric://fs0.example.com:6388", {
  nativeOptions: {
    haRouting: true,
    seeds: ["ferric://fs1.example.com:6388", "ferric://fs2.example.com:6388"]
  }
});
```

Native connections honor the flow-control windows advertised by the
HELLO-shaped `STARTUP` response and
`WINDOW_UPDATE`. Available data-request slots are refilled immediately as
responses finish; waiting requests are scheduled fairly across protocol lanes.
The adapter also caps automatic lanes and same-lane work to the advertised lane
queue, and caps ordered pipeline chunks and outbound frame bodies to the limits
negotiated during startup. Compact response codecs and aggregate response sizes
are enabled only when advertised for that connection.
Set `nativeOptions.maxQueuedRequests` to bound the local waiter queue (default
`65_536`, or `0` to reject immediately when all advertised slots are occupied).
Queue waiting counts toward `nativeOptions.timeoutMs`.

Control requests do not consume server data credits. Set
`nativeOptions.maxPendingControlRequests` to bound correlated control requests
awaiting responses on each connection (default `4_096`).

If Node reports socket backpressure, later encoded frames wait for `drain` in a
bounded client queue. Set `nativeOptions.maxQueuedWriteBytes` to control that
queue (default 64 MiB). Once it holds that many bytes, a request waits for room,
in order, before it is encoded, so a burst of big payloads slows down instead of
failing and the queue never holds more than one request past the limit. The
wait counts toward the request's timeout; a request that times out while
waiting is `RequestTimeoutError` with `requestDisposition: "unsent"`, safe to
retry. `0` rejects later writes at once with `OverloadedError` instead. Healthy
socket writes still go directly to `socket.write` without entering the queue.

## Durable Queue

```ts
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const flow = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
  codec: new JsonCodec()
});

const emails = new QueueClient(flow).queue("email");

await emails.enqueue("email-1", {
  idempotent: true,
  payload: { template: "welcome", userId: "user-1" }
});

await emails.enqueueMany([{ id: "email-2", payload: { template: "receipt" } }], {
  autoPartitionBatchSize: 1_000,
  autoPartitionConcurrency: 8
});

await emails.worker({ batchSize: 100, concurrency: 16, worker: "email-worker-1" }).run(async (job) => {
  console.log(job.id, job.payload);
  return { sent: true };
});
```

## Large Payloads

Payloads up to the request limit work like small ones: 16 MB per native frame,
and 1 MiB per HTTP request by default (`httpOptions.maxRequestBytes`). Reads return a
payload inline up to 64 KiB and the server keeps larger ones on disk; a claim
fetches those by reference in one extra request per batch, so queue workers
and workflow handlers always get the whole payload:

```ts
const docs = new QueueClient(flow).queue("index-documents");

// About 500 KB of text.
await docs.enqueue("doc-1", { payload: { name: "handbook.txt", body: handbookText } });

await docs.worker({ worker: "indexer-1" }).run(async (job) => {
  const { body } = job.payload as { name: string; body: string }; // the whole document
  return { words: body.split(" ").length };
});
```

Outside a worker, `get(id, { payload: true })` reports a large payload as
omitted, with its reference and size, and `valueMGet()` reads it:

```ts
const record = await flow.get("doc-1", { payload: true });
if (record?.payloadOmitted === true) {
  const [payload] = await flow.valueMGet([record.payloadRef ?? ""], { maxBytes: record.payloadSize });
}
```

A claim that sets `payloadMaxBytes` keeps its limit, and larger payloads stay
omitted. Keep data beyond the request limit in object storage and pass a
reference. [examples/large-payloads.ts](examples/large-payloads.ts) is the
complete program: a queue, a two-state workflow and a read by reference.

## Embedded Node

`FerricStoreClient.embedded()` runs a ferricstore2 node as a child process of
your application, on a free port of 127.0.0.1, with its data in a directory
you choose. Nothing else to install or start:

```bash
npm install @ferricstore/ferricstore @ferricstore/ferricstore2
```

```ts
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const flow = await FerricStoreClient.embedded({ codec: new JsonCodec(), dataDir: "./.ferricstore" });

const emails = new QueueClient(flow).queue("email");
await emails.enqueue("email-1", { payload: { template: "welcome" } });
await emails.worker({ worker: "email-worker-1" }).runOnce(async (job) => ({ sent: true }));

await flow.close(); // stops the node too
```

- `@ferricstore/ferricstore2` installs the node binary for macOS (arm64, x64)
  and Linux (x64, arm64; glibc 2.35 or newer). Elsewhere, pass `binaryPath` or
  set `FERRICSTORE_BINARY`.
- To run a node on its own, for `curl` or an application in another language:
  `npx @ferricstore/ferricstore2 --data-dir ./.ferricstore` (ferricstore2
  0.2.14 or newer).
- The data stays in `dataDir` across restarts. One node holds a directory at a
  time: a second start on it waits for the first, then times out
  (`startTimeoutMs`, default 30 s).
- The node stops with `close()` and when your process ends, however it ends:
  a crash, `kill` or `kill -9` included. It stops once its standard input, a
  pipe from your process, closes (ferricstore2 0.1.1 or newer; an older node
  stops on a normal exit only and may keep holding `dataDir` after a crash).
  `EmbeddedNode` starts and stops a node on its own, for a client you connect
  yourself.
- The node's own clock decides due times and leases, as a server's does;
  `clientClock: true` makes it take the `nowMs` commands carry, for tests.
- The node holds at most 64 MiB of requests at once (`maxInFlightBytes`; a
  server's default is 256 MiB). A request counts until its change is durable;
  past the limit, the next requests wait in your process, so a burst of big
  payloads is not held twice. It is not a limit on one payload: a request
  larger than it waits until the node holds nothing else, then goes alone.
- ferricstore2 serves the Flow API: queues, workflows, timers, fan-out,
  `FLOW.QUERY` / FQL1, `FLOW.HISTORY`, named values, schedules, and governance,
  with payloads of any size. It does not serve the key-value, stream, pub/sub
  or transaction commands, nor the OpenAI Agents and LangGraph stores built on
  them; use a FerricStore server for those.
- Legacy `FERRICSTORE.TELEMETRY` methods (`flowQuery()`, `flowHistory()`) are
  not supported on embedded `ferricstore2` — use `query()` (or `list()`,
  `search()`, `terminals()`, `failures()`, `byParent()`, `byRoot()`,
  `byCorrelation()`, `stuck()`) and `history()` instead.
- ferricstore2 is pre-release.

## Explicit Workflow

```ts
import { FerricStoreClient, JsonCodec, WorkflowClient, complete, transition } from "@ferricstore/ferricstore";

const flow = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
  codec: new JsonCodec()
});

const order = new WorkflowClient(flow).workflow({
  initialState: "created",
  type: "order"
});

order.state("created", async (ctx) => {
  await chargeCard(ctx.payload);
  return transition("charged");
});

order.state("charged", async (ctx) => {
  await sendReceipt(ctx.id);
  return complete({ result: { ok: true } });
});

await order.start("order-1", {
  idempotent: true,
  payload: { amount: 42, userId: "user-1" }
});

await order.worker({
  batchSize: 50,
  concurrency: 8,
  states: ["created", "charged"],
  worker: "order-worker-1"
}).run();
```

Handlers return explicit durable outcomes:

- `transition("next_state")`
- `complete({ result })`
- `retry({ error })`
- `fail({ error })`
- `release({ reason, runAtMs })` (see [Shutting Down And Handing Back](#shutting-down-and-handing-back))
- `waitForChildren(children, { waitState, success, failure })` (see [Fan-Out And Fan-In](#fan-out-and-fan-in))

FerricFlow does not replay TypeScript handler code. Workers claim a durable state, run normal code, then write the next state through the FerricFlow API.

For chainable state changes, pass the current claim directly to `advance()`.
It reads the workflow identity, logical state, lease token, and fencing token
from the claim and returns the renewed claim:

```ts
job = await flow.advance(job, { toState: "schedule_warning" });
```

Use `step()` when a closure result must be journaled with the transition:

```ts
const stepped = await flow.step(job, {
  name: "charge-customer:v1",
  run: async () => await stripe.charges.create(
    { amount: 150, currency: "usd", customer: customerId },
    { idempotencyKey: `${job.id}:charge-customer:v1` }
  ),
  toState: "schedule_warning"
});
job = stepped.job;
```

The step name must remain stable across retries. A committed result is returned
without running the closure again. A worker can still stop after an external
effect succeeds but before FerricStore commits the result, so external systems
still need the same stable provider idempotency key. The closure runs in the
calling worker's JavaScript execution context; the SDK does not move it to a
global thread pool.

A waiting workflow does not occupy a worker. Persist a timer, signal, approval,
or scheduled state and return the waiting transition so the current claim is
released. When the wait condition is satisfied, any available worker can acquire
a fresh lease and continue from the stored state. If no worker is
running, the workflow remains durable until one becomes available.

`stepContinue()` remains available only as a deprecated low-level migration API.
Use `advance(job, { toState })` for a state-only transition and
`step(job, { name, run, toState })` when the closure result must be journaled.

`nowMs` is an explicit client timestamp sent with a command. When omitted, the
SDK samples the client wall clock separately for each request. It is intended
mainly for deterministic tests and is not a server-response timestamp or a
transport timeout. `timeoutMs`, by contrast, is the client-side request
deadline. For a command that intentionally blocks on the server, its declared
server wait is added to that client deadline; an unbounded server wait has no
response timer.

Per-job `run()` workers cap every claim to currently available concurrency. They continuously refill slots by default, so if five of ten jobs finish and their terminal writes are acknowledged, one client-side `claim(limit: 5)` can start five replacements while the other five continue. Queue completions produced in the same event-loop turn remain batched. A slot stays occupied through its `complete`, `retry`, or `fail` acknowledgement; the worker never exceeds its local concurrency limit.

Full-record claims across multiple states are returned by the claim command itself, including requested payloads and named values. `FLOW.GET` hydration is retained only for compatibility with a server that unexpectedly returns legacy compact tuples. That fallback preserves result order and is bounded to 16 concurrent reads by default; set `legacyClaimHydrationConcurrency` on the client to tune it. If a fallback read fails, `ClaimHydrationError.claimed` contains every already-leased job, while `hydratedItems` contains the indexed records that finished successfully; `failedIndex` and `cause` identify the first observed failure. Set `jobOnly: true` when compact claim metadata is sufficient; compact state metadata is decoded directly from the claim response without per-job `FLOW.GET` calls.

Use `refillStrategy: "wave"` to wait for the entire current claim to settle before claiming again. `refillDelayMs` adds a small coalescing window before a continuous refill; the default `0` still coalesces completions for one event-loop turn. Batchable queue completions and same-route replacement claims share one ordered native pipeline by default; set `fuseCompleteClaim: false` to keep them as separate requests. `runOnce()` and batch-handler APIs remain finite and wave-oriented. These controls are local to one worker instance or pod: two pods configured with `concurrency: 10` can execute up to twenty jobs collectively.

Worker claim and terminal-write batches use the client's `flowManyBatchLimit`,
which defaults to FerricStore's standard 1,000-item limit and should match the
server's `flow_max_batch_items` setting. Higher handler concurrency remains
supported and is filled through multiple bounded claims. `completeAsyncDepth`
is normalized to a finite, non-negative integer; non-finite values use the safe
worker-mode default. If an asynchronous completion fails after earlier writes
succeed, `QueueCompletionError.completed` reports every successful completion
drained by the same call, regardless of where the failed completion appeared.

Worker `blockMs` values must be safe non-negative integers from `0` through
`4_294_967_295`; invalid values fail before a blocking claim is dispatched. When
a worker combines `blockMs` with an `AbortSignal`, native long polls are bounded
by `abortPollMs` (default `1_000`) so shutdown is observed without abandoning an
in-flight claim that may already have leased work. Finite server blocking time
is added to the transport timeout rather than consuming it. Raw
`FLOW.CLAIM_DUE` `BLOCK` and `BLOCK_MS` arguments use the same validation before
native or HTTP preparation.
For malformed raw commands, recognized option/value pairs are skipped before an
unsupported tail is scanned for `BLOCK`/`BLOCK_MS`; every subsequent marker is
treated as an option and its successor is validated. This intentionally fails
closed when arbitrary malformed tail data happens to equal `BLOCK`. Explicit
`COMMAND_EXEC` wrappers and custom executors remain opaque escape hatches.

Unpartitioned `enqueueMany` calls preserve caller result order. Over a single
endpoint they send `AUTO` requests of up to `autoPartitionBatchSize` items or
4 MiB of values, and the server gives each item its auto partition. A client
that routes by key (`fromUrls`, seeds or `haRouting`) groups items by auto
partition in linear time and sends each partition's chunks, in order, to its
owner. Either way, `autoPartitionConcurrency` bounds the requests in flight.
The defaults above match the server's standard 1,000-item Flow batch limit
while avoiding unbounded requests.
Explicit and mixed-partition independent batches use the same hard request cap;
all Flow many mutations split larger inputs only when `independent: true`.
`independent: false` is never silently split and rejects oversized inputs before
dispatch. Set `flowManyBatchLimit` on the client when the server uses a custom
`flow_max_batch_items` value. If a later independent chunk fails,
`FlowBatchError.completedItems` reports the exact input indices and values whose
results were already confirmed; the original failure remains available as
`cause`.

Workers renew active leases every half lease by default and stop renewal before the fenced terminal write. Set `leaseRenewal: false` only when the handler is guaranteed to finish comfortably inside `leaseMs`; use `leaseRenewIntervalMs` to override the renewal interval.

`ctx.valueMany(names)` deduplicates shared references and fetches every missing referenced value with one `FLOW.VALUE.MGET`. Inline and locally cached values do not consume network work, and a stored JSON `null` remains distinct from a missing reference.

Flow fencing tokens remain `number` values while safe and are returned as
`bigint` once they exceed JavaScript's safe integer range. Pass the token back
unchanged; all fenced mutation APIs accept the exported `FencingToken` type,
and native compact claim and batch paths preserve its signed 64-bit value
exactly.

## Preferring Partitions

A worker that is quicker with some work than with other, such as a GPU worker
with a model loaded, can take that work first (ferricstore2 0.2.12 or newer):

```ts
let loaded = ["model:llama"];

const worker = queue.worker({
  partitionKey: "ANY",
  preferPartitions: () => loaded,
  preferWindowMs: 60_000
});
```

`preferPartitions` is a list, best first, or a function the worker calls before
each claim. A claim that is already waiting on the server keeps the list it was
sent with.

- When the preferred partitions have no due Flow, the claim takes the oldest of
  the others.
- A preference orders Flows of one priority; a higher priority still goes first.
- No Flow is passed over for one that fell due `preferWindowMs` or more after
  it. The server's default is 60,000.
- A claim prefers at most 16 partitions, and only ones it takes from: use
  `partitionKey: "ANY"` or list them in `partitionKeys`. The server refuses
  others. An empty list prefers nothing.

Queue and workflow workers take both options, and so do `claimDue`, `claimJobs`,
`reclaim` and `completeJobsAndClaimJobs`. The claim command of a push
subscription takes `"PREFER_PARTITIONS", 2, "a", "b"` and
`"PREFER_WINDOW_MS", 60_000`. Older servers refuse a claim that prefers.

## Shutting Down And Handing Back

`drain()` stops a worker and hands back what it does not finish, so another
worker takes it at once instead of after the lease:

```ts
const worker = queue.worker({ concurrency: 8 });
const running = worker.run(handler);

process.once("SIGTERM", async () => {
  const { released, timedOut } = await worker.drain({ timeoutMs: 25_000, reason: "deploy" });
  console.log(`${released} jobs handed back${timedOut ? ", some handlers cut short" : ""}`);
  await client.close();
});
await running;
```

- No more Flows are claimed.
- Claimed Flows whose handler has not started are released at once.
- Running handlers may finish until `timeoutMs` (25 seconds by default, under
  the 30 that Kubernetes gives).
- After that, finished Flows are completed and the others are released.
  JavaScript cannot stop a handler, so it runs on, but nothing it still sends
  for its Flow is taken. The promise of `run()` ends with its last handler.

A release spends no attempt. Queue and workflow workers both have `drain()`, and
a drained worker can run again. Do not await `drain()` inside a handler: it
waits for that handler.

A handler hands its own Flow back with `release()`. Use it when the worker is the
reason, not the Flow:

```ts
workflow.state("render", async (ctx) => {
  if (!gpu.available()) return release({ reason: "gpu lost", runAtMs: Date.now() + 5_000 });
  return complete({ result: await gpu.render(ctx.payload) });
});
```

`reason` is 1 to 64 bytes and kept in the history. Without `runAtMs` the Flow is
due at once. A Flow may be released 100 times before it moves on; after that a
release counts as a retry, so a Flow that stops every worker still ends. Set
another limit with `client.installPolicy(type, { maxReleases })`, and read the
count as `record.releases`. Outside a handler there are `client.release()` and
`client.releaseMany()`.

This needs ferricstore2 0.2.11 or newer. In a group of nodes, run
`CLUSTER.UPGRADE FINALIZE` once every node has that version. Another server
refuses the release: `drain()` then rejects after it completed what was
finished, and the other Flows wait for their lease to end.

## Fan-Out And Fan-In

A handler fans out by returning `waitForChildren()`. FerricStore creates the
child Flows and parks the parent in `waitState` in one fenced command, so the
parent holds no lease or worker while its children run. When the group
resolves, FerricStore moves the parent to `success` or `failure`, where any
worker can claim it and read the children's results:

```ts
import { complete, waitForChildren } from "@ferricstore/ferricstore";

image.state("received", (ctx) =>
  waitForChildren(
    ["small", "large"].map((size) => ({ id: `${ctx.id}:${size}`, payload: { size }, type: "resize" })),
    { failure: "resize_failed", groupId: "resizes", success: "resized", waitState: "waiting_for_resizes" }
  )
);

image.state("resized", async (ctx) => {
  const resizes = await ctx.flow.childResults<{ url: string }>("resizes");
  return complete({ result: { urls: resizes.children.map((child) => child.result?.url) } });
});
```

- `wait: "all"` (the default) resolves the group when every child is terminal.
  `wait: "any"` resolves it when the first child completes.
- `onChildFailed: "fail_parent"` (the default) resolves the group to `failure`
  at the first failed or cancelled child. `"ignore"` waits for the group and
  lets the `success` handler decide what a failed child means.
- When a group resolves while children are still running, FerricStore cancels
  them, unless `onParentClosed: "abandon_children"` was set.
- `ctx.flow.childResults(groupId)` returns the group's summary and each child's
  id, status, and decoded result or error, ordered by child id. It costs one
  `FLOW.GET` and one `FLOW.VALUE.MGET`. `client.childResults(parentId, options)`
  reads any parent's group.
- If the spawn response is lost and the same group is sent again, the server
  treats it as already applied instead of creating a second set of children.
- Fan-in needs FerricStore 0.11.19 or newer. Older servers never make a parent
  claimable again after its group resolves.

[examples/fanout.ts](examples/fanout.ts) is the complete program.

## Coming From Temporal

FerricFlow is a durable state machine, not a durable-execution engine. Temporal
replays your workflow function to rebuild its local variables; FerricFlow never
replays code. A handler runs one named state, returns an outcome, and the
outcome is committed. Any worker can then run the next state.

| Temporal | FerricFlow in this SDK |
| --- | --- |
| Workflow function | A workflow type with one handler per named state |
| `await` on an activity | A state whose handler calls the activity and returns `transition()` |
| Activity result recorded in history | `ctx.step({ name, run, toState })`: stores the result with the move to `toState`; a reclaimed Flow reads it instead of calling the activity again |
| Local variables across `await` | Named values: `transition("next", { values })`, read with `ctx.value()` |
| `executeChild` / `Promise.all` of children | `waitForChildren()` plus `ctx.flow.childResults()` |
| Signals | `client.signal(id, { signal, ifState, transitionTo, idempotencyKey })` |
| Queries | `client.get(id)` for state and values, FQL1 with `client.query()` |
| Search attributes | Policy-indexed attributes and FQL1 |
| `sleep` / durable timers | `transition("next", { runAtMs })` |
| Retry policies | Per-type and per-state retry policies with backoff and exhaustion routing |
| Activity heartbeats and timeouts | Leases, renewed automatically while the handler runs |
| Workflow execution timeout | `maxActiveMs` |
| Cron workflows and schedules | Durable schedules: cron, interval, one-shot, overlap and catch-up policies |
| `continueAsNew` | Not needed: nothing is replayed. History is capped per Flow (100,000 events by default) |
| `patched()` and versioning | Not needed for code changes. Keep a handler for every state that in-flight Flows can still be in |
| Temporal UI and CLI | The operations dashboard and the [`ferric` CLI](https://github.com/ferricstore/command-line) |

[examples/tenant-sync.ts](examples/tenant-sync.ts) ports a Temporal workflow
that runs integrations in parallel, waits for all of them, and branches twice
on the results. The Temporal original is in the file's header comment.

What to expect when porting:

- **It is a rewrite of the orchestration, not a port of the code.** Each
  `await` that must survive a crash becomes a named state. Activities stay
  ordinary async functions. The registration API looks like Temporal's, but a
  Flow resumes at its last committed state, not inside a function: if a
  handler runs `step()` twice and the worker dies between them, the Flow
  resumes in the first step's `toState`, so that state needs a handler.
- **Handler code runs at least once; committed outcomes apply once.** A worker
  can crash after an activity ran but before its outcome was committed, so
  activities still need idempotency keys, as Temporal activities do. Each
  outcome is fenced by the claim's lease and fencing token, so a stale or
  duplicate worker cannot apply a second transition. `step()` stores an
  activity's result with the transition, so a retried handler gets the stored
  result instead of calling the activity again.
- **There is no replay history to outgrow.** History is an audit log, capped
  per Flow, and never replayed, so a long-running Flow does not get slower to
  resume. Requests are still bounded: 16 MB per native frame by default
  (`native_max_frame_bytes`), and `get()` returns payloads inline up to 64 KiB
  (`flow_payload_return_max_bytes`). The server keeps values above 64 KiB on
  disk rather than in memory, so Flows waiting with large payloads cost disk
  space, not RAM, and workers still get the whole payload (see
  [Large Payloads](#large-payloads)). Keep bulk data such as files and media in
  object storage and store a reference in a named value.
- **Workflows that are mostly code-shaped logic** (many sequential awaits,
  loops over awaits, deep conditional trees) fit Temporal's model better.
  Queue-shaped and multi-service state-machine workflows fit FerricFlow's.
  Porting one such workflow first, beside the existing ones, is the
  lowest-risk way to evaluate it.

## Testing Workflows

Test against a real single-node server instead of a mock: start one with
`npm run integration:up` (Docker), or with the `docker run` command above.

- **Drive workers yourself.** `worker().runOnce()` claims and runs one batch
  and returns. Call it until the Flow is terminal, as
  [examples/drive-workers.ts](examples/drive-workers.ts) does.
- **Pass activities in.** Define workflows in a function that takes the
  activities, as [examples/tenant-sync.ts](examples/tenant-sync.ts) does, and
  give tests fakes that record their calls.
- **Skip time without waiting.** A worker created with `nowMs` claims work as
  if that were the current time, so a one-hour timer fires immediately:

```ts
trial.state("started", () => transition("reminder_due", { runAtMs: Date.now() + 3_600_000 }));

await trial.worker({ states: ["started"] }).runOnce();
// Due in an hour: a worker at the real time finds nothing to claim.
await trial.worker({ nowMs: Date.now() + 3_600_001, states: ["reminder_due"] }).runOnce();
```

[tests/integration/live-examples.test.ts](tests/integration/live-examples.test.ts)
runs the fan-out and tenant-sync examples this way, against a live server, in CI.

## Low-Level Flow Commands

```ts
const flow = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388");

await flow.create("order-1", {
  type: "order",
  state: "created",
  payload: Buffer.from("order payload"),
  idempotent: true
});

const jobs = await flow.claimDue("order", {
  state: "created",
  worker: "worker-1",
  leaseMs: 30_000,
  limit: 10,
  payload: true
});

for (const job of jobs) {
  await flow.transition(job.id, {
    fromState: job.state,
    toState: "charged",
    leaseToken: job.leaseToken,
    fencingToken: job.fencingToken,
    partitionKey: job.partitionKey
  });
}
```

Flow attributes can be returned without hydrating each record and can be
updated atomically with the fenced state mutation:

```ts
const attributed = await flow.claimDue("order", {
  includeAttributes: true,
  jobOnly: true,
  state: "created",
  worker: "worker-1"
});

await flow.transition(attributed[0]!.id, {
  attributesDelete: ["temporary"],
  attributesMerge: { processor: "payments-v2" },
  fencingToken: attributed[0]!.fencingToken,
  fromState: "created",
  leaseToken: attributed[0]!.leaseToken,
  toState: "charged"
});
```

The low-level client also exposes the fused `startAndClaim`, `stepContinue`,
and `runStepsMany` operations, schedule administration, Flow statistics and
attribute queries, effects, approvals, circuits, budgets, and distributed
limits. History supports the complete server filter surface, including event,
time, and version bounds plus cold/consistent reads and payload hydration:

```ts
const events = await flow.history("order-1", {
  consistentProjection: true,
  fromVersion: 2,
  includeCold: true,
  payloadMaxBytes: 64_000,
  toVersion: 8,
  values: true
});

await flow.scheduleCreate("orders-every-five-minutes", {
  cron: "*/5 * * * *",
  kind: "cron",
  target: { state: "created", type: "order" },
  timezone: "UTC"
});
```

Overdue interval schedules use bounded `fire_once` catch-up. Recovery creates
one target, coalesces additional elapsed periods in constant time, and sets the
next run one full interval after recovery:

```ts
const schedule = await flow.scheduleCreate("billing-sweep", {
  catchupPolicy: "fire_once",
  everyMs: 60_000,
  kind: "interval",
  overlapPolicy: "queue_after_previous",
  target: { id_prefix: "billing-sweep", type: "billing" }
});
```

`ScheduleRecord` exposes the complete recurrence configuration through
`created_at_ms`, `every_ms`, `cron`, `timezone`, `overlap_policy`, and
`overlap_retry_ms`, in addition to `catchup_policy`, `coalesced_count`,
`last_coalesced_count`, `last_catchup_at_ms`, and `last_planning_error`, using
the server's canonical field names. Non-applicable recurrence fields are
`null`, not omitted. `scheduleFireDue()` returns
`ScheduleFireDueResult`, including the
batch `coalesced` total. Its `errors` entries correspond to claimed schedules;
`claim_error` separately reports a failure to request a later wave after
completed outcomes were preserved. Catch-up handles scheduler delay; overlap
policy separately handles a previous target that is still active. `fire_once` is the
default and only catch-up policy for intervals; other schedule kinds reject it.
The built-in server scheduler normally owns due execution. Call
`scheduleFireDue()` only for tests, administration, or a deployment that
deliberately disables the built-in runner and supplies a custom one.

Recurring targets reject a fixed `id`. Set `id_prefix` to choose their
generated prefix, or omit it to use the schedule ID. `ScheduleState` includes
the transient `"running"` state used while the server holds a due-execution
lease. Bounded catch-up is interval-only; overdue cron schedules advance one
matching occurrence per successful automatic fire.
When planning fails, `state` is `"failed"`, `end_reason` is
`"planning_failed"`, and `last_planning_error` contains the actionable error.
`scheduleDelete()` resolves to `undefined` only after an `OK` server reply.

FIFO Flow state policy is opt-in per state:

```ts
const policy = await flow.installPolicy("email", {
  states: {
    queued: { mode: "fifo" }
  }
});

// Direct writes deep-patch by default. Fence concurrent editors with generation CAS.
const updated = await flow.installPolicy("email", {
  expectedGeneration: policy.generation,
  maxActiveMs: 300_000
});

// Full replacement is explicit on the client API.
await flow.installPolicy("email", {
  expectedGeneration: updated.generation,
  replace: true,
  states: { queued: { mode: "fifo" } }
});

await flow.create("email-3", {
  partitionKey: "tenant-a:email",
  payload: Buffer.from("welcome"),
  state: "queued",
  type: "email"
});
```

FIFO states require a `partitionKey`; priority is for parallel states.
`Workflow.installPolicy()` defaults to full replacement because workflow declarations
describe a complete policy. Pass `replace: false` when a workflow install should patch.
FIFO ordering is enforced by the server per `(type, state, partitionKey)`; worker
concurrency remains available across different partitions.

### Forks

To rerun a step under new code without touching the run, fork it at one of its
history events (FerricStore 0.12.25+). Forks go to an isolated lane that only
claims naming the fork group and arm see; live claims of the type never do.

```ts
const fork = await flow.fork("page-1270", {
  toEvent: "1764885720000-42",
  group: "bench-lettering",
  arm: "b",
  count: 5,
  partitionKey: "realm-7"
});

const jobs = await flow.claimDue("comic_page", {
  worker: "bench-v42",
  state: "lettering",
  forkGroup: "bench-lettering",
  forkArm: "b"
});

const summary = await flow.forkGet("bench-lettering"); // counts and runs by arm
await flow.forkCancel("bench-lettering");
```

A fork's type is `<type>#fork:<group>:<arm>` and its partition is
`__flow_fork__:<group>`; claimed forks carry it, so complete and transition work
as usual.

## FerricStore KV And Data Structures

The same client exposes typed helpers for FerricStore's Redis-compatible store commands:

```ts
const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
  codec: new JsonCodec()
});

await client.kv.set("user:1", { name: "Ada" }, { px: 60_000 });
const user = await client.kv.get("user:1");

await client.hash.hset("user:1:profile", { email: "ada@example.com" });
await client.lists.lpush("jobs", { id: "job-1" });
await client.sets.sadd("seen-users", "user:1");
await client.zset.zadd("leaderboard", [{ score: 42, member: "user:1" }]);
await client.stream.xadd("events", "*", { type: "created", id: "user:1" });
await client.bloom.add("seen-filter", "user:1");
```

Large unambiguous scalar batches accept an array without spreading, for example
`client.kv.del(keys)` and `client.tdigest.add(key, values)`. Codec-backed APIs,
where an array may itself be one stored value, expose explicit methods such as
`lpushMany`, `saddMany`, `zremMany`, `maddMany`, and `queryMany`. These forms
avoid JavaScript's variadic-call limit and build the command in one linear pass;
the existing rest-argument forms retain their original meaning.

Available store helpers:

- `client.kv` — strings, key expiry, key management, scans.
- `client.hash` — hashes and Redis 7.4 hash-field TTL commands.
- `client.lists` — lists.
- `client.sets` — sets.
- `client.zset` — sorted sets.
- `client.stream` — streams and consumer groups.
- `client.bitmap` — bitmap commands.
- `client.hyperloglog` — HyperLogLog commands.
- `client.geo` — geospatial commands.
- `client.bloom`, `client.cuckoo`, `client.cms`, `client.topk`, `client.tdigest` — probabilistic data structures.

`JsonCodec` serializes ordinary FerricStore values as JSON; FerricStore does not expose RedisJSON `JSON.*` commands.

Transactions and raw subscription flows require an exclusive pinned connection
session, which the multiplexed native client does not currently expose. The SDK
rejects those commands before dispatch so a failed transaction cannot partially
apply mutations.

## Auto-Batching

The default client is latency-first: each SDK call sends its own native request.

For high-throughput services that issue many independent calls concurrently, enable SDK auto-batching:

```ts
const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
  autoBatch: {
    enabled: true,
    maxCommands: 512,
    maxDelayMs: 0
  }
});

await Promise.all([
  client.kv.set("a", "1"),
  client.kv.set("b", "2"),
  client.hash.hset("user:1", { email: "ada@example.com" })
]);
```

Auto-batching groups eligible concurrent commands into native `PIPELINE` frames and resolves each original promise independently. Across frames and individual-request fallbacks, same-key write dependencies retain invocation order, while read-only and disjoint-key work remains concurrent. Commands whose direct native representation uses a custom binary body are safely wrapped as typed `COMMAND_EXEC` pipeline items, preserving one pipeline request instead of issuing each command separately. Blocking/session and control commands such as `FLOW.CLAIM_DUE`, `BLPOP`, `XREAD`, `AUTH`, `PING`, `OPTIONS`, and `QUIT` bypass auto-batching. Explicit pipelines issue unsupported or connection-blocking items individually; blocking fallbacks and state-changing controls are sequenced with dependent data commands. Other fallbacks remain concurrent unless `client.pipeline(commands, { ordered: true })` is requested. Individual fallbacks continuously refill a bounded pool instead of starting every request at once; the default limit is 64 and `fallbackConcurrency` on the pipeline options can tune it per call. Native pipeline paths are unchanged. Reconnecting and topology executors reject connection-local mutations before dispatch, and an uncertain native pipeline is never replayed automatically.

Queue workers are latency-first by default. For high-throughput queue workers, use one profile flag:

```ts
await emails.worker({ profile: "throughput", concurrency: 32 }).run(async (job) => {
  await sendEmail(job.id);
});
```

The throughput profile uses compact claims, a larger batch ceiling, and concurrent completion batching. Per-job claim credit follows currently available `concurrency` (or its `workers` alias), capped by `batchSize`; explicit worker options override profile defaults.

## Examples

Runnable examples live in the `examples/` directory. Start a server, then run
one with [tsx](https://tsx.is):

```bash
FERRICSTORE_URL=ferric://127.0.0.1:6388 npx tsx examples/tenant-sync.ts
```

- [durable-queue.ts](examples/durable-queue.ts)
- [order-workflow.ts](examples/order-workflow.ts)
- [fanout.ts](examples/fanout.ts): fan-out to child Flows and fan-in of their results
- [large-payloads.ts](examples/large-payloads.ts): documents of about 500 KB through a queue and a workflow
- [tenant-sync.ts](examples/tenant-sync.ts): a Temporal workflow ported to FerricFlow
- [signals.ts](examples/signals.ts)
- [value-refs.ts](examples/value-refs.ts)
- [kv-store.ts](examples/kv-store.ts)
- [langgraph.ts](examples/langgraph.ts)
- [openai-agents-session.ts](examples/openai-agents-session.ts)

## Codecs

`RawCodec` is the default and works with `Buffer`, `Uint8Array`, and strings. Use `JsonCodec` for language-neutral structured payloads and results.

```ts
const flow = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
  codec: new JsonCodec()
});
```

## Design Notes

The SDK borrows a familiar TypeScript registration style from workflow libraries, but the model is FerricFlow’s explicit state machine:

- handlers are normal application code;
- workflow progress is stored as state transitions, not as a replayed execution stack;
- current state, owner, lease token, fencing token, retry data, history, values, and next claimable state are workflow data;
- the same Flow can be processed by services in different languages through FerricStore's native protocol.

See [docs/design.md](docs/design.md) for more detail.

## Development

```bash
npm install
npm run check
```

`npm run check` runs strict TypeScript, ESLint, Vitest, and the package build.

Use Docker Compose for local integration testing:

```bash
npm run integration:up
FERRICSTORE_INTEGRATION=1 npm run test:integration
npm run integration:down
```

Benchmark raw FQL and the record convenience layer against a live server. The default
comparison interleaves both paths and fails if either performs more than one `FLOW.QUERY`
or any `FLOW.GET` hydration per operation:

```bash
npm run build
npm run bench:flow-query -- --requests 500 --concurrency 2 --rows 100 --pretty
```

Generate API docs with:

```bash
npm run docs
```
