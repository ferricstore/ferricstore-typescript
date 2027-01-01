# Changelog

All notable changes to the FerricStore TypeScript SDK will be documented here.

The format is based on Keep a Changelog, and this project follows semver once it reaches `1.0`.

## [Unreleased]

## [0.27.0] - 2027-01-01

### Added

- **Preferred states (`ferricstore2` `v0.2.18+`, ADR-066):**
  - Added `preferStates` (`readonly string[]` or dynamic provider `PreferredStates`) to `claimDue()`,
    `claimJobs()`, `completeJobsAndClaimJobs()`, `openFlowPushSubscription()`, `QueueWorker`, and
    `WorkflowWorker`, sharing `preferWindowMs` (default 60,000 ms) with `preferPartitions`.
  - Encoded bit `0x40` (`COMPACT_CLAIM_STATE_PREFERENCE`) in compact `FLOW.CLAIM_DUE` (`0x0203`),
    `FLOW.COMPLETE_AND_CLAIM` (`0x025C`), and `FLOW.PUSH.SUBSCRIBE` (`0x025D`), plus `PREFER_STATES`
    in text/HTTP requests.
  - Enforced the `claim_state_preference` handshake capability locally so older servers fail fast
    with `"needs ferricstore2 0.2.18 or newer"` (never silently dropping `preferStates`), and
    rejected `preferStates` on `reclaim()`.
- **Worker heartbeat & opt-in worker pools (`ferricstore2` `v0.2.18+`, ADR-067):**
  - Added leader-routed `workerHeartbeat()` (`FLOW.WORKER_HEARTBEAT`, `0x0263`), `workerLeave()`
    (`FLOW.WORKER_LEAVE`, `0x0264`), and `listWorkers()` (`FLOW.WORKERS`, `0x0265`) on
    `FerricStoreClient`, gated on the `worker_heartbeat` handshake capability.
  - Added opt-in `workerPool` (`WorkerPoolOptions`) to `QueueWorker`, `WorkflowWorker`, and
    `OpenFlowPushOptions` (off by default — existing workers send zero heartbeat commands), with
    unique per-worker default pool member names, `ttlMs / 3` heartbeats, `settling`/`epoch`
    handling, automatic slicing to `min(16, floor(64 / max(1, preferStates.length)))`, non-fatal
    periodic heartbeat warnings, and drain-before-leave shutdown.
  - Added live push subscription preference swapping via `FlowPushSubscription.updatePreferences()`
    and automatic worker-pool rebalances: opens the replacement subscription with `0` initial
    credits and routes subsequent `grantCredits()` calls to it while keeping the previous
    subscription open in a bounded draining set (capped at 16 per `FlowPushSubscription`) until
    its remaining credits finish draining before unsubscribing (preventing leaked leased Flows;
    draining subscriptions may still deliver up to their remaining credits under the old
    preference).
  - Hardened push subscription failure handling: refused background pool swaps retry once per
    subsequent adopted heartbeat (with single-warning deduplication) without entering a spin loop,
    and timed-out or aborted `FLOW.PUSH.SUBSCRIBE` requests send a best-effort
    `FLOW.PUSH.UNSUBSCRIBE` on still-open connections to avoid leaking server subscription slots.
- **Finished Flow S3 archive (`ferricstore2` `v0.2.18+`, ADR-068):**
  - Added type-level `archive?: string | null` on `installPolicy()` (`FLOW.POLICY.SET`) and decoded
    `archive` on `FlowPolicySnapshot`.
  - Added `archiveStatus()` (`FLOW.ARCHIVE.STATUS`, `0x0266`, leader), `archiveGet()`
    (`FLOW.ARCHIVE.GET`, `0x0267`, any member), `archiveList()` (`FLOW.ARCHIVE.LIST`, `0x0268`, any
    member), `iterateArchiveList()` (deduplicating async generator continuing across empty cursor
    pages), `archiveRestore()` (`FLOW.ARCHIVE.RESTORE`, `0x0269`, leader), and `archiveErase()`
    (`FLOW.ARCHIVE.ERASE`, `0x026A`, leader, default 60,000 ms timeout, never auto-retried), all
    gated on the `flow_archive` handshake capability.
  - Added `ArchiveError` (`ArchiveErrorReason`) and classified `busy` as retryable `OverloadedError`.
  - Added [S3 Flow archive guide](docs/archive.md).

### Changed

- Updated `scripts/ensure-ferricstore2.sh` and CI integration test targets to `ferricstore2`
  `v0.2.18` while retaining `minimumServerVersion` `"0.2.17"`.

## [0.26.0] - 2026-12-31

### Added

- Temporary logins API on `FerricStoreClient` for `ferricstore2` `v0.2.17+`:
  `issueTemporaryLogin()` (`ACL ISSUE`), `renewTemporaryLogin()` (`ACL RENEW`),
  `revokeTemporaryLogins()` (`ACL REVOKE`), and `listTemporaryLogins()` (`ACL ISSUED`), along with
  the `TemporaryLogin` class (which redacts `password` as `"[REDACTED]"` in `toString()`,
  `toJSON()`, `JSON.stringify()`, and `util.inspect()`) and its TypeScript types. See
  [Security and temporary logins](docs/security.md).
- Automatic zero-config worker self-renewal for temporary logins: `QueueWorker`,
  `WorkflowWorker`, and `FlowPushSubscription` automatically probe `ACL RENEW` when connected with
  a non-`default` username, schedule clock-skew-safe background renewals anchored to the monotonic
  clock (calibrated from server renewal responses, HTTP `Date` headers, and Flow lease deadlines),
  drain gracefully when `maxExpiresAtMs` is reached or when a login is revoked or expires, and
  notify callers once via the new `onLoginExpiring` callback on `WorkerConfig` and
  `OpenFlowPushOptions`. `ReconnectingExecutor` also stops immediately on permanent authentication
  rejections (`WRONGPASS` / `NOAUTH`) instead of spinning reconnect retries.
- Optional `leaseExpiresAtMs` field on `ClaimedItem` and `FlowRecord` when reported by the server.

### Changed

- Migrated the SDK, CI, live integration test suites, and documentation exclusively to Rust
  `ferricstore2` (native protocol v1), raising `FERRICSTORE_MINIMUM_SERVER_VERSION` and
  `package.json#ferricstore.minimumServerVersion` to `"0.2.17"` and removing legacy Docker server
  test harnesses.
- Bumped overridden dev transitive dependencies (`tar` to `8.2.3`, `ws` to `8.23.4`) to resolve
  audit advisories.

## [0.25.0] - 2026-12-27

### Added

- `ferricstore-check`, a command that finds mistakes in workflow code before it runs: a state
  without a handler, a loop without an end, an outcome that is not returned. It also points at
  work that a second run of a handler would do twice: calls without an idempotency key, keys that
  change with each run, and SQL such as `x = x + 1`. It reads the code only, and needs no server:
  `npx --no -- ferricstore-check .`. See [Check a workflow](docs/check.md).

### Fixed

- Workers no longer treat non-retryable HTTP errors (`401`, `403`, `400`, `413`, local unsent
  limits) or `RequestNotSentError` (such as after `client.close()`) as transient server outages.
  Oversized HTTP payloads (`413` or `maxRequestBytes`) now fail the Flow cleanly like
  `RequestFrameTooLargeError` instead of looping.
- `LeaseRenewalGuard` now updates its active lease duration and reschedules its renewal interval
  whenever `ctx.step`, `ctx.advance`, or `ctx.flow.stepContinue` changes `leaseMs` (explicitly or
  by transitioning to a state with a configured `leaseMs`), including before `ctx.step`'s `run()`
  closure starts. Queued (not-yet-started) jobs are now dropped after a single definitive lost-lease
  refusal while active handlers still allow two consecutive refusals.
- `NativeAdapter` now holds a blocking command's waiting lane until the server's response actually
  arrives (or the connection closes), avoiding premature reuse after a client timeout, and reserves
  room for waiting lanes while capping `protocolLanes + maxWaitingLanes` within the server's
  advertised `max_lanes_per_connection`.
- `client.claimJobs()` no longer fabricates `job.runState = requestedState` when expired Flows from
  other states may be reclaimed (`reclaimExpired !== false`); it now requests `JOBS_COMPACT_STATE`
  by default unless `state` is set with `reclaimExpired: false`, and never stamps a synthetic
  `runState` when `reclaimExpired !== false`.
- `isUnstorable()` no longer misclassifies `fetch()` `TypeError`s, `AbortError`s, or arbitrary
  executor errors as unstorable outcomes that permanently fail healthy Flows, walks `.cause` for
  wrapped pre-send native/HTTP encoding and frame-size failures so workers fail bad outcomes cleanly
  instead of crashing, and `isNetworkError()` now walks `.cause` chains and recognizes `AbortError`
  and `TimeoutError`.
- `QueueCompletionBatcher.flush(true)` no longer drops a later non-transient completion error after
  an earlier transient server loss.
- Duplicate native protocol map-key tolerance (first-wins for FerricStore 0.12.26 governance
  refusals) is now scoped to non-OK error frames while normal `STATUS_OK` responses and
  `decodeValue()` strictly reject duplicate map keys again.
- `hydrateOmittedPayloads()` now ignores `FLOW.VALUE.MGET` entries with `omitted: true` instead of
  assigning the omission metadata object onto `record.payload`.
- `npx @ferricstore/ferricstore2` now falls back to `spawn` with `SIGTERM`/`SIGINT`/`SIGHUP`
  forwarding when `process.execve` is unavailable (such as on Node 20 LTS and Node 22 < 22.15) and
  reports executable/launch failures cleanly.
- `claimWithinLimit` now respects the `free` field on `GovernanceError` (`free === 0` skips doomed
  smaller claims; `0 < free < limit` claims `free` directly), and `GovernanceError` also recognizes
  `"Governance limit exceeded"` and `"ERR Governance credits exhausted for "` messages as
  `limit_exhausted`.

## [0.24.0] - 2026-12-26

### Added

- `GovernanceError`, with a `reason` and `retryAfterMs`, for refusals by budgets, limits, circuits,
  approvals and effects.
- `installPolicy` takes `maxRunning`, `historyMaxEvents` and `retentionTtlMs` for a state, and
  `historyMaxEvents` for the type. `Workflow.installPolicy` takes more rules for its `states`.
- `limitSpend` takes `ttlMs`.

### Fixed

- A workflow worker no longer calls the function of the wrong state after a crash. A claim for
  one state also brings Flows whose lease ran out in another one, and the worker called the
  function of the state it had asked for: an order whose worker died in `charge` could be
  shipped without a charge. It now calls the function of the state the Flow is in, and puts the
  Flow back when it does not do that state, or when that state claims other data. So a state that
  `step()` or `advance()` moves to needs a function.
- Workers go on after trouble that used to end them. A job that another worker took is counted in
  the new `lost` of the result, and after a lost connection the worker asks again until the server
  is back. Such trouble is told as a warning of the process, or to the new option `onWarning`. A
  worker still ends when the server refuses its password or rights, when it never reached the
  server, and with `exceptionPolicy: "raise"`.
- Workers renew a lease each third of its length, not at half of it, and ask again after a renewal
  that failed. One failed renewal used to stop the worker with `LeaseRenewalError`, which is no
  longer thrown and is deprecated.
- Jobs no longer run twice when the server refuses one job of a batch: the others keep their
  outcomes. Another refusal is thrown after the whole batch had its turn.
- A handler that returns something the codec cannot store ends its Flow as `failed` with a clear
  error. The work used to be done again and again.
- `ctx.flow.transition()`, `complete()`, `retry()`, `fail()` and `spawnChildren()` in a worker's
  handler no longer stop the worker, and `ctx.flow.stepContinue()` works without `fromState`.
- `blockMs` holds for workflow workers with several states: they wait for all of them in one claim.
  It was ignored. A worker whose claim has waited at the server asks again at once; it used to
  sleep up to five seconds first. `blockMs: 0` waits until there is work, as the comment said.
- Workers of a type with a running limit ask for fewer Flows when the limit is near, and wait when
  it is reached. They used to be refused for ever.
- The server's clock counts for single commands and claims. The SDK no longer sends this machine's
  time unless you set `nowMs`, so a wrong clock no longer delays new work or shortens leases.
- Commands that wait at the server (`blockMs`, `blpop`, `xread` with `block`, `fetchOrCompute`) no
  longer hold up other calls on the same connection. A claim with `blockMs: 0` does not wait, and no
  longer waits without a time limit for its answer.
- A client with a password can connect to a cluster of FerricStore 0.12.26 servers.
- Governance refusals of FerricStore 0.12.26 and older no longer end the connection.
- Fixed calls that always failed: `scheduleFire` with `fireAtMs`, `transitionMany` for Flows that
  wait and have no `leaseToken`, and `spawnChildren` with `wait: "none"` and without `failure`.
  `spawnChildren` says what is missing before anything is sent. `byParent`, `byRoot` and
  `byCorrelation` take `attributes` and `terminalOnly`.
- Values over 64 KiB come whole on ferricstore2, unless you give a `maxBytes`: from `step()` that was
  done before, `valueMGet()`, `childResults()`, and `ctx.value()` in a handler. They answered
  `{ value_size, value_omitted }` where the value belongs.
- `ctx.step`, `ctx.advance` and `ctx.flow.stepContinue` in a handler hold the Flow for the lease of
  the worker. They cut a longer lease to 30 seconds, so it could run out before the worker renewed
  it, and another worker did the same work again.
- `completeAndClaim` at a full running limit gives a `GovernanceError` with the reason
  `limit_exhausted` again, so workers wait for room instead of taking it for an unknown error.
- `JsonCodec` writes the keys of objects in order, so that a Flow made twice with the same payload
  is not refused because its keys came in another order.
- `npx @ferricstore/ferricstore2` runs the node, from ferricstore2 0.2.14 on:
  it failed with "could not determine executable to run", as only the platform
  packages named a command. The main package names it now, and they do not: with
  npm 10 their command went missing, because npm removed the one of the same name
  of each package it skipped for another platform.

### Documentation

- Every public class, method, option, type and error has a comment that says what it is for,
  with an example, in the editor and in the reference. `docs/` has guides for each topic, and
  the README is a short front page that leads to them. `npm run check` fails when a public item
  has no comment or an example does not compile.

## [0.23.0] - 2026-12-24

### Changed

- `FlowQueryError.message` now formats the server message alongside `code`,
  source `position` (`line`, `column`, `byte`), `detail`, and `hint` when
  present (with `FlowQueryError.serverMessage` preserving the raw server
  message and `formatFlowQueryErrorMessage()` exported as a helper), so stack
  traces and logged query errors are immediately actionable.
- Expanded FQL1 (`FLOW.QUERY`), `FLOW.HISTORY`, `FlowQueryError`, and embedded
  `ferricstore2` documentation in `README.md`, method JSDoc comments, and
  regenerated TypeDoc output.

### Fixed

- `client.query()` now validates query text before checking for a leading
  `EXPLAIN` prefix, rejecting `null`, `undefined`, and non-string inputs with a
  clean `TypeError("FLOW.QUERY query must be text")` instead of throwing a
  property-access error.

### Deprecated

- Deprecated legacy `FERRICSTORE.TELEMETRY` helpers `client.flowQuery()` and
  `client.flowHistory()` (legacy Elixir-only commands unsupported on
  `ferricstore2` and embedded nodes). Use `query()` (`FLOW.QUERY` / FQL1),
  `list()`, `search()`, `terminals()`, `failures()`, and `history()`
  (`FLOW.HISTORY`) instead.

## [0.22.0] - 2026-12-23

### Added

- Release (ferricstore2 0.2.11 or newer): `client.release(id, ...)` and
  `client.releaseMany(partitionKey, jobs, ...)` hand claimed Flows back with no
  attempt spent, due at once or at `runAtMs`, with an optional `reason` for the
  history. Queue and workflow handlers may return
  `release({ reason, runAtMs })`. `installPolicy(type, { maxReleases })` limits
  how often, and `FlowRecord.releases` counts them. Native opcodes 0x0261 and
  0x0262.
- `worker.drain({ timeoutMs, reason })` on queue and workflow workers: no more
  claims, waiting Flows released at once, running handlers may finish, and at
  the timeout the finished ones are completed and the rest released.
- `QueueWorkerResult.released` counts the Flows handlers handed back.
- Preferred partitions (ferricstore2 0.2.12 or newer): `preferPartitions` and
  `preferWindowMs` on `claimDue`, `claimJobs`, `reclaim` and
  `completeJobsAndClaimJobs`. A claim takes the due Flows of those partitions
  first, in the order given, and any other in its scope after them. Queue and
  workflow workers take a list or a function they call before each claim. The
  claim command of a push subscription takes `PREFER_PARTITIONS` and
  `PREFER_WINDOW_MS`.

### Fixed

- `QueueWorker.runBatchOnceForPartitionKeys` on a worker with its own
  `partitionKey` or `partitionKeys` claims the partitions it is given. It threw
  "partitionKey and partitionKeys are mutually exclusive".
- Pre-release hardening for worker drain, claim preferences, and compact wire
  encoding (#124):
  - Blocking worker claims (`blockMs: 0` or large `blockMs`) now bound poll
    slices against the drain signal so `drain()` wakes promptly while one-shot
    `runOnce()` and `runBatchOnce()` preserve their configured `blockMs` budget.
  - `QueueWorker.drain()` flushes pending and in-flight completion batches
    (including on drain timeout, surfacing batcher completion errors), and
    `WorkflowWorker` stops scanning remaining states and triggers best-effort
    release of rotated leases on drain timeout.
  - Dynamic `preferPartitions` callback errors no longer prevent completing
    already-finished jobs in `QueueCompletionBatcher`, invalid `preferWindowMs`
    values are rejected instead of encoding as the 60,000 ms default, and
    standalone preferred `FLOW.CLAIM_DUE` uses compact `0x91` /
    `flow_claim_jobs_v1` encoding on `ferricstore2` 0.2.12+ servers.

## [0.21.0] - 2026-12-11

### Changed

- `STARTUP` now negotiates `flow_claim_jobs_v1`, `flow_query_result_v1`,
  `flow_record_v1`, and `ok_list_v1` in `compact_response_codecs` (previously
  only `flow_query_result_v1`), enabling compact `FLOW.GET` (`0x84`),
  `FLOW.CLAIM_DUE` (`0x80`), and batch OK-list (`0x81`) replies on servers
  that select per-codec negotiation such as `ferricstore2`.

## [0.20.0] - 2026-12-10

### Added

- Push delivery (ferricstore2 0.2.2 or newer, which advertises
  `flow_push_batch_v1`): `NativeAdapter.openFlowPushSubscription({ claimCommand,
  initialCredits, maxBatch })` returns a `FlowPushSubscription`. The server
  claims for you and pushes at most as many Flows as you granted credits;
  read batches with `next(timeoutMs)` or `for await`, add credits with
  `grantCredits(n)` (no reply by default) and stop with `close()`, which ends
  a `for await` loop. `supportsFlowPushDelivery()` says whether the server
  can. Native opcodes 0x025D-0x0260.
- A fused pipeline of `FLOW.COMPLETE_MANY` then a compact `FLOW.CLAIM_DUE`
  goes out as one `FLOW.COMPLETE_AND_CLAIM` (0x025C) when the server
  advertises `flow_complete_and_claim_v1`, and as before otherwise.

### Changed

- The workflow that publishes the ferricstore2 binaries publishes
  `@ferricstore/ferricstore2` only once npm lists every platform package at
  the new version, in both its abbreviated and its full listing. It checks
  every 15 s for up to 20 minutes and fails, without publishing that package,
  past the deadline. In the first minutes after a release, an install could
  skip the platform package npm did not list yet and find no binary.

## [0.19.0] - 2026-12-05

### Added

- `EmbeddedNode` and `FerricStoreClient.embedded()` take `maxInFlightBytes`,
  the most request bytes an embedded node holds at once. Default 64 MiB (a
  server's is 256 MiB): a request counts until its change is durable, so past
  the limit a burst of big payloads waits in your process instead of being
  held twice. It is not a limit on one payload; a larger request goes alone.
  It sets the node's `--max-node-inbound-bytes`.

## [0.18.0] - 2026-12-05

### Added

- Flow forks (FerricStore 0.12.25+): `fork(id, { toEvent, group, arm, count, ... })`
  copies a Flow as it stood at a history event into isolated runs of a fork
  group's arm; `forkGet(group)` summarizes a group by arm and
  `forkCancel(group)` closes it. `claimDue` and `reclaim` take `forkGroup` and
  `forkArm` to claim one arm. Opcodes 0x0259-0x025B are in `COMMAND_OPCODES`.

## [0.17.2] - 2026-12-05

### Changed

- A request no longer fails with `OverloadedError` ("client write queue is
  full") when `nativeOptions.maxQueuedWriteBytes` (64 MiB) of earlier requests
  wait behind socket backpressure: it waits for room, in order, before it is
  encoded, within its timeout, so a burst of big payloads slows down instead of
  failing. A request that times out while waiting is a `RequestTimeoutError`
  with `requestDisposition: "unsent"`. The queue holds at most one request past
  the limit. `maxQueuedWriteBytes: 0` still rejects at once.

## [0.17.1] - 2026-12-04

### Fixed

- An embedded node outlived an application that crashed or was killed
  (`kill`, `kill -9`, a service manager's stop): it kept holding `dataDir`,
  and the application's next start timed out. The node now runs with its
  standard input a pipe from the application and stops once it closes, which
  the operating system does however the application ends (ferricstore2 0.1.1
  or newer). `EmbeddedNode.stop()` closes that pipe first, then falls back to
  SIGTERM and SIGKILL.

### Changed

- `embedded()` starts the node with `--client-clock false` by default: the
  node's clock decides due times and leases, as a server's does, instead of
  the `nowMs` commands carry. `clientClock: true` restores the old behaviour.

## [0.17.0] - 2026-12-04

### Added

- `FerricStoreClient.embedded({ dataDir })` runs a ferricstore2 node as a child
  process on a free local port and connects to it; `close()` stops the node,
  and so does the process exiting. `EmbeddedNode` starts and stops a node on
  its own. The binary comes from `@ferricstore/ferricstore2`, which installs
  the build for this platform, from `FERRICSTORE_BINARY`, or from
  `binaryPath`. The node serves the Flow API, not the key-value, stream,
  pub/sub or transaction commands.
- A workflow publishes the binaries of a ferricstore2 release to npm as
  `@ferricstore/ferricstore2` and one package per platform.

## [0.16.0] - 2026-12-04

### Fixed

- Queue workers and workflow handlers got `undefined` for a payload above
  64 KiB: a claim returns such payloads as a reference, and the SDK never read
  it. Claims (`claimDue`, `reclaim`, and the fused complete-and-claim) now
  read every omitted payload in one `FLOW.VALUE.MGET` per batch, so
  `job.payload` and `ctx.payload` are always the whole payload; a claim that
  sets `payloadMaxBytes` keeps its limit. `startAndClaim` gives back the
  payload its caller sent.

### Added

- `FlowRecord.payloadRef`, `payloadSize` and `payloadOmitted`: a read that
  leaves a payload out reports where it is and how big it is.
- [examples/large-payloads.ts](examples/large-payloads.ts) and a README
  section on large payloads.

### Changed

- `enqueueMany` items without a partition go to a single endpoint as `AUTO`
  requests of up to 1,000 items or 4 MiB of values, and the server gives each
  item its auto bucket, as before. It used to send one request per bucket
  (up to 256), each holding a few items: 100 items took about 84 requests.
  A client that routes by key (`fromUrls`, seeds or `haRouting`) still sends
  one request per bucket, straight to its owner. `CommandExecutor.routesByKey()`
  tells the two apart; `TopologyNativeAdapterPool` routes by key.

## [0.15.0] - 2026-11-09

### Added

- `waitForChildren(children, { waitState, success, failure })`, a workflow
  outcome that spawns a child group and parks the parent in one fenced
  command. Spawning with `ctx.flow.spawnChildren()` and then returning a
  transition raced with children that finished first.
  Fan-in needs FerricStore 0.11.19 or newer: older servers never make a
  parent claimable again after its group resolves.
- `client.childResults(parentId, options)` and `ctx.flow.childResults(groupId)`
  read a child group's summary and each child's status and decoded result or
  error, in one `FLOW.GET` and one `FLOW.VALUE.MGET`.
- `FlowRecord.result`: a terminal Flow's decoded result when the read returns
  it, as `get(id, { full: true })` does.
- `examples/tenant-sync.ts`, a Temporal workflow ported to FerricFlow, and
  README sections on fan-in, coming from Temporal, and testing workflows.
- Live integration tests that run the fan-out and tenant-sync examples.

### Changed

- Test against the immutable FerricStore OSS 0.12.19 image (from 0.12.18),
  and pin core routing parity and the pinned-core integration lane to core
  `8e019045e`. The 0.11.4 compatibility floor remains unchanged.

### Fixed

- `examples/fanout.ts` never created its children: it omitted the wait,
  success, and failure states the server requires, and the worker recorded
  the rejection as a retry.

## [0.14.1] - 2026-11-07

### Changed

- Test against the immutable FerricStore OSS 0.12.18 image (from 0.12.17).
  The 0.11.4 compatibility floor remains unchanged.

## [0.14.0] - 2026-11-01

### Added

- Routing and live coverage for the commands FerricStore 0.12.16 and 0.12.17
  added: ZUNION, ZINTER, ZDIFF and their STORE forms, ZINTERCARD, ZRANGESTORE,
  ZRANGEBYLEX, ZREVRANGEBYLEX, ZLEXCOUNT, ZREMRANGEBYRANK/SCORE/LEX, ZMPOP,
  BZPOPMIN, BZPOPMAX and BZMPOP, the stream group commands XPENDING, XCLAIM,
  XAUTOCLAIM and XSETID, and HMSET, TOUCH, TIME, LATENCY, LMPOP, LCS, SORT,
  SORT_RO, BITFIELD, BITFIELD_RO, HEXPIREAT, HPEXPIREAT, HPEXPIRETIME,
  BF.INSERT, CF.INSERT and CF.INSERTNX.

- `spublish(channel, message)`, `pubsubShardChannels(pattern?)` and
  `pubsubShardNumSub(...channels)` for FerricStore's sharded Pub/Sub. As with
  SUBSCRIBE, this multiplexed client does not subscribe: SSUBSCRIBE and
  SUNSUBSCRIBE are refused before they are sent.

- `clusterFeatures()` and `clusterFeaturesRaise(level)` for FerricStore 0.12.0
  cluster feature levels, and the `CLUSTER.FEATURES` (0x0311) and
  `CLUSTER.FEATURES.RAISE` (0x0312) entries in `COMMAND_OPCODES`. Servers
  before 0.12.0 do not have these commands.

### Changed

- Current-server integration and documentation pins move to the immutable
  FerricStore OSS 0.12.17 image (the `release-0.12.17` CI lane), so CI
  exercises SPUBLISH and the other commands it added. The 0.11.4
  compatibility lane is unchanged.
- Refresh locked verification dependencies to resolve the MCP client,
  brace-expansion, Markdown parser, and source-map security advisories.

## [0.13.5] - 2026-09-22

### Fixed

- Validate `FLOW.CLAIM_DUE` `BLOCK` and `BLOCK_MS` values as safe non-negative
  integer milliseconds through `4_294_967_295` before native or HTTP dispatch,
  including malformed fallback tails, and cap abortable worker polling to the
  same server range.

### Changed

- Validate the SDK release gates against FerricStore OSS `0.11.21`, pinned to
  immutable manifest `sha256:d297c91414ecf206671685d6e74efcec715e5f14a96c5cef09ac5d8c4664c74b`.

## [0.13.4] - 2026-09-20

### Changed

- Validate the SDK release gates against FerricStore OSS `0.11.20`, pinned to
  immutable manifest `sha256:aeec52c27c3afb6e462f659c16b75898d9e9fd6833c8830194f7252ef4916e4f`.

## [0.13.3] - 2026-09-19

### Fixed

- Request full records explicitly for record-mode Flow claims and reclaims,
  preserving selected values and metadata without changing compact worker claims.
- Encode rewind reasons with the configured codec and allow the supported
  `REASON` field through native command validation.
- Add unit and live-server coverage for policy roundtrips, complete claim
  records and durable rewind attribution.
- Serialize integration files sharing an ACL-mutating server so session
  invalidation cannot break unrelated concurrent tests.

## [0.13.2] - 2026-09-01

### Fixed

- Document waiting-workflow claim release and fresh-lease takeover alongside
  durable-step replay, provider idempotency, and the deprecated migration API.
- Keep the README, generated reference, package metadata, and exported SDK
  version aligned with the published patch release.

## [0.13.1] - 2026-09-01

### Fixed

- Treat HTTP response loss, HTTP 408, and unknown future native statuses as
  uncertain durable-mutation outcomes while classifying provably local HTTP
  validation and encoding failures as unsent.
- Preserve confirmed durable-step outcomes when internal continuation
  notifications fail, and make npm release retries verify immutable package
  integrity instead of attempting a duplicate publish.
- Reject whitespace-only and malformed-Unicode durable step names before lease
  validation or network I/O, and keep worker lease coordination out of the
  public `WorkflowContext` constructor.
- Refresh the locked LangGraph and TypeScript ESLint patch releases while
  preserving the Node.js 22 and TypeScript 6 compatibility floors.
- Report the package's current version through the exported
  `FERRICSTORE_SDK_VERSION` constant and generated API reference.

## [0.13.0] - 2026-08-31

### Added

- Add chainable `client.advance()` and durable `client.step()` APIs that infer
  workflow identity, lease, fencing token, and logical state from the claimed
  job, plus ergonomic `WorkflowContext` equivalents with safe refreshed-claim
  handoff.
- Add real worker recovery coverage for pre-commit interruption, external
  idempotency, committed-response loss, stale-worker fencing, and waiting
  workflow takeover over native TCP, TLS HTTP/1.1, and HTTP/2.

### Changed

- Deprecate `stepContinue()` as a low-level migration alias and fail closed on
  malformed journal references, missing committed values, incomplete claim
  responses, and uncertain commit outcomes.
- Return the same codec-normalized result on first execution and replay, drain
  unrelated claimed jobs before surfacing batch failures, and release finished
  handlers only with refreshed lease and fencing credentials.

## [0.12.2] - 2026-08-27

### Changed

- Update the ESLint toolchain while retaining the supported TypeScript 6 and
  Node.js 22 type definitions.
- Update the pinned GitHub Actions used for checkout, Node.js setup, CodeQL,
  and GitHub release creation.

## [0.12.1] - 2026-08-27

### Fixed

- Fence adapter state with native compare-and-swap commits, epoch-protected
  LangGraph threads, CAS tombstones, and append-only validated indexes so an
  expired writer cannot overwrite or hide newer data.
- Honor global LangGraph checkpoint namespace filters and preserve nested
  `invokeOptions` configuration, metadata, context, and intentional null input.
- Make OpenAI Agents transaction digests independent of the worker locale while
  continuing to accept receipts written by the original locale-ordered format.
- Validate the release tag against the package version and checked-out commit,
  include optional framework entry points in the generated API reference, and
  link to a rendered package-hosted reference.

## [0.12.0] - 2026-08-27

### Added

- Add a FerricStore-backed LangGraph.js checkpoint saver with pending writes,
  checkpoint history, namespaces, and configurable durability behavior.
- Add a LangGraph.js `BaseStore` for durable long-term memory and a
  `LangGraphFlow` bridge for running graph handlers through FerricFlow.
- Add an OpenAI Agents SDK `Session` with durable message history, atomic
  rewrites, and idempotent mutations.
- Publish the framework integrations from the existing package through the
  `@ferricstore/ferricstore/langgraph` and
  `@ferricstore/ferricstore/openai-agents` subpaths, with examples and usage
  documentation.

### Changed

- Share snapshot and durability logic across the agent persistence adapters,
  keep framework dependencies optional, and exercise the adapters in the
  isolated live-integration release gate.

## [0.11.11] - 2026-08-23

### Fixed

- Preserve exact positive and negative JSON integers outside JavaScript's safe
  integer range when decoding HTTP responses.
- Reject `FETCH_OR_COMPUTE*` commands locally over HTTP because their ownership
  lifecycle requires a persistent native session.
- Keep authenticated HTTP integration isolated from connection-affine ACL and
  session commands while exercising the complete compatible command surface.

### Changed

- Require the authenticated TLS HTTP suite in pull-request and publish gates,
  document its private-CA setup, keep temporary TLS material in an owner-only
  directory, and delete the CA key before the container starts.

## [0.11.10] - 2026-08-23

### Fixed

- Abort active and pool-queued HTTP work when the client closes, and retain
  correct deadlines above Node's single-timer limit.
- Queue HTTP/2 streams behind both client and peer concurrency limits, replace
  GOAWAY sessions without stale cleanup races, and disable server push.
- Enforce every declared native-only command locally, preserve binary command
  names, bound request encoding before large intermediate allocations, and
  harden response records and `Retry-After` metadata.
- Keep single-request blocking list and stream reads available over HTTP while
  reserving only connection-affine command families for native TCP.
- Extend HTTP deadlines by finite server-block intervals, disable the response
  deadline for zero-block requests, and cover `BZMPOP` and blocking sorted-set
  variants in the shared transport metadata.
- Keep `ASKING`, `PSYNC`, `REPLCONF`, and `SYNC` on native TCP because their
  cluster or replication state cannot be represented by stateless HTTP calls.

### Changed

- Validate the unchanged native wire protocol v1, native TCP command and Flow
  surfaces, and HTTP transport policy against the immutable multi-architecture
  FerricStore 0.11.10 release while retaining FerricStore 0.11.4 as the minimum
  compatible server.

## [0.11.9] - 2026-08-22

### Added

- Add stateless HTTP and HTTPS transports behind the existing command, Flow,
  and pipeline APIs while retaining native TCP as the default.
- Reuse HTTP/1.1 keep-alive connections and multiplexed HTTP/2 sessions with
  TLS authentication, retained redirect headers, bounded envelopes, and
  whole-request deadlines.

### Changed

- Encode typed Flow commands through transport-neutral native descriptors,
  reject connection-affine operations locally, and cover the exact 67-command
  Flow surface against FerricStore HTTP and OSS 0.11.9.
- Refresh compatible development dependencies while retaining the Node 22.22
  runtime floor, FerricStore 0.11.4 native compatibility floor, and native wire
  protocol v1.

## [0.11.8] - 2026-08-22

### Fixed

- Wait for native query capabilities, healthy shards, and ACL projection
  readiness across consecutive fresh connections before starting live tests.
- Treat the fail-closed ACL catalog reconciliation window after `ACL LOAD` as
  a bounded workflow transition without masking unrelated permission errors.

## [0.11.7] - 2026-08-22

### Changed

- Validate the unchanged native protocol v1 and FerricStore 0.11.4
  compatibility floor against FerricStore 0.11.8, including authenticated and
  isolated integration coverage.
- Keep the existing native TCP command, pipeline, topology, Pub/Sub, and Flow
  query behavior unchanged while FerricStore adds transport-neutral gateway
  support.

## [0.11.6] - 2026-08-19

### Changed

- Validate the unchanged native protocol v1 and FerricStore 0.11.4
  compatibility floor against FerricStore 0.11.6.
- Move live integration from GHCR to the immutable FerricStore 0.11.6 image on
  Quay.io.
- Refresh transitive development dependencies to resolve the `brace-expansion`
  and `nanoid` denial-of-service advisories enforced by the publish gate.

## [0.11.5] - 2026-08-03

### Changed

- Negotiate FerricStore 0.11.5's compact Stream producer capability and encode
  homogeneous `XADD key * field value...` pipelines with mode 34. Legacy
  servers, explicit IDs, trimming, `NOMKSTREAM`, malformed pairs, and
  unsupported values retain the generic pipeline path.
- Negotiate compact Pub/Sub mode 35 and encode homogeneous `PUBLISH` pipelines
  without typed command maps. Servers without the capability retain the generic
  pipeline path.
- Retain FerricStore 0.11.4 as the minimum server and native wire protocol v1.

## [0.11.4] - 2026-07-28

### Added

- Decode and validate the complete durable-schedule recurrence response,
  including creation time, interval period, cron expression, timezone, and
  overlap retry configuration.

### Changed

- Require FerricStore 0.11.4 while retaining native wire protocol v1.

## [0.5.2] - 2026-07-27

### Added

- Expose typed specialized-plan capabilities and the complete query-index
  service, field, lifecycle, validation, retirement, and statistics status.

### Changed

- Propagate the client timeout into the server-side query deadline for direct
  and pipelined native requests without adding another timer or payload copy.
- Reject oversized or malformed query parameters, non-canonical compact
  cursors, unsupported quality values, and inconsistent usage counters before
  exposing a result.
- Pin live integration and core parity to FerricStore 0.11.3 while retaining
  FerricStore 0.11.0 as the minimum compatible server and native wire v1.

## [0.5.1] - 2026-07-26

### Changed

- Validate the unchanged compact FQL1 query/result contract against
  FerricStore 0.11.2's fused index execution and corrected compact
  `EXPLAIN ANALYZE` response path.
- Pin live integration and core parity to FerricStore 0.11.2 while retaining
  FerricStore 0.11.0 as the minimum compatible server and native wire v1.

## [0.5.0] - 2026-07-26

### Changed

- Require FerricStore 0.11.0 while retaining native wire protocol v1 and the
  existing FQL1 query/result contracts.
- Reject missing, duplicate, oversized, invalid UTF-8, and malformed nullable
  query-index generation metadata before returning it to callers.

### Added

- Expose bounded `coveringFields` and opaque per-generation `format` codec
  identities from `queryIndexes()`, with live OSS catalog coverage.

## [0.4.1] - 2026-07-24

### Changed

- Require FerricStore 0.10.3 for result projections and the negotiated compact
  FQL1 result codec while retaining native wire protocol v1.
- Require the custom-payload frame flag for every negotiated compact response,
  and reject malformed Unicode scalar text before native encoding.

### Added

- Add source-aware `FlowProjection` selectors and `projectFlowQuery` for
  bounded sparse run/event results, plus a shared server/SDK codec golden corpus.

## [0.4.0] - 2026-07-23

### Added

- Typed `query`, `explain`, `explainAnalyze`, and `queryIndexes` APIs for the
  OSS FQL1 planner, including opaque pagination cursors, count results,
  actionable diagnostics, and exact unsigned 64-bit index metadata.
- Live pagination, count, explain/analyze, index-status, eventual-projection,
  convenience, and scoped query ACL integration coverage.

### Changed

- Require FerricStore 0.10.0 and negotiate the complete FQL request, result,
  explain, index-status, capability, shape, and schema contracts during HELLO.
- Pin live integration to the immutable FerricStore 0.10.2 release and exact
  OSS core parity commit while retaining 0.10.0 as the minimum server contract.
- Compile collection convenience methods to bounded, partition-scoped FQL and
  remove the superseded collection opcodes from the native command surface.
- Reject incompatible index-status contracts during HELLO and preserve the
  server's 64-byte metadata and normalized-state domains before query I/O.
- Reject collection shapes without a bounded server index and explicit empty
  index identifiers before transport, with locale-independent metadata order.
- Reject malformed Unicode query response text while retaining the existing
  64-byte quality-label response bound.
- Update vulnerable transitive development dependencies and enforce a
  high-severity `npm audit` gate in test and release workflows.

## [0.3.0] - 2026-07-19

### Added

- FerricStore 0.9.1 Flow policy generation CAS through `expectedGeneration`, explicit full replacement through `replace`, and typed `FlowPolicySnapshot` results from policy reads and writes.
- Dedicated `StalePolicyGenerationError` mapping and strict nonnegative safe-integer generation validation across the full `0..9_007_199_254_740_991` range.
- Live conformance coverage for HELLO policy fields, deep patch, replacement, successful and stale CAS, and FIFO concurrency across partitions.

### Changed

- Require FerricStore server 0.9.1 while retaining the native v1 magic, framing, headers, and opcode numbers.
- Send representable Flow policy reads and writes through their existing structured native opcodes instead of the generic command fallback.
- Keep direct policy updates as deep patches by default; workflow policy installation now defaults to full replacement.
- Never automatically replay CAS mutations after reconnect or reroute failures, including outcomes known to be unsent.

## [0.2.0] - 2026-07-18

### Added

- FerricStore 0.8 `max_active_ms` support across Flow creation, create-many, start-and-claim, child spawning, type policies, records, and timeout failure details, including `infinity` inputs.
- Strict `SET` support for `EXAT`, `PXAT`, and `KEEPTTL`, plus local same-slot validation for atomic `MSET` and `MSETNX`.
- Exported SDK, minimum-server (`0.8.0`), and native-protocol (`v1`) compatibility constants and package metadata.

### Changed

- Treat FerricStore 0.8 as a breaking beta contract while retaining the v1 native magic, headers, flags, and opcode table.
- Negotiate compact response opcode support and `max_response_bytes` from each connection's HELLO-shaped startup response; chunked replies are correlated by lane, opcode, and request id and bounded while assembling.
- Require three-field `FETCH_OR_COMPUTE` compute replies and ownership tokens on both completion commands.
- Use canonical `parent_flow_id` and `root_flow_id`, the 0.8 `FLOW.SIGNAL` `id`/`signal` schema, explicit Flow effect routing, and the decay-free `TOPK.RESERVE` grammar.
- Follow server `retryable`, `safe_to_retry`, and `retry_after_ms` metadata; uncertain sent mutations remain non-replayable.
- Keep unauthenticated outbound frames within 64 KiB until authentication succeeds and avoid constructing reserved Flow storage keys for client routing.

### Fixed

- Preserve unknown compact Flow record extensions, decode `max_active_ms` failures, and require lease plus fencing tokens on fenced mutations (fencing alone for cancel).
- Reassemble chunked compact `MGET` and `FLOW.VALUE.MGET` responses without intermediate payload copies and enforce negotiated aggregate response limits.

### Removed

- Removed tokenless fetch completion APIs, TopK decay, and `parent_id`/`root_id` compatibility aliases.

## [0.1.7] - 2026-07-15

### Added

- Automatic queue/workflow lease renewal with explicit disable and interval controls.
- Bounded native frame, response, container-depth, and container-item decoding.
- Native management-event callbacks, `GOAWAY` draining, and topology-change refresh subscriptions.
- Client-side native flow-control enforcement with bounded, fair per-lane waiting and dynamic `WINDOW_UPDATE` limits.
- Opt-in live deployment coverage for multi-node HA routing, TLS-only transports, and authenticated connections.
- Typed `maxActiveMs` support for Flow creation, batch creation, child spawning, type policies, and decoded records.
- Opt-in worker `includeErrorStack` diagnostics; persisted handler errors omit stack traces by default.
- Typed fused Flow step operations, schedule administration, Flow statistics and attribute queries, effects, approvals, governance, circuits, budgets, and distributed limits.
- Full `FLOW.HISTORY` event, time, version, worker, projection, values, and payload-size filters.
- Opt-in attribute-bearing compact claims and atomic attribute merge/delete options on fenced Flow mutations.
- `FlowBatchError` partial-progress details for chunked independent Flow operations.
- `ClaimHydrationError` lease and partial-record details when a legacy compact claim fallback read fails.
- `ConnectionClosedError.requestDisposition` for distinguishing definitely-unsent requests from operations that may have reached the server.
- Array-native overloads for large scalar batches and explicit `*Many` methods where an array can itself be a codec-backed value.
- Exact `FencingToken` (`number | bigint`) support across Flow records, claims, workflows, mutations, and compact batches.
- Configurable per-connection `maxPendingControlRequests` protection for correlated native control traffic.

### Changed

- Full-record multi-state claims now use one generic command response; compact tuple hydration remains only as a compatibility fallback.
- Legacy compact full-claim hydration uses bounded, ordered concurrency with a configurable client limit.
- Flow many-request limits are client-configurable and shared by producers, terminal mutations, and Queue/Workflow workers; oversized independent mutations chunk safely.
- Custom-binary commands are wrapped as `COMMAND_EXEC` items inside one native pipeline instead of being issued individually.
- `FLOW.CREATE`, `FLOW.VALUE.MGET`, and rich single-item Flow mutations use their typed native payloads, including named values, value references, state metadata, and lineage.
- Rich `FLOW.CREATE_MANY`, terminal-many, transition-many, `FLOW.GET`, `FLOW.VALUE.PUT`, and `FLOW.SPAWN_CHILDREN` calls use typed native payloads without dropping parent/item value options.
- `WorkflowContext.valueMany()` deduplicates references and hydrates all missing named values with one `FLOW.VALUE.MGET` request.
- Long-running per-job workers continuously refill acknowledged free slots by default, with configurable wave scheduling and refill coalescing; finite `runOnce` and batch APIs retain wave semantics.
- Continuous queue workers fuse batchable completions with same-route replacement claims by default, with an explicit client-side opt-out and lease-preserving error handling.
- Per-job workers cap claims to handler concurrency, honor `workers`, `concurrency`, `claimDrainBatches`, and workflow throughput settings, and stop renewal before terminal writes.
- Topology connections now use transport-aware endpoint identities and coalesce concurrent connection creation.
- Abortable blocking workers use bounded safe long polls, and finite server block durations extend rather than consume the transport response timeout.
- Auto-partitioned `enqueueMany` producers group in linear time, preserve result order, chunk batches at 1,000 items by default, and dispatch partitions with bounded configurable concurrency.
- Native connections honor STARTUP lane, lane-queue, pipeline-command, and outbound-frame limits; oversized pipelines are split into ordered byte-fitting chunks.
- Auto-batch boundaries and individual-request fallbacks preserve same-key write dependencies while retaining read-only and disjoint-key concurrency.
- Nonblocking fused Flow calls remain eligible for safe auto-batching, while blocking schedule polls always bypass shared batches.
- Flow history, schedule, query, effect, and governance helpers use their dedicated native opcodes.
- Custom topology host allowlists are normalized once at pool construction instead of once per routed request.
- Native request encoding preflights generic and custom-binary bodies, then writes directly into the final frame without intermediate full-body copies.
- Representable `FLOW.VALUE.MGET`, `FLOW.LIST`, `FLOW.CANCEL_MANY`, and `FLOW.TRANSITION_MANY` requests use the server's compact binary formats; rich or embedded shapes retain their typed/generic fallbacks.
- Tagged releases run the live FerricStore integration suite before npm publishing and GitHub release creation.
- Core routing and native wire-ABI parity now run in CI against a pinned FerricStore revision and fail instead of silently skipping when the checkout is unavailable.

### Fixed

- Default governance effect reads to the Flow auto-partition, fall back from unsupported compact request shapes to typed native bodies, and retain topology changes that arrive during an active refresh.
- Preserve multi-state claims, server reclaim defaults, custom-payload pipeline commands, binary routing keys, queue outcome value mutations, and chunked management events.
- Close failed heartbeats and explicit client shutdowns promptly, reject response correlation mismatches, and prevent topology pools from reconnecting after close.
- Wait for initial startup, authentication, and topology discovery before `fromUrl()` or `fromUrls()` resolves, while retaining reconnect support afterward.
- Preserve successful per-item results when auto-batching through an executor that only implements `executeCommand`.
- Start handling partial multi-state workflow claims before probing another state, so a later claim failure cannot discard already leased jobs.
- Normalize non-finite loop and delay controls, preserve exact signed 64-bit native integers as `bigint`, and reject unsafe number coercion.
- Distinguish missing lazy value references from stored values that decode to JSON `null`.
- Decode string-backed payloads and named Flow values through the configured codec instead of exposing their encoded representation.
- Surface per-item queue completion failures, force full claims when payloads or named values are requested, and validate value multi-get response shape and cardinality.
- Preserve exact bigint counter replies in typed increment helpers and reject unsafe coercion in number-only helpers.
- Fan out decomposable cross-shard multi-key operations by leader/lane, preserve pipeline order, and route Flow value writes by partition/owner even when user data resembles option tokens.
- Enforce worker concurrency when a server over-returns, cache missing values without caching caller defaults, and parse fragmented native frames with linear copying.
- Preserve exact int64 module counts and ranks, including bigint CMS/TopK increments, without changing safe-number replies.
- Reject malformed pipeline cardinality, Flow records and collections, array responses, and non-integer numeric replies instead of returning empty/default/`NaN` values.
- Append native response chunks in O(1) metadata time and perform only one final payload copy.
- Decode zero-width compact `MGET` values and flat-pair `KEY_INFO` replies correctly; classify structured native busy responses without misclassifying `BUSYGROUP` errors.
- Normalize bracketed IPv6 endpoints, enforce connect timeouts through TLS handshakes, and gracefully retire topology connections removed by refreshes.
- Reject malformed management, fetch, rate-limit, key-info, Flow, and many-result responses instead of silently coercing them.
- Refill advertised native request slots as soon as responses settle, honor reduced or zero windows, and bound local waiters with `maxQueuedRequests`.
- Reject positional multi-result replies whose cardinality differs from their MGET/hash/module/geo inputs.
- Pause and bound encoded writes after socket backpressure with `maxQueuedWriteBytes`, without adding a queue to healthy writes.
- Wait for in-flight auto-batches before explicit pipelines and shutdown, remove settled queue-completion promises correctly, and decode CAS replies without JavaScript truthiness.
- Chunk SDK timers beyond Node's maximum delay, preserving long request, connect, heartbeat, batching, sleep, and worker durations.
- Reject overlapping, incomplete, or internally inconsistent SHARDS topologies before replacing active routes.
- Send every client-split pipeline chunk before surfacing the first item error, and keep blocking/session commands out of `autoBatch: "all"`.
- Fail closed on malformed success, boolean, and key/value replies; expose `FERRICSTORE.METRICS` as its Prometheus text response.
- Preserve exact `SET` expiry semantics and fall back for invalid/conflicting option combinations instead of emitting a different direct payload.
- Accumulate sequential blocking durations for pipeline response deadlines, force-close half-open sockets, and derive TLS SNI only from DNS hosts.
- Keep multi-state `runOnce()` finite, validate text-only introspection replies, and expose only server-valid option sets on Flow administration helpers.
- Reject conflicting `GETEX`/`HGETEX` expiry modes before dispatch and model their mutual exclusivity in TypeScript.
- Preserve invalid `FLOW.SEARCH` boolean tokens for server-side validation instead of coercing them to `false` in the native fast path.
- Lock down reconnect semantics so uncertain in-flight operations surface without replay, while later requests can reconnect safely.
- Preserve completion-before-claim ordering when native pipelines are unavailable, map collected pipeline item errors to typed SDK errors, and cap worker Flow batches at the server's 1,000-item limit.
- Fall back safely for explicit control-command pipelines, keep control commands out of all-mode auto-batches, preserve opt-in ordering across topology route splits, and normalize non-finite completion depths.
- Reject transaction and subscription commands that require a pinned connection before native dispatch, preventing failed transaction pipelines from partially mutating data.
- Sequence state-changing control fallbacks, await every concurrently launched fallback or topology group before surfacing errors, and preserve arbitrary JavaScript rejection reasons.
- Treat zero partition claim credit as no work, validate workflow worker exception policies at construction, and cap every producer many-request at 1,000 items without splitting non-independent semantics.
- Validate Queue worker exception policies before claiming, preserve non-independent AUTO batch semantics, and report durable async completion successes through `QueueCompletionError` when a later write fails.
- Reject connection-local mutations on reconnecting and topology executors, and fail unsupported native `CLIENT TRACKING`/`CACHING` helpers before network dispatch.
- Enforce the configured Flow many limit across create, complete, transition, retry, fail, and cancel operations without changing single-request behavior below the limit.
- Preserve compact pipeline list values that begin with status-like data, keep connection-blocking commands out of native pipeline execution, and never replay an uncertain composite pipeline during reconnect.
- Recover topology refresh and route helpers after idle closes, and replace closed or draining cached topology adapters before reuse.
- Preserve arbitrary non-`Error` rejection reasons through command-only auto-batches and expose ordered fallback execution through `client.pipeline(commands, { ordered: true })`.
- Drain all required asynchronous queue completions before reporting a failure, including successes that appear later in the pending list.
- Reject partial per-item `createMany` metadata before dispatch, and isolate every connection-scoped command from all-mode auto-batches.
- Preserve every leased claim and successfully hydrated record when legacy compact-claim hydration fails; stop new auto-partition chunks after the first observed failure.
- Bound incomplete-frame fragment metadata while preserving complete-frame zero-copy decoding, and enforce compact GET framing plus nested Flow value-reference decode budgets.
- Reject keyless or multi-source `BITOP NOT` calls and invalid `CMS.MERGE` source/weight shapes before network dispatch.
- Await reconnect replacement cleanup during shutdown, recover read-only topology operations from wrapped idle closes, revalidate coalesced adapters before use, and drain blocking async completions in linear scans.
- Route Flow commands with the core SHA-256 partition tags and CRC32 auto-partition buckets, including command-specific claim selectors; VM-specific schedule ids remain on the control path.
- Drain replacement leases that arrive after worker shutdown begins, and preserve compact replacement leases alongside hydration failures.
- Batch Queue batch-handler completion/retry/fail outcomes with independent per-item validation instead of sequential fail-fast terminal writes.
- Bound stalled socket write tombstones, index chunk cleanup by request, prefer the last healthy topology refresh endpoint, and make concurrent shutdown callers join one close operation.
- Decode codec-backed composite hash, list, set, sorted-set, stream, and geo replies, including flat native stream entries and `SET GET`; add `TOPK.COUNT` parity.
- Separate direct connection, topology, and client-side HA native option types, rejecting options at layers where they would otherwise be ignored.
- Recognize worker control outcomes only when created by the SDK helpers, while keeping helper discriminants immutable at runtime.
- Preserve missing `MEMORY USAGE` replies as `null` instead of coercing them to zero.
- Route partitioned Flow commands from the shared protocol grammar, including named-value reads whose data resembles option tokens, without disabling compact claim payloads.
- Reject contradictory `SET`, `ZADD`, and `GEOADD` options before dispatch and model the same exclusions in TypeScript.
- Never reconnect-replay requests that entered a socket before `GOAWAY`, retirement, or connection failure; definitely-unsent queued and synchronously rejected writes remain safely retryable.
- Retry one explicitly safe routed command or fused pipeline after topology refresh, and include final response chunks in global assembly accounting without adding payload copies.
- Keep state-only compact Flow claims on the direct custom-response path and correlate each compact response with its requested tuple mode instead of guessing from mixed shapes.
- Reject unsafe overload retry hints and cap the complete server-hint, backoff, and jitter delay at the configured producer maximum.
- Reject sparse public argument arrays before dispatch, avoiding silent argument compaction while retaining linear bulk-command construction.
- Preserve fencing tokens beyond JavaScript's safe range as `bigint` without moving representable many-item mutations off compact native paths.

### Removed

- Remove the unsupported RedisJSON helper surface and routing metadata; `JsonCodec` remains available for ordinary value serialization.

### Security

- Give `endpointPolicy: "none"` strict seed-endpoint-only semantics instead of treating it as unrestricted.
- Reject mixed plaintext/TLS topology seed sets and derive learned-node transport strictly from the configured URL scheme.
- Keep URL-derived topology credentials scoped to their own seed connection even when reached through learned topology, reject conflicting duplicate seed credentials, and reuse one complete pair only for non-seed learned endpoints.
- Validate learned topology endpoints before every connection, including refresh fallbacks.
- Reject malformed or misspelled request-context authorization metadata instead of silently removing it from `COMMAND_EXEC`.
- Avoid prototype mutation when decoding or building maps with user/server-controlled keys.
- Bound incomplete chunk accumulation and reject oversized frame declarations before buffering their bodies.
- Bound incomplete response chunk counts, including zero-byte frames, per response and across the connection.
- Reject outbound request bodies that exceed the server-advertised native frame limit before writing them to the socket.
- Apply one cumulative allocation budget across nested and compact response values instead of resetting the item limit per child container.
- Avoid persisting local paths or secrets from handler stack traces unless explicitly requested.
- Pin privileged release actions to immutable commits and scope read, npm provenance, and GitHub release permissions to separate jobs.
- Pin every third-party action in test and security workflows to an immutable commit.

## [0.1.6] - 2026-07-08

### Added

- Flow state mode policy support for FerricStore `0.7.5`, including opt-in FIFO/PARALLEL state policy maps.
- Workflow state `mode` registration and policy installation for FIFO states.
- Invocation helper commands over the public native command contract.
- Native `COMMAND_EXEC` request-context payload support.

### Changed

- Updated local Docker guidance and integration compose image to FerricStore `0.7.5`.
- Workflow workers now apply exception policy only to handler execution; state mutation and SDK validation errors propagate.

## [0.1.5] - 2026-07-06

### Added

- Exported native command opcode table and direct native builders for current control-plane opcodes.
- `FLOW.SEARCH` client helper with attribute and state metadata filters.
- FerricStore management helpers for capabilities, ACL list alias, namespace, quota, and telemetry commands.
- Live integration guard comparing server `OPTIONS` opcodes to SDK constants.

### Changed

- Updated local Docker guidance and integration compose image to FerricStore `0.7.2`.

### Fixed

- Kept unpartitioned Flow reads on the topology control path while routing explicitly partitioned Flow commands to shards.
- Routed `BITOP`, `XREAD`/`XREADGROUP`, and `RENAME`/`RENAMENX` by their real key positions under topology routing.
- Restricted default learned endpoint trust to exact seed endpoints unless a host is explicitly added to `trustedHosts`.

## [0.1.4] - 2026-07-04

### Added

- Native adapter TCP keepalive options and default idle heartbeat pings, disableable with `heartbeatIntervalMs: 0`.
- Reconnecting executor for stale native connections, enabled by default from `FerricStoreClient.fromUrl()`.

### Fixed

- Reconnect and retry once when a native connection was already closed before a new command was sent.

## [0.1.3] - 2026-07-03

### Added

- CommonJS package export alongside the existing ESM export.
- Package export smoke test covering both `import()` and `require()`.

### Changed

- Lowered the Node.js support floor to Node.js 22.22.
- Expanded CI coverage to Node.js 22.22, 24, and 26.

## [0.1.0] - Unreleased

### Added

- Initial TypeScript SDK package.
- Low-level `FlowClient` for FerricFlow `FLOW.*` commands.
- Queue API for durable queue-shaped workloads.
- Workflow API for explicit state-machine workflows.
- Typed FerricStore KV/data-structure helpers.
- `RawCodec` and `JsonCodec`.
- Unit tests, examples, TypeDoc config, npm packaging, and CI workflows.
