# Security and temporary logins

Give each long-lived service its own permanent ACL user, and give short-lived or scaled-out workers
**temporary logins** (`ferricstore2 v0.2.17` or newer). A temporary login expires automatically, is
scoped to specific Flow types and partition prefixes, and can be revoked immediately without editing
permanent ACL definitions.

```ts run
import { FerricStoreClient, JsonCodec, QueueClient } from "@ferricstore/ferricstore";

const admin = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });

// Issue a short-lived worker login scoped to one tenant prefix and one Flow type.
const login = await admin.issueTemporaryLogin({
  ttlSeconds: 300,
  maxSeconds: 3_600,
  name: "mailer",
  types: ["email"],
  rules: ["~acme:*", "+@worker"]
});
console.log("can self-renew:", login.canSelfRenew);
console.log("redacted json:", JSON.parse(JSON.stringify(login)).password);

// Connect the worker with nativeOptions so the secret stays out of URLs and logs.
const workerClient = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
  codec: new JsonCodec(),
  nativeOptions: { username: login.username, password: login.password }
});

await admin.enqueue("welcome-1", { type: "email", partitionKey: "acme:1", payload: { to: "ada@example.com" } });
const result = await new QueueClient(workerClient)
  .queue("email")
  .worker({ partitionKey: "acme:1" })
  .runOnce(async () => "sent");
console.log("completed:", result.completed);

// Revoke when done (or let ttlSeconds expire on its own).
console.log("revoked:", await admin.revokeTemporaryLogins({ usernames: [login.username] }));

await workerClient.close();
await admin.close();
```

It prints:

```text
can self-renew: true
redacted json: [REDACTED]
completed: 1
revoked: 1
```

## Issuing, renewing, listing, and revoking

Permanent users with `+acl|issue` (or admins) can issue, renew, list, and revoke their own
temporary logins through any cluster member:

```ts
// Issue a temporary login scoped to two Flow types and one partition prefix.
const login = await client.issueTemporaryLogin({
  ttlSeconds: 600,
  maxSeconds: 3_600,
  name: "mailer",
  types: ["email", "sms"],
  rules: ["~acme:*", "+@worker"]
});

// List active temporary logins issued by this client (or `{ all: true }` / `{ issuedBy }` for admins).
const issued = await client.listTemporaryLogins();
console.log(issued.some((entry) => entry.username === login.username));

// Extend expiry before it runs out.
const renewed = await client.renewTemporaryLogin(login.username, 900);
console.log(renewed.expiresAtMs);

// Revoke one or more usernames, or `{ all: true }` / `{ all: true, issuedBy }`.
await client.revokeTemporaryLogins({ usernames: [login.username] });
```

- **`ttlSeconds`** is an integer from `1` to `604_800` (7 days).
- **`maxSeconds`** is optional (`ttlSeconds` to `604_800`). Setting `maxSeconds` enables automatic
  self-renewal by workers holding that login (`login.canSelfRenew === true`).
- **`types`** restricts the login to those Flow types; each entry is emitted as its own `TYPE <t>`
  clause.
- **Password redaction**: `TemporaryLogin.password` is directly readable when constructing client
  credentials, while `toString()`, `toJSON()`, `JSON.stringify()`, and Node's `util.inspect()`
  always redact it as `"[REDACTED]"`.

## Automatic zero-config worker self-renewal

When a `QueueWorker`, `WorkflowWorker`, or `FlowPushSubscription` runs on a client configured with a
non-`default` username, the SDK handles self-renewal automatically with zero extra code:

1. **Startup probe**: sends `ACL RENEW <username> TTL 604800` once.
   - If the login was issued with `maxSeconds`, background self-renewal activates.
   - Permanent users, logins without `maxSeconds`, or older servers (`<= v0.2.16`) silently disable
     self-renewal with zero errors and zero retries.
   - Transient failures (`BUSY`, `REROUTE`, `ERR flow store unavailable`, connection/timeout) retry
     with exponential backoff (`1s` to `30s`).
2. **Clock-skew-safe scheduling**: renewal timing never blindly trusts `Date.now()`. The SDK anchors
   server time to the monotonic clock (`performance.now()`) using server renewal fields, HTTP `Date`
   headers (with a 1 s safety margin), and millisecond-accurate Flow lease deadlines whenever the
   worker claims work, rescheduling sooner if skew is detected.
3. **Graceful drain at `maxExpiresAtMs`**: as soon as the server reports
   `expiresAtMs >= maxExpiresAtMs`, the worker stops claiming new Flows, lets in-flight Flows finish
   cleanly before the connection is cut, invokes `onLoginExpiring` once, and exits `run()` cleanly.

```ts
const worker = queue.worker({
  concurrency: 10,
  blockMs: 5_000,
  onLoginExpiring: (event) => {
    // event never contains the password.
    console.log("draining worker", event.username, event.reason, event.expiresAtMs);
  }
});
console.log(typeof worker.options.onLoginExpiring);
```

If an active temporary login is revoked or expires while a worker is running, the worker stops
renewing, drains cleanly, invokes `onLoginExpiring` with `reason: "revoked_or_expired"`, and
`ReconnectingExecutor` stops immediately on `WRONGPASS`/`NOAUTH` instead of spinning reconnect
retries.

## Cluster upgrades

Temporary logins require `ferricstore2 v0.2.17` or newer. In a multi-node cluster upgraded from an
older version, finalize the cluster format level with `CLUSTER.UPGRADE FINALIZE` before issuing
temporary logins.

## Next

- [Connections](connections.md)
- [Production](production.md)
- [Queues](queues.md)
- [Workflows](workflows.md)
