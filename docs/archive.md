# S3 Flow archive

When a finished Flow reaches the end of its retention (`retentionTtlMs`), the node removes it.
On `ferricstore2 0.2.18` or newer started with an S3 archive (`--archive-url` and
`--archive-classes`), a type whose policy names an archive class has its finished Flows,
named values, and history packed into S3 before the node deletes them.

## Enable or clear archiving on a type

`archive` is a type-level policy option:

```ts
// Keep finished invoices in the "audit" archive class once retention ends.
await client.installPolicy("invoice", {
  archive: "audit",
  retentionTtlMs: 7 * 86_400_000
});

// Stop archiving future finished invoices (clear with null).
await client.installPolicy("invoice", { archive: null });
```

- `archive: undefined` (omitted) leaves the current archive class unchanged unless `replace: true`.
- `archive: null` clears the archive class (`ARCHIVE NONE` on the wire).
- `archive` applies to the Flow type only; state-level policies do not accept `archive`.
- `client.policyGet(type)` returns the active archive class on `snapshot.archive`.

## Check archive status

```ts
const status = await client.archiveStatus({ objects: true });
console.log(status.configured, status.classes.map((c) => `${c.archiveClass}: ${c.flows} flows`));
```

## Read an archived Flow

`client.get()` **never** falls back to S3, so live lookups stay fast. Call `client.archiveGet()`
when a Flow may have aged out of the node:

```ts
const archived = await client.archiveGet("invoice-7", {
  partitionKey: "acme",
  history: 50,
  maxBytes: 64 * 1024
});
if (archived != null) {
  console.log(archived.payload, archived.archive.archiveClass, archived.archive.pack);
}
```

- `archiveGet()` decodes `payload`, `result`, and `values` with the client's codec just like `get()`.
- Returns `null` **only** when the Flow is absent from the archive. Storage or read failures
  always throw (often `ArchiveError`) and are never converted to `null`.

## List archived Flows

Use `archiveList()` for single pages or `iterateArchiveList()` to walk every page automatically:

```ts
for await (const summary of client.iterateArchiveList("invoice", { partitionKey: "acme", limit: 100 })) {
  console.log(summary.id, summary.state, summary.finishedAtMs, summary.version);
}
```

`iterateArchiveList()` continues until `cursor === null` (including across empty pages returned
while scanning 64-pack chunks) and deduplicates repeated `(partitionKey, id, version)` entries.

## Restore a Flow back to the node

Restore brings a finished Flow, its history, and its values back onto the node so you can query
it or rewind it:

```ts
const restored = await client.archiveRestore("invoice-7", {
  partitionKey: "acme",
  retentionTtlMs: 86_400_000
});
console.log("restored from pack", restored.archive.pack);
```

- Throws `FlowAlreadyExistsError` if a Flow with the same id already exists on the node.
- Throws `FlowNotFoundError` if no matching run is found in the archive.
- Throws `ArchiveError` (`later_run_unreadable`, `later_run_deleted`, `reference_conflict`,
  `reference_unreadable`, `flow_too_large`) when the server cannot safely pick or materialize the
  run; pass `toMs` when selecting an earlier run.
- Throws retryable `OverloadedError` when the node is busy.

## Permanently erase a Flow

`archiveErase()` rewrites every S3 pack containing the Flow and deletes the old packs. **It cannot
be undone.**

```ts
const erased = await client.archiveErase("invoice-7", {
  partitionKey: "acme",
  timeoutMs: 90_000
});
console.log(erased.flows, erased.packs, erased.node);
```

- Defaults to a 60,000 ms request timeout.
- **Never silently retries** and never treats errors or timeouts as completed. If an erase throws
  `ArchiveError` (`reason: "erase_incomplete"`) or `RequestTimeoutError`, resolve the underlying
  issue and call `archiveErase()` again until it returns `{ flows: 0, packs: 0 }`.
- Check `erased.node`: `"finished"` means a copy is still on the node until retention ends;
  `"running"` means the Flow is active and will need erasing after it finishes.

## Next

- [History, rewind and forks](history.md)
- [Queries](queries.md)
- [Production](production.md)
