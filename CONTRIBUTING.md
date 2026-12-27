# Contributing

Thanks for helping improve the FerricStore TypeScript SDK.

## Development Setup

Use Node.js 24 or newer.

```bash
npm install
npm run check
```

`npm run check` runs:

- strict TypeScript type checking;
- type-aware strict ESLint;
- Vitest unit tests;
- package build and declaration generation;
- TypeDoc generation.

## Local ferricstore2

For examples and integration testing against Rust `ferricstore2` (`v0.2.15`):

```bash
npm run test:integration:isolated
npm run test:integration:auth
npm run test:integration:http
```

Each runner resolves `ferricstore2` via `$FERRICSTORE_BINARY` or downloads and
SHA-256-verifies `ferricstore2 v0.2.15` automatically. To run against an already
running local node:

```bash
npx @ferricstore/ferricstore2 --data-dir ./flows --host 127.0.0.1 --port 6388 --client-clock true
npm run test:integration
```

The integration runner keeps test files serial because the shared native server
is deliberately reconfigured by the `ACL LOAD` coverage in `live.test.ts`,
which closes other active sessions. Unit tests remain file-parallel.

## Design Rules

- Keep the SDK thin over FerricStore RESP commands.
- Prefer explicit FerricFlow outcomes over hidden replay or instrumentation.
- Preserve the escape hatch: anything missing from typed helpers must still work through `client.command(...)`.
- Add tests for command shape when adding a typed wrapper.
- Keep examples runnable against local FerricStore.

## Pull Request Checklist

- Add or update tests.
- Update README/docs when changing public API.
- Run `npm run check`.
- Run `npm run test:integration` when changing live FerricStore command behavior.
- Run `npm run pack:dry-run` for packaging changes.
