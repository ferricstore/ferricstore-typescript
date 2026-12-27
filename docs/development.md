# Developing the SDK

For people who change this package: how to build it, test it, and make its documentation.
To use the package you need none of this.

```bash
npm install
npm run check
```

`npm run check` checks the types, runs ESLint and the unit tests, builds the package, tries
its exports, and makes the reference. It needs no server. Use Node.js 24.

## Tests against a server

All integration scripts target Rust `ferricstore2` (`v0.2.15`). If `FERRICSTORE_BINARY`
is unset, `scripts/ensure-ferricstore2.sh` downloads and SHA-256-verifies the matching
platform binary into your user cache directory automatically:

```bash
npm run test:integration:isolated
```

To use a local `ferricstore2` binary of your own (for example for the embedded node test):

```bash
FERRICSTORE_BINARY=/path/to/ferricstore2 npx vitest run tests/integration/live-embedded.test.ts
```

### Over HTTP

The calls that work over HTTP/1.1, through a real TLS connection and with users that have
different rights:

```bash
npm run test:integration:http
```

The script starts `ferricstore2` with TLS enabled, makes a certificate authority of its own,
checks that calls without a password and a forbidden `FLOW.CREATE` are refused, and gives
the tests `FERRICSTORE_USERNAME`, `FERRICSTORE_PASSWORD` and `FERRICSTORE_CA_FILE`. What
needs a native connection, such as subscriptions and clusters, is tested by the native jobs.

### Authenticated ACL integration

To run the authenticated native ACL and scoped query integration tests against a fresh
local `ferricstore2` instance:

```bash
npm run build
npm run test:integration:auth
```

### Clusters, TLS and passwords

These tests need servers that you have set up. Each part runs only when its address is given:

```bash
FERRICSTORE_HA_URLS=ferric://fs0:6388,ferric://fs1:6388 npm run test:integration:deployment

FERRICSTORE_TLS_URL=ferrics://fs0:6389 \
FERRICSTORE_TLS_CA_FILE=/path/to/ca.pem \
npm run test:integration:deployment

FERRICSTORE_AUTH_URL=ferric://app:secret@fs0:6388 \
npm run test:integration:deployment
```

- The cluster must have at least two servers that lead a part of the data.
- The server with passwords must ask for one from the default user too.
- `FERRICSTORE_TLS_PLAINTEXT_URL` also checks that a TLS server refuses connections without TLS.
- For a cluster with TLS or passwords: `FERRICSTORE_HA_TLS_CA_FILE`,
  `FERRICSTORE_HA_TLS_SERVERNAME`, `FERRICSTORE_HA_USERNAME` and `FERRICSTORE_HA_PASSWORD`.

## Speed

Compare a plain query with the methods that give records. The run fails when either of them
sends more than one request for a page:

```bash
npm run build
npm run bench:flow-query -- --requests 500 --concurrency 2 --rows 100 --pretty
```

## Documentation

The reference is made from the comments in `src/`:

```bash
npm run docs
```

It is stored in the repository, under `docs/api` and `docs/agent-api`. Add the new files to
git before `npm run check`, which compares them with git's index.

What the checks ask for:

- **Everything public has a comment.** TypeDoc fails when one is missing.
- **Every example compiles.** `tests/documentation-examples.test.ts` takes each `@example`,
  and each `ts` block of these guides, and checks its types against the package. An example
  may use the names in `tests/documentation/example-context.ts`, such as `client` and `job`,
  without declaring them.
- **Every example about Flows runs.** With a `ferricstore2` program at hand, each one runs on
  a node of its own:

  ```bash
  FERRICSTORE_BINARY=/path/to/ferricstore2 npx vitest run tests/integration/documentation-examples.test.ts
  ```

  A block that begins with ` ```ts run ` is a whole program. The `text` block after it is what
  the program must print.
- **Links lead somewhere.** Links between the guides are relative; links from the README are
  whole addresses, because npm shows it too.

A comment begins with what the thing does for its user, in plain words, and has an example that
shows why one would use it.

## Compared with the Python SDK

[Python SDK parity](python-parity.md) lists what the two have in common.
