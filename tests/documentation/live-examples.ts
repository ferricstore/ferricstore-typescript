import { mkdtemp, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { format } from "node:util";
import { runInThisContext } from "node:vm";
import ts from "typescript";

import * as sdk from "../../src/index.js";
import type { DocumentationExample } from "./examples.js";

const { EmbeddedNode, FerricStoreClient, JsonCodec, NativeAdapter } = sdk;
type Client = sdk.FerricStoreClient;
type ConnectAdapter = (options?: sdk.NativeAdapterOptions) => Promise<sdk.NativeAdapter>;

const nodeRequire = createRequire(import.meta.url);

/**
 * Runs one example against an embedded ferricstore2 node of its own. What the example leaves
 * undeclared comes from the package or from the imaginary application below.
 */
export async function runExample(example: DocumentationExample): Promise<void> {
  await withNode({}, async (url, dataDir) => {
    const client = withLoudBatches(await FerricStoreClient.fromUrl(url, { codec: new JsonCodec() }));
    const workflows: sdk.Workflow[] = [];
    try {
      await run(example, {
        ...sdk,
        ...await application(client, example.code),
        // A node that the example starts itself gets a directory that is removed too.
        EmbeddedNode: { start: async () => await EmbeddedNode.start({ dataDir: join(dataDir, "own") }) },
        FerricStoreClient: connecting(client),
        NativeAdapter: adapterTo(async (options) => await NativeAdapter.fromUrl(url, options)),
        WorkflowClient: recording(workflows),
        console: quiet
      });
      if (!example.code.includes(".worker(") && !example.code.includes("new WorkflowWorker(")) {
        for (const workflow of workflows) await callHandlers(workflow, example.code);
      }
    } finally {
      await client.close();
    }
  });
}

/** Runs a whole program against an embedded ferricstore2 node of its own, and returns what it prints. */
export async function runProgram(program: DocumentationExample): Promise<string> {
  let printed = "";
  await withNode({ clientClock: program.code.includes("clientClock: true") }, async (url) => {
    printed = await runProgramWith(
      program,
      async (options) => await FerricStoreClient.fromUrl(url, options),
      async (options) => await NativeAdapter.fromUrl(url, options)
    );
  });
  return printed;
}

/** Runs a whole program and returns what it prints. The functions connect it, whatever address it names. */
export async function runProgramWith(
  program: DocumentationExample,
  connect: (options?: sdk.FerricStoreClientOptions) => Promise<Client>,
  connectAdapter?: ConnectAdapter
): Promise<string> {
  const lines: string[] = [];
  const stops: Promise<unknown>[] = [];
  const print = (...values: unknown[]): void => { lines.push(format(...values)); };
  await run(program, {
    ...sdk,
    FerricStoreClient: Object.assign(Object.create(FerricStoreClient) as typeof FerricStoreClient, {
      embedded: async ({ codec }: { codec?: sdk.Codec }) => await connect({ codec }),
      fromUrl: async (_url: string, options?: sdk.FerricStoreClientOptions) => await connect(options)
    }),
    NativeAdapter: adapterTo(connectAdapter),
    console: { error: print, log: print, warn: print },
    process: stoppingProcess(stops)
  });
  await Promise.all(stops);
  return lines.join("\n");
}

/** `NativeAdapter.fromUrl` as an example calls it. */
function adapterTo(connect?: ConnectAdapter): typeof NativeAdapter {
  return Object.assign(Object.create(NativeAdapter) as typeof NativeAdapter, {
    fromUrl: async (_url: string, options?: sdk.NativeAdapterOptions) => await connect?.(options)
  });
}

async function withNode(options: { clientClock?: boolean }, use: (url: string, dataDir: string) => Promise<void>): Promise<void> {
  const dataDir = await mkdtemp(join(tmpdir(), "ferricstore-example-"));
  const node = await EmbeddedNode.start({ ...options, dataDir });
  try {
    await use(node.url, dataDir);
  } finally {
    await node.stop();
    await rm(dataDir, { force: true, recursive: true });
  }
}

/** `fromUrl`, `fromUrls` and `embedded` as an example calls them, all leading to the running node. */
function connecting(client: Client): typeof FerricStoreClient {
  const connect = async (options: { codec?: sdk.Codec } = {}): Promise<Client> => await Promise.resolve(
    Object.create(client, {
      close: { value: async () => { await Promise.resolve(); } },
      codec: { value: options.codec ?? client.codec }
    }) as Client
  );
  return Object.assign(Object.create(FerricStoreClient) as typeof FerricStoreClient, {
    embedded: connect,
    fromUrl: async (_url: string, options?: { codec?: sdk.Codec }) => await connect(options),
    fromUrls: async (_urls: readonly string[], options?: { codec?: sdk.Codec }) => await connect(options)
  });
}

/**
 * A batch that decides each item on its own answers a refusal as an entry and throws nothing, and so
 * do the calls with two halves. An example that gets one is wrong, so here it throws.
 */
function withLoudBatches(client: Client): Client {
  const names = [
    "cancelMany", "completeMany", "createMany", "enqueueMany", "failMany", "releaseMany", "retryMany", "transitionMany"
  ] as const;
  for (const name of names) {
    const send = client[name].bind(client) as (...values: unknown[]) => Promise<unknown>;
    const value = async (...values: unknown[]): Promise<unknown> => {
      const answer = await send(...values);
      for (const entry of Array.isArray(answer) ? answer as unknown[] : []) {
        if (Array.isArray(entry) && String(entry[0]) === "error") throw new Error(`${name}: ${String(entry[1])}`);
      }
      return answer;
    };
    Object.defineProperty(client, name, { value });
  }
  for (const name of ["completeFlowsAndClaimFlows", "completeJobsAndClaimJobs"] as const) {
    const send = client[name].bind(client) as (...values: unknown[]) => Promise<{ claimError?: unknown; completionError?: unknown }>;
    const value = async (...values: unknown[]): Promise<unknown> => {
      const answer = await send(...values);
      const error = answer.completionError ?? answer.claimError;
      if (error != null) throw new Error(name, { cause: error });
      return answer;
    };
    Object.defineProperty(client, name, { value });
  }
  return client;
}

/** A workflow client whose workers do not hide errors, and that remembers its workflows. */
function recording(workflows: sdk.Workflow[]): typeof sdk.WorkflowClient {
  return class extends sdk.WorkflowClient {
    override workflow(options: sdk.WorkflowOptions): sdk.Workflow {
      const workflow = new LoudWorkflow(this.flow, options);
      workflows.push(workflow);
      return workflow;
    }
  };
}

class LoudWorkflow extends sdk.Workflow {
  override worker(options: Parameters<sdk.Workflow["worker"]>[0] = {}): sdk.WorkflowWorker {
    return super.worker({ exceptionPolicy: "raise", ...options });
  }

  override state(name: string, handler: sdk.WorkflowHandler, options: sdk.StateOptions = {}): this {
    return super.state(name, handler, { exceptionPolicy: "raise", ...options });
  }
}

class LoudQueue extends sdk.Queue {
  override worker(options: sdk.WorkerConfig = {}): sdk.QueueWorker {
    return super.worker({ exceptionPolicy: "raise", ...options });
  }
}

/** Runs the handlers of an example that shows them without a worker. */
async function callHandlers(workflow: sdk.Workflow, code: string): Promise<void> {
  const names = workflow.stateNames();
  if (names.length === 0) return;
  // A state that gives Flows out one at a time does so in each partition.
  const partitionKey = code.includes("fifo") ? "customer-42" : undefined;
  const children = new sdk.Queue(workflow.client, { type: "encode" });
  const states = names.includes(workflow.initialState) ? [workflow.initialState] : names;
  for (const state of states) {
    const id = `example-${state}`;
    if (code.includes("childResults") && !code.includes("waitForChildren(")) {
      const parent = await workflow.startAndClaim(id, { initialState: "split", worker: "worker-1" });
      await workflow.client.spawnChildren(id, [{ id: `${id}:480p`, type: "encode" }], {
        failure: state,
        fencingToken: parent.fencingToken,
        leaseToken: parent.leaseToken,
        partitionKey: parent.partitionKey,
        success: state,
        waitState: "waiting"
      });
    } else {
      await workflow.start(id, { partitionKey, payload: { amount: 1_999, sku: "book-7" }, state });
    }
  }
  const worker = workflow.worker({ partitionKey });
  for (let round = 0; round < 8; round += 1) {
    await children.worker({ concurrency: 4 }).runOnce(() => ({ url: "https://films.example.com/480p" }));
    await worker.runOnce();
  }
}

async function run(example: DocumentationExample, scope: Readonly<Record<string, unknown>>): Promise<void> {
  const javascript = ts.transpileModule(`${example.code}\nexport {};`, {
    compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2024 }
  }).outputText.replace("\"use strict\";", "");
  // The code sits in a function of its own, so it may declare a name that the scope has too.
  const names = Object.keys(scope);
  const program = runInThisContext(
    `(async (exports, require, ${names.join(", ")}) => { await (async () => {\n${javascript}\n})(); })`,
    { filename: `${example.file}:${example.line}` }
  ) as (...values: unknown[]) => Promise<void>;
  const required = (name: string): unknown => name.startsWith("@ferricstore/") ? scope : nodeRequire(name);
  await program({}, required, ...names.map((name) => scope[name]));
}

/** The data and the functions that the short examples take for granted. */
async function application(client: Client, code: string): Promise<Record<string, unknown>> {
  const has = (text: string | RegExp): boolean => typeof text === "string" ? code.includes(text) : text.test(code);
  const work = async (id: string, type: string, state = "queued"): Promise<sdk.ClaimedItem> => {
    await client.create(id, { payload: { amount: 1_999, orderId: "order-1001", sku: "book-7", to: "ada@example.com" }, state, type });
    const [claimed] = await client.claimJobs(type, { limit: 1, worker: "worker-1" });
    if (claimed == null) throw new Error(`the example's ${type} was not claimed`);
    return claimed;
  };

  // Flows of the examples exist, unless the example makes them itself.
  const waitsIn = /ifState: "([^"]+)"/u.exec(code)?.[1] ?? "queued";
  const makes = (id: string): boolean => ["create", "enqueue", "start", "startAndClaim"].some((call) => has(`${call}("${id}"`));
  const signalled = /client\.signal\("([^"]+)"/u.exec(code)?.[1] ?? "order-1001";
  if (signalled !== "order-1001" && !makes(signalled)) await client.create(signalled, { state: waitsIn, type: "order" });
  if (!makes("order-1001")) {
    await client.create("order-1001", { state: waitsIn, type: "order" });
    await client.create("order-1001", { partitionKey: "customer-42", type: "order" });
  }
  if (has("expectState: \"failed\"")) {
    const [order] = await client.claimJobs("order", { limit: 1, worker: "worker-1" });
    if (order != null) await client.fail(order.id, { ...order, error: "unknown address" });
  }
  if (has("\"parcel\"") && !has("\"parcel-1\"")) {
    await client.create("parcel-9", { partitionKey: "customer-42", state: has("on-hold") ? "on-hold" : "queued", type: "parcel" });
  }
  if (has(/claim\w*\("email"|\.run\w*\(/u)) {
    await client.enqueueMany(["email-8", "email-9"].map((id) => ({ id, payload: { to: "ada@example.com" } })), { type: "email" });
  }
  if (has(/claim\w*\("video"/u)) await client.enqueue("video-9", { type: "video" });
  if (has("summary-7")) await client.enqueue("summary-7", { type: "summary" });
  if (has("shorter-prompt") && !has("client.fork(")) {
    await client.enqueue("summary-6", { type: "summary" });
    const [created] = await client.history("summary-6") as [Buffer, unknown][];
    await client.fork("summary-6", { arm: "prompt-b", group: "shorter-prompt", toEvent: String(created?.[0]) });
  }

  const step = /fromState: "(?!running)([^"]+)"/u.exec(code)?.[1];
  const job = await work("job-1", "job", step);
  const film = await work("film-8", "film");
  const effect = /client\.effect(?:Confirm|Fail|Compensate)\(job\.id, "([^"]+)"/u.exec(code)?.[1];
  if (effect != null && !has("effectReserve(")) {
    await client.effectReserve(job.id, effect, "payment", { ...job, idempotencyKey: "charge-1", operationDigest: "sha256:1" });
  }
  if (has("refund-1001") && !has("approvalRequest(")) {
    await client.approvalRequest("refund-1001", { flowId: "order-1001", scope: "refunds" });
  }
  if (has(/budget(?:Commit|Release)\(/u)) {
    await client.budgetReserve("tokens:customer-42", 2_000, { limit: 1_000_000, reservationId: `${job.id}:summary`, windowMs: 86_400_000 });
  }
  if (has("limitSpend(")) await client.limitLease("openai-calls", { amount: 10, limit: 50, shardId: 3, ttlMs: 60_000 });
  for (const id of ["nightly-backup", "daily-report"]) {
    if (!has(`"${id}"`) || has("scheduleCreate(")) continue;
    await client.scheduleCreate(id, { cron: "0 2 * * *", target: { type: "backup" } });
    if (has("scheduleResume(") && !has("schedulePause(")) await client.schedulePause(id);
  }

  const nothing = async (): Promise<void> => { await Promise.resolve(); };
  const workflow = new LoudWorkflow(client, { initialState: "draw", type: "page" })
    .state("draw", () => sdk.complete())
    .state("encode", () => sdk.complete());
  return {
    chargeCard: async () => await Promise.resolve({ id: "ch_123" }),
    client,
    cluster: client,
    doneJobs: has("doneJobs") ? [await work("email-7", "email")] : [],
    emails: [{ id: "email-10", payload: { to: "ada@example.com" } }, { id: "email-11", payload: { to: "lin@example.com" } }],
    film,
    job,
    orders: [{ id: "order-2001" }, { id: "order-2002" }],
    process: stoppingProcess(),
    queue: new LoudQueue(client, { type: "email" }),
    refreshExchangeRates: nothing,
    remaining: has("remaining") ? [await work("email-6", "email")] : [],
    sendEmail: nothing,
    sendReceipt: nothing,
    webhook: { id: "evt-1" },
    workflow
  };
}

/** A program that runs until it is told to stop is told so after a moment. */
function stoppingProcess(stops: Promise<unknown>[] = []): { env: object; once(signal: string, stop: () => unknown): void } {
  return {
    env: {},
    once: (_signal, stop) => { stops.push(delay(250).then(stop)); }
  };
}

const quiet = { error: ignore, log: ignore, table: ignore, warn: ignore };

function ignore(): void {
  // Examples print what they found; a test run does not need it.
}
