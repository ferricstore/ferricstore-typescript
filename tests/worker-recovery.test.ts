import http from "node:http";
import type { AddressInfo } from "node:net";
import { describe, expect, it, vi } from "vitest";
import {
  ConnectionClosedError,
  FerricStoreClient,
  FerricStoreError,
  GovernanceError,
  HTTPAdapter,
  HTTPTransportError,
  InvalidCommandError,
  JsonCodec,
  NativeAdapter,
  OverloadedError,
  QueueClient,
  ReconnectingExecutor,
  RequestNotSentError,
  StaleLeaseError,
  WorkflowClient,
  classifyServerError,
  complete,
  fail,
  transition,
  type Codec,
  type Queue,
  type WorkerConfig
} from "../src/index.js";
import { OPCODES, RequestFrameTooLargeError } from "../src/protocol.js";
import { limitIsFull, lostTheServer } from "../src/worker-recovery.js";
import { commandExecName, startCountingServer, v010Startup } from "./adapter-test-support.js";
import { ScriptedExecutor, argumentAfter, claimed, textAfter } from "./scripted-executor.js";

const OK = Buffer.from("OK");
const lost = (): StaleLeaseError => new StaleLeaseError("ERR stale flow lease");
const gone = (): ConnectionClosedError => new ConnectionClosedError("possibly_sent", { message: "connection closed" });
const full = (limit: number): GovernanceError => new GovernanceError("ERR running limit is exhausted", {
  raw: { code: "GOVERNANCE_LIMIT_EXCEEDED", limit }
});

function emails(executor: ScriptedExecutor): Queue {
  return new QueueClient(new FerricStoreClient(executor, { codec: new JsonCodec() })).queue("email");
}

function quietly(): { readonly options: WorkerConfig; readonly warnings: string[] } {
  const warnings: string[] = [];
  return { options: { onWarning: (message) => warnings.push(message) }, warnings };
}

async function pause(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

describe("the lease of a job", () => {
  it("is renewed each third of its length, also after a renewal that failed", async () => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[claimed("email-1")]],
      "FLOW.EXTEND_LEASE": [gone()]
    });

    const result = await emails(executor).worker({ leaseMs: 90 }).runOnce(async () => await pause(200));

    expect(executor.of("FLOW.EXTEND_LEASE").length).toBeGreaterThanOrEqual(3);
    expect(result).toMatchObject({ completed: 1, lost: 0 });
  });

  it("is given up when the server refused it twice", async () => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[claimed("email-1")]],
      "FLOW.COMPLETE_MANY": [[["error", "ERR stale flow lease"]]],
      "FLOW.EXTEND_LEASE": () => lost()
    });
    const { options, warnings } = quietly();

    const result = await emails(executor).worker({ ...options, leaseMs: 60 }).runOnce(async () => await pause(200));

    expect(executor.of("FLOW.EXTEND_LEASE")).toHaveLength(2);
    expect(result).toMatchObject({ claimed: 1, completed: 0, lost: 1 });
    expect(warnings).toEqual(["the worker no longer held a Flow when it was done with it"]);
  });

  it("drops a queued not-yet-started job after a single definitive lease refusal", async () => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[claimed("email-1"), claimed("email-2")]],
      "FLOW.EXTEND_LEASE": (args) => args[1] === "email-2" ? lost() : OK
    });
    const { options, warnings } = quietly();
    const handled: string[] = [];

    const result = await emails(executor).worker({
      ...options,
      batchSize: 2,
      concurrency: 1,
      leaseMs: 60
    }).runOnce(async (job) => {
      handled.push(job.id);
      if (job.id === "email-1") await pause(80);
    });

    expect(handled).toEqual(["email-1"]);
    expect(executor.of("FLOW.EXTEND_LEASE").filter((call) => call[1] === "email-2")).toHaveLength(1);
    expect(result).toMatchObject({ claimed: 2, completed: 1, lost: 1 });
    expect(warnings).toEqual(["the worker no longer held a Flow when it was done with it"]);
  });
});

describe("a batch of which the server refuses a part", () => {
  const three = [claimed("email-1"), claimed("email-2"), claimed("email-3")];

  it.each(["runOnce", "runBatchOnce"] as const)("keeps the others and counts the lost one in %s", async (run) => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [three],
      "FLOW.COMPLETE_MANY": [[OK, ["error", "ERR stale flow lease"], OK]]
    });
    const { options, warnings } = quietly();

    const result = await emails(executor).worker({ ...options, concurrency: 3 })[run](() => undefined);

    expect(result).toMatchObject({ claimed: 3, completed: 2, lost: 1 });
    expect(warnings).toHaveLength(1);
  });

  it("throws another refusal after all of the batch had its turn", async () => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [three],
      "FLOW.FAIL": [new InvalidCommandError("ERR no such option")]
    });

    await expect(emails(executor).worker({ concurrency: 3 }).runOnce((job) =>
      job.id === "email-1" ? fail({ error: "no" }) : undefined
    )).rejects.toThrow("no such option");

    expect(executor.of("FLOW.COMPLETE_MANY")[0]).toEqual(expect.arrayContaining(["email-2", "email-3"]));
  });
});

describe("what a handler returns", () => {
  it.each([
    ["a result", () => complete({ result: 1n })],
    ["a plain value", () => ({ amount: 1n })]
  ])("fails the job when %s cannot be stored", async (_what, handler) => {
    const executor = new ScriptedExecutor({ "FLOW.CLAIM_DUE": [[claimed("email-1")]] });

    const result = await emails(executor).worker().runOnce(handler);

    expect(result).toMatchObject({ claimed: 1, completed: 0, failed: 1, retried: 0 });
    expect(executor.names()).toEqual(["FLOW.CLAIM_DUE", "FLOW.FAIL"]);
    expect(textAfter(executor.calls[1], "ERROR")).toMatch(/what the handler returned cannot be stored: TypeError/u);
  });

  it("fails the job when a custom codec throws a plain Error while encoding", async () => {
    const customCodec: Codec = {
      encode(value) {
        if (value instanceof Date) throw new Error("dates are unsupported");
        return Buffer.from(JSON.stringify(value ?? null));
      },
      decode(bytes) {
        return bytes == null ? null : (JSON.parse(bytes.toString("utf8")) as unknown);
      }
    };
    const executor = new ScriptedExecutor({ "FLOW.CLAIM_DUE": [[claimed("email-1")]] });
    const queue = new QueueClient(new FerricStoreClient(executor, { codec: customCodec })).queue("email");

    const result = await queue.worker().runOnce(() => complete({ result: new Date(0) }));

    expect(result).toMatchObject({ claimed: 1, completed: 0, failed: 1 });
    expect(executor.names()).toEqual(["FLOW.CLAIM_DUE", "FLOW.FAIL"]);
    expect(textAfter(executor.calls[1], "ERROR")).toContain("dates are unsupported");
  });

  it.each([
    ["HTTP 413", new HTTPTransportError("Payload Too Large", { retryable: false, statusCode: 413 })],
    ["HTTP maxRequestBytes", new HTTPTransportError("HTTP command request exceeds maxRequestBytes", { requestDisposition: "unsent" })],
    ["native frame too large", new RequestFrameTooLargeError("native protocol request frame exceeded 1024 bytes")]
  ])("fails the job on oversized payload (%s)", async (_label, error) => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[claimed("email-1")]],
      "FLOW.COMPLETE": [error]
    });

    const result = await emails(executor).worker().runOnce(() => complete({ result: "huge" }));

    expect(result).toMatchObject({ claimed: 1, completed: 0, failed: 1 });
    expect(executor.names()).toEqual(["FLOW.CLAIM_DUE", "FLOW.COMPLETE", "FLOW.FAIL"]);
    expect(textAfter(executor.calls[2], "ERROR")).toContain("what the handler returned cannot be stored");
  });

  it.each([
    [
      "fetch TypeError with ECONNREFUSED cause",
      new TypeError("fetch failed", {
        cause: Object.assign(new Error("connect ECONNREFUSED"), { code: "ECONNREFUSED", syscall: "connect" })
      })
    ],
    [
      "AbortError",
      new DOMException("The operation was aborted", "AbortError")
    ],
    [
      "custom executor socket error",
      new Error("socket closed")
    ]
  ])("does not permanently fail a healthy Flow on %s during settlement", async (_label, error) => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[claimed("email-1")]],
      "FLOW.COMPLETE": [error]
    });

    await expect(emails(executor).worker().runOnce(() => complete({ result: "ok" }))).rejects.toBe(error);
    expect(executor.names()).toEqual(["FLOW.CLAIM_DUE", "FLOW.COMPLETE"]);
  });

  it("treats fetch TypeError with ECONNREFUSED cause and AbortError as transient server loss", () => {
    const fetchFailed = new TypeError("fetch failed", {
      cause: Object.assign(new Error("connect ECONNREFUSED"), { code: "ECONNREFUSED", syscall: "connect" })
    });
    const aborted = new DOMException("The operation was aborted", "AbortError");
    const timedOut = new DOMException("The operation timed out", "TimeoutError");

    expect(lostTheServer(fetchFailed)).toBe(true);
    expect(lostTheServer(aborted)).toBe(true);
    expect(lostTheServer(timedOut)).toBe(true);
    expect(lostTheServer(new HTTPTransportError("Unauthorized", { retryable: false, statusCode: 401 }))).toBe(false);
    expect(lostTheServer(new HTTPTransportError("Forbidden", { retryable: false, statusCode: 403 }))).toBe(false);
    expect(lostTheServer(new HTTPTransportError("Bad Request", { retryable: false, statusCode: 400 }))).toBe(false);
    expect(lostTheServer(new HTTPTransportError("Payload Too Large", { retryable: false, statusCode: 413 }))).toBe(false);
    expect(lostTheServer(new HTTPTransportError("Service Unavailable", { retryable: true, statusCode: 503 }))).toBe(true);
    expect(lostTheServer(new HTTPTransportError("Too Many Requests", { statusCode: 429 }))).toBe(true);
    expect(lostTheServer(new HTTPTransportError("HTTP transport is closed", { requestDisposition: "unsent" }))).toBe(false);
    expect(lostTheServer(new HTTPTransportError("HTTP transport is closed", { requestDisposition: "possibly_sent", retryable: false }))).toBe(false);
    expect(lostTheServer(new RequestNotSentError("FerricStore client is closed"))).toBe(false);
    expect(lostTheServer(new RequestNotSentError("FerricStore client is closed", { cause: aborted }))).toBe(false);
  });
});

describe("a worker that runs until it is stopped", () => {
  it.each(["continuous", "wave"] as const)("goes on after it lost the server (%s)", async (refillStrategy) => {
    const stop = new AbortController();
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[claimed("email-1")], gone(), new OverloadedError("ERR overloaded"), [claimed("email-2")]]
    });
    const { options, warnings } = quietly();
    const seen: string[] = [];

    await emails(executor).worker({ ...options, idleSleepMs: 1, refillStrategy, signal: stop.signal }).run((job) => {
      seen.push(job.id);
      if (seen.length === 2) stop.abort();
    });

    expect(seen).toEqual(["email-1", "email-2"]);
    expect(warnings).toEqual([
      "the worker lost the server and asks again in 100 ms",
      "the worker lost the server and asks again in 200 ms"
    ]);
  });

  it("ends when it never reached the server", async () => {
    const executor = new ScriptedExecutor({ "FLOW.CLAIM_DUE": () => gone() });

    await expect(emails(executor).worker().run(() => undefined)).rejects.toThrow("connection closed");
    expect(executor.calls).toHaveLength(1);
  });

  it("ends when the server refuses it", async () => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[claimed("email-1")], new FerricStoreError("NOPERM no permissions")]
    });

    await expect(emails(executor).worker({ idleSleepMs: 1 }).run(() => undefined)).rejects.toThrow("NOPERM");
  });

  it.each([
    [401, "Unauthorized"],
    [403, "Forbidden"]
  ])("exits instead of looping on non-retryable HTTP %d", async (statusCode, text) => {
    const error = new HTTPTransportError(text, { retryable: false, statusCode });
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[claimed("email-1")], error]
    });
    const { options, warnings } = quietly();

    await expect(
      emails(executor).worker({ ...options, idleSleepMs: 1 }).run(() => undefined)
    ).rejects.toBe(error);

    expect(executor.of("FLOW.CLAIM_DUE")).toHaveLength(2);
    expect(warnings).toEqual([]);
  });

  it("exits promptly when client.close() is called during worker.run()", async () => {
    const inner = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[claimed("email-1")], []]
    });
    const reconnecting = new ReconnectingExecutor(async () => inner);
    const client = new FerricStoreClient(reconnecting, { codec: new JsonCodec() });
    const queue = new QueueClient(client).queue("email");
    const { options, warnings } = quietly();

    await expect(queue.worker({ ...options, idleSleepMs: 1 }).run(async () => {
      await client.close();
    })).rejects.toBeInstanceOf(RequestNotSentError);

    expect(warnings).toEqual([]);
  });

  it("goes on when a job was lost", async () => {
    const stop = new AbortController();
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[claimed("email-1")], [claimed("email-2")]],
      "FLOW.RETRY": [lost()]
    });
    const { options, warnings } = quietly();
    const seen: string[] = [];

    await emails(executor).worker({ ...options, idleSleepMs: 1, signal: stop.signal }).run((job) => {
      seen.push(job.id);
      if (job.id === "email-1") throw new Error("mail server is down");
      stop.abort();
    });

    expect(seen).toEqual(["email-1", "email-2"]);
    expect(warnings).toHaveLength(1);
  });

  it("asks again at once when an empty claim has waited at the server", async () => {
    const stop = new AbortController();
    const waiting = new ScriptedExecutor({});
    const executor = {
      async executeCommand(...args: Parameters<ScriptedExecutor["executeCommand"]>): Promise<unknown> {
        if (args[0] === "FLOW.CLAIM_DUE") await pause(Number(argumentAfter(args, "BLOCK")));
        return await waiting.executeCommand(...args);
      }
    };
    const queue = new QueueClient(new FerricStoreClient(executor)).queue("email");

    const running = queue.worker({ blockMs: 20, idleSleepMs: 60_000, signal: stop.signal }).run(() => undefined);
    await vi.waitFor(() => { expect(waiting.calls.length).toBeGreaterThanOrEqual(3); });
    stop.abort();
    await running;
  });
});

describe("a type with a running limit", () => {
  it("gets smaller claims when the limit is near", async () => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [full(4), full(4), [claimed("email-1")]]
    });

    const result = await emails(executor).worker({ batchSize: 10, concurrency: 10 }).runOnce(() => undefined);

    expect(executor.of("FLOW.CLAIM_DUE").map((call) => argumentAfter(call, "LIMIT"))).toEqual([10, 4, 1]);
    expect(result).toMatchObject({ claimed: 1, completed: 1 });
  });

  it("gets nothing when the limit is reached", async () => {
    const executor = new ScriptedExecutor({ "FLOW.CLAIM_DUE": () => full(4) });

    await expect(emails(executor).worker().runOnce(() => undefined)).resolves.toMatchObject({ claimed: 0 });
  });

  it("skips doomed smaller claims when GovernanceError reports free === 0", async () => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [
        new GovernanceError("ERR running limit is exhausted", {
          raw: { code: "GOVERNANCE_LIMIT_EXCEEDED", free: 0, limit: 4 }
        })
      ]
    });

    await expect(emails(executor).worker({ batchSize: 10, concurrency: 10 }).runOnce(() => undefined))
      .resolves.toMatchObject({ claimed: 0 });
    expect(executor.of("FLOW.CLAIM_DUE").map((call) => argumentAfter(call, "LIMIT"))).toEqual([10]);
  });

  it("tries free directly when GovernanceError reports 0 < free < limit", async () => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [
        new GovernanceError("ERR running limit is exhausted", {
          raw: { code: "GOVERNANCE_LIMIT_EXCEEDED", free: 2, limit: 4 }
        }),
        [claimed("email-1"), claimed("email-2")]
      ]
    });

    const result = await emails(executor).worker({ batchSize: 10, concurrency: 10 }).runOnce(() => undefined);

    expect(executor.of("FLOW.CLAIM_DUE").map((call) => argumentAfter(call, "LIMIT"))).toEqual([10, 2]);
    expect(result).toMatchObject({ claimed: 2, completed: 2 });
  });

  it.each([
    "Governance credits exhausted for flow-running:mail/queued",
    "ERR Governance credits exhausted for flow-running:mail/queued",
    "Governance limit exceeded for flow-running:mail/queued",
    "ERR Governance limit exceeded"
  ])("classifies %s as limit_exhausted", (message) => {
    const error = classifyServerError(message);

    expect(error).toBeInstanceOf(GovernanceError);
    expect((error as GovernanceError).reason).toBe("limit_exhausted");
    expect(limitIsFull(error)).toBe(true);
  });
});

describe("a workflow worker", () => {
  const order = (id: string, state: string): Map<string, unknown> => claimed(id, { run_state: state, type: "order" });

  function orders(executor: ScriptedExecutor) {
    return new WorkflowClient(new FerricStoreClient(executor, { codec: new JsonCodec() })).workflow({ type: "order" });
  }

  it("goes on when the handler moved the Flow itself", async () => {
    const executor = new ScriptedExecutor({ "FLOW.CLAIM_DUE": [[order("order-1", "queued"), order("order-2", "queued")]] });
    const workflow = orders(executor);
    workflow.state("queued", async (ctx) => {
      if (ctx.id === "order-1") await ctx.flow.transition("ship");
      return complete();
    });

    const result = await workflow.worker({ concurrency: 2 }).runOnce();

    expect(result).toMatchObject({ applied: 2, claimed: 2, lost: 0 });
    expect(executor.names().sort()).toEqual(["FLOW.CLAIM_DUE", "FLOW.COMPLETE", "FLOW.TRANSITION"]);
  });

  it.each([
    ["retry", "FLOW.RETRY"],
    ["fail", "FLOW.FAIL"],
    ["complete", "FLOW.COMPLETE"]
  ] as const)("goes on after ctx.flow.%s()", async (method, command) => {
    const executor = new ScriptedExecutor({ "FLOW.CLAIM_DUE": [[order("order-1", "queued")]] });
    const workflow = orders(executor);
    workflow.state("queued", async (ctx) => {
      await ctx.flow[method]();
    });

    await expect(workflow.worker().runOnce()).resolves.toMatchObject({ applied: 1, claimed: 1 });
    expect(executor.names()).toEqual(["FLOW.CLAIM_DUE", command]);
  });

  it("counts a lost Flow and finishes the others", async () => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[order("order-1", "queued"), order("order-2", "queued")]],
      "FLOW.TRANSITION": [lost()]
    });
    const { options, warnings } = quietly();
    const workflow = orders(executor);
    workflow.state("queued", () => transition("ship"));

    await expect(workflow.worker(options).runOnce()).resolves.toMatchObject({ applied: 1, claimed: 2, lost: 1 });
    expect(warnings).toHaveLength(1);
  });

  it("fails a Flow whose result cannot be stored", async () => {
    const executor = new ScriptedExecutor({ "FLOW.CLAIM_DUE": [[order("order-1", "queued")]] });
    const workflow = orders(executor);
    workflow.state("queued", () => complete({ result: 1n }));

    await workflow.worker().runOnce();

    expect(executor.names()).toEqual(["FLOW.CLAIM_DUE", "FLOW.FAIL"]);
    expect(textAfter(executor.calls[1], "ERROR")).toContain("what the handler returned cannot be stored");
  });

  it("fails a Flow on HTTP 413 instead of infinite-looping", async () => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[order("order-1", "queued")]],
      "FLOW.COMPLETE": [new HTTPTransportError("Payload Too Large", { retryable: false, statusCode: 413 })]
    });
    const workflow = orders(executor);
    workflow.state("queued", () => complete({ result: "oversized" }));

    await expect(workflow.worker().runOnce()).resolves.toMatchObject({ applied: 1, claimed: 1, lost: 0 });
    expect(executor.names()).toEqual(["FLOW.CLAIM_DUE", "FLOW.COMPLETE", "FLOW.FAIL"]);
    expect(textAfter(executor.calls[2], "ERROR")).toContain("what the handler returned cannot be stored");
  });

  it("names the state the Flow is in when it goes on with stepContinue", async () => {
    const executor = new ScriptedExecutor({
      "FLOW.CLAIM_DUE": [[order("order-1", "charge")]],
      "FLOW.STEP_CONTINUE": [order("order-1", "ship")]
    });
    const workflow = orders(executor);
    workflow.state("charge", async (ctx) => {
      // eslint-disable-next-line @typescript-eslint/no-deprecated
      await ctx.flow.stepContinue("ship");
    });

    await workflow.worker().runOnce();

    expect(executor.of("FLOW.STEP_CONTINUE")[0]?.slice(3, 5)).toEqual(["charge", "ship"]);
  });

  it("waits for all its states in one claim", async () => {
    const executor = new ScriptedExecutor({ "FLOW.CLAIM_DUE": [[order("order-1", "ship")]] });
    const workflow = orders(executor);
    const ran: string[] = [];
    for (const state of ["charge", "ship"]) {
      workflow.state(state, () => {
        ran.push(state);
      }, { leaseMs: state === "ship" ? 60_000 : 10_000 });
    }

    await workflow.worker({ blockMs: 5_000 }).runOnce();

    const [claim, ...others] = executor.of("FLOW.CLAIM_DUE");
    expect(others).toEqual([]);
    expect(ran).toEqual(["ship"]);
    expect(claim).toContain("charge");
    expect(claim).toContain("ship");
    expect(argumentAfter(claim, "BLOCK")).toBe(1_000);
    expect(argumentAfter(claim, "LEASE_MS")).toBe(60_000);
  });
});

describe("pre-send transport encoding errors on real adapters", () => {
  const nativeCases = [
    ["oversized frame", () => complete({ result: "x".repeat(8_192) })],
    ["fractional ttlMs", () => complete({ result: "a", ttlMs: 1.5 })],
    ["function attribute", () => complete({ attributesMerge: { f: (() => 1) as unknown as string }, result: "a" })],
    ["unsafe integer attribute", () => complete({ attributesMerge: { f: 2 ** 60 }, result: "a" })]
  ] as const;

  it.each(nativeCases)(
    "NativeAdapter fails job 1 on wrapped %s and continues to complete job 2",
    async (_label, badOutcome) => {
      const due = [claimed("email-1"), claimed("email-2")];
      const failed: string[] = [];
      const completed: string[] = [];
      const server = await startCountingServer((request) => {
        if (request.opcode === OPCODES.startup) return v010Startup();
        const name = request.opcode === OPCODES.flowClaimDue
          ? "FLOW.CLAIM_DUE"
          : request.opcode === OPCODES.flowComplete
            ? "FLOW.COMPLETE"
            : request.opcode === OPCODES.flowFail
              ? "FLOW.FAIL"
              : commandExecName(request);
        if (name === "FLOW.CLAIM_DUE") {
          const next = due.shift();
          return next == null ? [] : [Object.fromEntries(next)];
        }
        if (name === "FLOW.FAIL") {
          const payload = request.payload as Record<string, unknown>;
          failed.push(String(payload.id));
          return "OK";
        }
        if (name === "FLOW.COMPLETE") {
          const payload = request.payload as Record<string, unknown>;
          completed.push(String(payload.id));
          return "OK";
        }
        return "OK";
      }, { fragmentResponses: false });
      const adapter = await NativeAdapter.fromUrl(
        `ferric://127.0.0.1:${(server.address() as AddressInfo).port}`,
        { maxFrameBytes: 4_096 }
      );
      const client = new FerricStoreClient(adapter, { codec: new JsonCodec() });
      const stop = new AbortController();
      const handled: string[] = [];

      try {
        await new QueueClient(client).queue("email").worker({
          batchSize: 1,
          concurrency: 1,
          idleSleepMs: 1,
          leaseRenewal: false,
          signal: stop.signal
        }).run((job) => {
          handled.push(job.id);
          if (job.id === "email-1") return badOutcome();
          stop.abort();
          return complete({ result: "ok" });
        });
      } finally {
        await client.close();
      }

      expect(handled).toEqual(["email-1", "email-2"]);
      expect(failed).toEqual(["email-1"]);
      expect(completed).toEqual(["email-2"]);
    }
  );

  const httpCases = [
    ["oversized maxRequestBytes", () => complete({ result: "x".repeat(2_048) })],
    ["fractional ttlMs", () => complete({ result: "a", ttlMs: 1.5 })],
    ["function attribute", () => complete({ attributesMerge: { f: (() => 1) as unknown as string }, result: "a" })]
  ] as const;

  it.each(httpCases)(
    "HTTPAdapter fails job 1 on wrapped %s and continues to complete job 2",
    async (_label, badOutcome) => {
      const due = ["email-1", "email-2"];
      const failed: string[] = [];
      const completed: string[] = [];
      const server = http.createServer((req, res) => {
        const chunks: Buffer[] = [];
        req.on("data", (chunk: Buffer) => chunks.push(chunk));
        req.on("end", () => {
          const envelope = JSON.parse(Buffer.concat(chunks).toString("utf8")) as {
            commands?: unknown[];
          };
          const mapEntries = (value: unknown): Map<string, unknown> => {
            if (typeof value !== "object" || value == null || Array.isArray(value)) return new Map();
            const record = value as Record<string, unknown>;
            const pairs = record.$ferricstore_map;
            if (Array.isArray(pairs)) {
              return new Map(
                pairs
                  .filter((pair): pair is [unknown, unknown] => Array.isArray(pair) && pair.length === 2)
                  .map(([key, item]) => [String(key), item])
              );
            }
            return new Map(Object.entries(record));
          };
          const commands = envelope.commands ?? [];
          const results = commands.map((entry) => {
            const entryMap = Array.isArray(entry) ? undefined : mapEntries(entry);
            const command = entryMap != null ? String(entryMap.get("command")) : String((entry as unknown[])[0]);
            const fields = entryMap != null ? mapEntries(entryMap.get("payload")) : new Map<string, unknown>();
            if (command === "FLOW.CLAIM_DUE") {
              const id = due.shift();
              if (id == null) return { status: "ok", value: [] };
              return {
                status: "ok",
                value: [{
                  fencing_token: 1,
                  id,
                  lease_token: { $ferricstore_bytes: Buffer.from(`lease-${id}`).toString("base64") },
                  partition_key: "p",
                  run_state: "queued",
                  state: "running",
                  type: "email"
                }]
              };
            }
            if (command === "FLOW.FAIL") {
              failed.push(String(fields.get("id")));
              return { status: "ok", value: "OK" };
            }
            if (command === "FLOW.COMPLETE") {
              completed.push(String(fields.get("id")));
              return { status: "ok", value: "OK" };
            }
            return { status: "ok", value: "OK" };
          });
          res.writeHead(200, { "content-type": "application/json" });
          res.end(JSON.stringify({ encoding: "ferricstore-json-v1", results }));
        });
      });
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const { port } = server.address() as AddressInfo;
      const adapter = await HTTPAdapter.fromUrl(`http://127.0.0.1:${port}`, { maxRequestBytes: 512 });
      const client = new FerricStoreClient(adapter, { codec: new JsonCodec() });
      const stop = new AbortController();
      const handled: string[] = [];

      try {
        await new QueueClient(client).queue("email").worker({
          batchSize: 1,
          concurrency: 1,
          idleSleepMs: 1,
          leaseRenewal: false,
          signal: stop.signal
        }).run((job) => {
          handled.push(job.id);
          if (job.id === "email-1") return badOutcome();
          stop.abort();
          return complete({ result: "ok" });
        });
      } finally {
        await client.close();
        await new Promise<void>((resolve) => server.close(() => resolve()));
      }

      expect(handled).toEqual(["email-1", "email-2"]);
      expect(failed).toEqual(["email-1"]);
      expect(completed).toEqual(["email-2"]);
    }
  );
});
