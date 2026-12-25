import { describe, expect, it, vi } from "vitest";
import {
  ConnectionClosedError,
  FerricStoreClient,
  FerricStoreError,
  GovernanceError,
  InvalidCommandError,
  JsonCodec,
  OverloadedError,
  QueueClient,
  StaleLeaseError,
  WorkflowClient,
  complete,
  fail,
  transition,
  type Queue,
  type WorkerConfig
} from "../src/index.js";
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
