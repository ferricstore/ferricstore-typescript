import { describe, expect, it } from "vitest";
import { FerricStoreClient, JsonCodec, WorkflowClient } from "../src/index.js";
import { buildProtocolCommand } from "../src/protocol.js";
import { ScriptedExecutor, argumentAfter } from "./scripted-executor.js";
import { fakeFlowPolicySnapshot } from "./fake-executor.js";

const child = { id: "child-1", type: "email" };
const parent = { fencingToken: 1, leaseToken: Buffer.from("lease-1"), partitionKey: "tenant-a" };

describe("spawnChildren", () => {
  it("moves a parent that does not wait to its success state", async () => {
    const executor = new ScriptedExecutor({});

    await new FerricStoreClient(executor).spawnChildren("order-1", [child], { ...parent, success: "done", wait: "none" });

    expect(argumentAfter(executor.calls[0], "SUCCESS")).toBe("done");
    expect(argumentAfter(executor.calls[0], "FAILURE")).toBe("done");
  });

  it.each([
    [{}, "needs success"],
    [{ success: "done" }, "needs failure"],
    [{ failure: "failed", success: "done" }, "needs waitState"]
  ])("says what is missing in %j", async (options, message) => {
    const executor = new ScriptedExecutor({});

    await expect(new FerricStoreClient(executor).spawnChildren("order-1", [child], { ...parent, ...options }))
      .rejects.toThrow(message);
    expect(executor.calls).toEqual([]);
  });
});

describe("transitionMany", () => {
  it("moves Flows that wait and that nobody holds", async () => {
    const executor = new ScriptedExecutor({ "FLOW.TRANSITION_MANY": [[Buffer.from("OK")]] });

    await new FerricStoreClient(executor).transitionMany("tenant-a", {
      items: [{ fencingToken: 0, id: "order-1" }],
      fromState: "awaiting-payment",
      toState: "paid"
    });

    expect(executor.calls[0]?.slice(-3)).toEqual(["order-1", 0, "-"]);
  });

  it("asks for the lease of Flows that a worker holds", async () => {
    const executor = new ScriptedExecutor({});

    await expect(new FerricStoreClient(executor).transitionMany("tenant-a", {
      items: [{ fencingToken: 1, id: "order-1" }],
      fromState: "running",
      toState: "paid"
    })).rejects.toThrow(TypeError);
    expect(executor.calls).toEqual([]);
  });
});

describe("installPolicy", () => {
  const client = (executor: ScriptedExecutor): FerricStoreClient => new FerricStoreClient(executor);
  const answering = (): ScriptedExecutor => new ScriptedExecutor({ "FLOW.POLICY.SET": () => fakeFlowPolicySnapshot("report") });

  it("sets how many may run at once, and how long a state's Flows are kept", async () => {
    const executor = answering();

    await client(executor).installPolicy("report", {
      states: { export: { historyMaxEvents: 50, maxRunning: 3, retentionTtlMs: 60_000 } }
    });

    expect(buildProtocolCommand(executor.calls[0] ?? []).payload).toEqual({
      states: {
        export: {
          governance: { limits: { running: { limit: 3 } } },
          retention: { history_max_events: 50, ttl_ms: 60_000 }
        }
      },
      type: "report"
    });
  });

  it("takes the same options for the one state it names", async () => {
    const executor = answering();

    await client(executor).installPolicy("report", { maxRunning: 3, state: "export" });

    expect(executor.calls[0]).toEqual([
      "FLOW.POLICY.SET", "report", "STATE", "export", "GOVERNANCE", { limits: { running: { limit: 3 } } }
    ]);
  });

  it.each([
    [{ maxRunning: 3 }, "requires state"],
    [{ maxRunning: 0, state: "export" }, "positive integer"],
    [{ retentionTtlMs: 1_000, states: { export: { maxRunning: 3 } } }, "need two calls"]
  ])("refuses %j before anything is sent", async (options, message) => {
    const executor = answering();

    await expect(client(executor).installPolicy("report", options)).rejects.toThrow(message);
    expect(executor.calls).toEqual([]);
  });

  it("adds rules to those of a workflow's states", async () => {
    const executor = answering();
    const workflow = new WorkflowClient(client(executor)).workflow({ type: "report" });
    workflow.state("export", () => undefined, { mode: "fifo", retryPolicy: { maxRetries: 5 } });

    await workflow.installPolicy({ states: { export: { maxRunning: 3 }, send: { maxRetries: 9 } } });

    expect(buildProtocolCommand(executor.calls[0] ?? []).payload).toEqual({
      replace: true,
      states: {
        export: { governance: { limits: { running: { limit: 3 } } }, mode: "fifo", retry: { max_retries: 5 } },
        send: { retry: { max_retries: 9 } }
      },
      type: "report"
    });
  });
});

describe("limitSpend", () => {
  it("can keep the credits for longer", async () => {
    const executor = new ScriptedExecutor({ "FLOW.LIMIT.SPEND": [new Map([["scope", "ocr"]])] });

    await new FerricStoreClient(executor).limitSpend("ocr", { amount: 1, shardId: 3, ttlMs: 60_000 });

    expect(argumentAfter(executor.calls[0], "TTL_MS")).toBe(60_000);
  });
});

describe("JsonCodec", () => {
  const codec = new JsonCodec();

  it("gives equal objects equal bytes", () => {
    const first = codec.encode({ b: 1, a: { d: [{ z: 1, y: 2 }], c: 2 } });

    expect(first.toString()).toBe('{"a":{"c":2,"d":[{"y":2,"z":1}]},"b":1}');
    expect(codec.encode({ a: { c: 2, d: [{ y: 2, z: 1 }] }, b: 1 })).toEqual(first);
  });

  it("keeps every key and value as it is", () => {
    const value = JSON.parse('{"b":null,"__proto__":{"x":1},"10":"ten","9":"nine","a":"text"}') as unknown;

    expect(codec.decode(codec.encode(value))).toEqual(value);
    expect(Object.keys(codec.decode(codec.encode(value)) as object)).toContain("__proto__");
  });

  it("refuses an object that contains itself", () => {
    const value: Record<string, unknown> = { b: 1 };
    value.a = value;

    expect(() => codec.encode(value)).toThrow(TypeError);
  });
});
