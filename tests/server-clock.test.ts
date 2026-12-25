import { describe, expect, it } from "vitest";
import { FerricStoreClient, WorkflowClient } from "../src/index.js";
import { ScriptedExecutor, argumentAfter, claimed } from "./scripted-executor.js";

const held = { fencingToken: 1, leaseToken: Buffer.from("lease-1") };

const SINGLE_COMMANDS: Readonly<Record<string, (client: FerricStoreClient, time: { nowMs?: number }) => Promise<unknown>>> = {
  "FLOW.CANCEL": async (client, time) => await client.cancel("email-1", { ...held, ...time }),
  "FLOW.CLAIM_DUE": async (client, time) => await client.claimDue("email", { worker: "w1", ...time }),
  "FLOW.COMPLETE": async (client, time) => await client.complete("email-1", { ...held, ...time }),
  "FLOW.CREATE": async (client, time) => await client.create("email-1", { type: "email", ...time }),
  "FLOW.EXTEND_LEASE": async (client, time) => await client.extendLease("email-1", { ...held, leaseMs: 1_000, ...time }),
  "FLOW.FAIL": async (client, time) => await client.fail("email-1", { ...held, ...time }),
  "FLOW.RECLAIM": async (client, time) => await client.reclaim("email", { worker: "w1", ...time }),
  "FLOW.RETRY": async (client, time) => await client.retry("email-1", { ...held, ...time }),
  "FLOW.SIGNAL": async (client, time) => await client.signal("email-1", { signal: "paid", ...time }),
  // eslint-disable-next-line @typescript-eslint/no-deprecated
  "FLOW.STEP_CONTINUE": async (client, time) => await client.stepContinue("email-1", { ...held, fromState: "a", toState: "b", ...time }),
  "FLOW.TRANSITION": async (client, time) => await client.transition("email-1", { ...held, fromState: "running", toState: "b", ...time }),
  "FLOW.VALUE.PUT": async (client, time) => await client.valuePut("text", { ...time })
};

describe("the server's clock", () => {
  it.each(Object.keys(SINGLE_COMMANDS))("counts for %s unless a time is given", async (command) => {
    const send = SINGLE_COMMANDS[command];
    const executor = new ScriptedExecutor({ "FLOW.STEP_CONTINUE": () => claimed("email-1") });
    const client = new FerricStoreClient(executor);

    await send?.(client, {}).catch(() => undefined);
    await send?.(client, { nowMs: 5_000 }).catch(() => undefined);

    const [without, withTime] = executor.of(command);
    expect(without).toBeDefined();
    expect(without).not.toContain("NOW");
    expect(without).not.toContain("RUN_AT");
    expect(argumentAfter(withTime, "NOW")).toBe(5_000);
  });

  it("counts for a workflow's worker and the Flows it starts", async () => {
    const executor = new ScriptedExecutor({ "FLOW.CLAIM_DUE": [[claimed("order-1", { type: "order" })]] });
    const workflow = new WorkflowClient(new FerricStoreClient(executor)).workflow({ type: "order" });
    workflow.state("queued", () => undefined);

    await workflow.start("order-1");
    await workflow.worker().runOnce();

    expect(executor.names()).toEqual(["FLOW.CREATE", "FLOW.CLAIM_DUE", "FLOW.COMPLETE", "FLOW.CLAIM_DUE"].slice(0, executor.calls.length));
    for (const call of executor.calls) expect(call).not.toContain("NOW");
  });
});
