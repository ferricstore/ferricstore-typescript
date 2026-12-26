import { describe, expect, it } from "vitest";
import { FerricStoreClient, WorkflowClient, complete, type Workflow } from "../src/index.js";
import { FakeExecutor } from "./fake-executor.js";

// A claim for one state also brings Flows whose lease ran out in another one.
function crashedIn(state: string): Map<string, unknown> {
  return new Map<string, unknown>([
    ["id", "order-1"],
    ["type", "order"],
    ["state", "running"],
    ["run_state", state],
    ["partition_key", "tenant-a"],
    ["lease_token", Buffer.from("lease-2")],
    ["fencing_token", 2]
  ]);
}

function chargeAndShip(executor: FakeExecutor, ran: string[]): Workflow {
  const workflow = new WorkflowClient(new FerricStoreClient(executor)).workflow({ type: "order" });
  for (const state of ["ship", "charge"]) {
    workflow.state(state, (ctx) => {
      ran.push(`${state} for ${ctx.stateName}`);
      return complete();
    });
  }
  return workflow;
}

describe("a Flow whose worker crashed", () => {
  it("goes to the handler of the state it was in", async () => {
    const executor = new FakeExecutor([[crashedIn("charge")], Buffer.from("OK"), []]);
    const ran: string[] = [];

    const result = await chargeAndShip(executor, ran).worker().runOnce();

    expect(ran).toEqual(["charge for charge"]);
    expect(result).toMatchObject({ applied: 1, claimed: 1 });
    expect(executor.calls.map((call) => call[0])).toEqual([
      "FLOW.CLAIM_DUE", "FLOW.COMPLETE", "FLOW.CLAIM_DUE"
    ]);
  });

  it("goes to that handler in a worker that runs until it is stopped", async () => {
    const stop = new AbortController();
    const executor = new FakeExecutor([[crashedIn("charge")], ...Array.from({ length: 50 }, () => [])]);
    const ran: string[] = [];
    const workflow = chargeAndShip(executor, ran);
    const handled = expect.poll(() => ran).toEqual(["charge for charge"]);

    const running = workflow.worker({ refillStrategy: "continuous", signal: stop.signal }).run();
    await handled;
    stop.abort();
    await running;
  });

  it.each(["charge", "elsewhere"])("goes back to %s when the worker does not do that state", async (state) => {
    const executor = new FakeExecutor([[crashedIn(state)], Buffer.from("OK")]);
    const ran: string[] = [];

    const result = await chargeAndShip(executor, ran).worker({ states: ["ship"] }).runOnce();

    expect(ran).toEqual([]);
    expect(result).toMatchObject({ applied: 0, claimed: 1 });
    expect(executor.calls).toHaveLength(2);
    expect(executor.calls[1]?.slice(0, 4)).toEqual(["FLOW.TRANSITION", "order-1", "running", state]);
  });

  it("goes back when the claim did not bring what its handler asks for", async () => {
    const executor = new FakeExecutor([[crashedIn("print")], Buffer.from("OK"), []]);
    const ran: string[] = [];
    const workflow = chargeAndShip(executor, ran);
    workflow.state("print", () => {
      ran.push("print");
      return complete();
    }, { claimValues: ["address"] });

    await workflow.worker({ states: ["ship", "print"] }).runOnce();

    expect(ran).toEqual([]);
    expect(executor.calls[1]?.slice(0, 4)).toEqual(["FLOW.TRANSITION", "order-1", "running", "print"]);
  });

  it("claimJobs does not stamp a reclaimed crashed Flow with the requested state", async () => {
    const executor = new FakeExecutor([
      [[Buffer.from("order-1"), Buffer.from("tenant-a"), Buffer.from("lease-2"), 2, Buffer.from("charge")]],
      [[Buffer.from("order-2"), Buffer.from("tenant-a"), Buffer.from("lease-3"), 3]]
    ]);
    const client = new FerricStoreClient(executor);

    const [reclaimed] = await client.claimJobs("order", { state: "ship", worker: "w1" });
    expect(executor.calls[0]).toContain("JOBS_COMPACT_STATE");
    expect(reclaimed?.runState).toBe("charge");

    // Even when includeState is explicitly disabled while reclaimExpired is enabled, never fabricate runState.
    const [withoutState] = await client.claimJobs("order", { includeState: false, state: "ship", worker: "w1" });
    expect(executor.calls[1]).toContain("JOBS_COMPACT");
    expect(withoutState?.runState).toBeUndefined();
  });
});
