import { describe, expect, it } from "vitest";
import { WorkflowClient, complete } from "../../src/index.js";
import { integrationClient, suffix } from "./live-support.js";

describe("a Flow whose worker crashed", () => {
  // The worker dies with an order in "ship". The next claim is for "charge", and brings the order
  // all the same.
  it("goes on in the state it was in", async () => {
    const client = await integrationClient();
    const type = `ts-sdk-crashed-state-${suffix()}`;
    const id = `${type}:order`;
    const ran: string[] = [];
    const workflow = new WorkflowClient(client).workflow({ initialState: "ship", type });
    for (const state of ["charge", "ship"]) {
      workflow.state(state, () => {
        ran.push(state);
        return complete();
      });
    }
    const dies = async (): Promise<void> => {
      const jobs = await client.claimJobs(type, { leaseMs: 50, limit: 1, state: "ship", worker: "dies" });
      expect(jobs).toHaveLength(1);
      await new Promise((resolve) => setTimeout(resolve, 200));
    };

    try {
      await workflow.start(id);
      await dies();
      const cashier = await workflow.worker({ states: ["charge"] }).runOnce();
      expect(cashier).toMatchObject({ applied: 0, claimed: 1 });
      expect(ran).toEqual([]);
      expect((await client.get(id))?.state).toBe("ship");

      await dies();
      const all = await workflow.worker().runOnce();
      expect(all).toMatchObject({ applied: 1, claimed: 1 });
      expect(ran).toEqual(["ship"]);
      expect((await client.get(id))?.state).toBe("completed");
    } finally {
      await client.close();
    }
  });
});
