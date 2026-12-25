import { describe, expect, it, vi } from "vitest";

import {
  FerricStoreClient,
  JsonCodec,
  WorkflowClient,
  complete,
  type ClaimedItem,
  type CommandExecutor
} from "../src/index.js";

const SERVER_LIMIT = 65_536;
const LARGE = "x".repeat(200_000);
const ENCODED = Buffer.from(JSON.stringify(LARGE));
const STEP_NAME = "charge-customer:v1";
const STEP_VALUE_NAME =
  "__ferricstore_step__:sha256:ea8eb3a35639b63a2fd520c0ec03b3c5508553f55f02f6e52e8ac5d9e37121b7";
const JOB: ClaimedItem = {
  fencingToken: 7,
  id: "flow-1",
  leaseToken: Buffer.from("lease-1"),
  partitionKey: "tenant-a",
  runState: "written",
  state: "running",
  type: "report"
};

/** Holds one large value. Without `MAX_BYTES` it sends only the size of it, as ferricstore2 does. */
function server(largest = Number.MAX_SAFE_INTEGER): { client: FerricStoreClient; reads: unknown[][] } {
  const reads: unknown[][] = [];
  const flow = new Map<unknown, unknown>([
    ["id", "flow-1"],
    ["type", "report"],
    ["state", "running"],
    ["run_state", "written"],
    ["partition_key", "tenant-a"],
    ["lease_token", Buffer.from("lease-1")],
    ["fencing_token", 7],
    ["value_refs", { report: { ref: "ref-report" }, [STEP_VALUE_NAME]: { ref: "ref-report" } }],
    ["child_groups", {
      reports: {
        children: { "child-1": "completed" },
        results: { "child-1": { result_ref: "ref-report" } },
        summary: { cancelled: 0, completed: 1, failed: 0, total: 1 },
        wait: "all"
      }
    }]
  ]);
  const executor: CommandExecutor = {
    async executeCommand(...args): Promise<unknown> {
      const command = args[0] as string;
      switch (command) {
        case "FLOW.EXTEND_LEASE":
        case "FLOW.GET":
          return flow;
        case "FLOW.CLAIM_DUE":
          return [flow];
        case "FLOW.COMPLETE":
          return Buffer.from("OK");
        case "FLOW.VALUE.MGET": {
          reads.push(args);
          const option = args.indexOf("MAX_BYTES");
          const limit = Math.min(largest, option < 0 ? SERVER_LIMIT : Number(args[option + 1]));
          return [ENCODED.length > limit
            ? { ref: "ref-report", value_omitted: true, value_size: ENCODED.length }
            : ENCODED];
        }
        default:
          throw new Error(`unexpected command ${command}`);
      }
    }
  };
  return { client: new FerricStoreClient(executor, { codec: new JsonCodec() }), reads };
}

describe("values over 64 KiB", () => {
  it("come whole when no limit is given", async () => {
    const { client, reads } = server();

    await expect(client.valueMGet(["ref-report"])).resolves.toEqual([LARGE]);
    expect(reads).toHaveLength(1);
  });

  it("are left out with their size when they pass the limit", async () => {
    const { client } = server();

    await expect(client.valueMGet(["ref-report"], { maxBytes: 1_000 })).resolves.toEqual([
      { ref: "ref-report", value_omitted: true, value_size: ENCODED.length }
    ]);
  });

  it("are the result of a step that was done before", async () => {
    const { client, reads } = server();
    const run = vi.fn();

    const stepped = await client.step(JOB, { name: STEP_NAME, run, toState: "written" });

    expect(stepped.result).toBe(LARGE);
    expect(run).not.toHaveBeenCalled();
    expect(reads).toHaveLength(1);
  });

  it("never give their size for the result of a step", async () => {
    const { client } = server(SERVER_LIMIT);
    const run = vi.fn();

    await expect(client.step(JOB, { name: STEP_NAME, run, toState: "written" }))
      .rejects.toThrow("committed durable step result is too large");
    expect(run).not.toHaveBeenCalled();
  });

  it("reach the handler of a workflow", async () => {
    const { client } = server();
    const workflow = new WorkflowClient(client).workflow({ type: "report" });
    const seen: unknown[] = [];
    workflow.state("written", async (ctx) => {
      seen.push(await ctx.value("report"), await ctx.valueMany(["report"]));
      return complete();
    });

    await workflow.worker({ states: ["written"], worker: "worker-1" }).runOnce();

    expect(seen).toEqual([LARGE, { report: LARGE }]);
  });

  it("come from a child as its result", async () => {
    const { client } = server();

    const group = await client.childResults("flow-1", { groupId: "reports" });

    expect(group?.children.map((child) => child.result)).toEqual([LARGE]);
  });
});
