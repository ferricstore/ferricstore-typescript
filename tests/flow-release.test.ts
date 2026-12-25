import { describe, expect, it } from "vitest";
import { FerricStoreClient, QueueClient, WorkflowClient, release } from "../src/index.js";
import { COMMAND_OPCODES } from "../src/protocol-constants.js";
import { buildProtocolCommand } from "../src/protocol.js";
import { flowRoutingData } from "../src/topology-routing.js";
import type { ClaimedItem } from "../src/types.js";
import { FakeExecutor } from "./fake-executor.js";

const lease = Buffer.from("lease-1");

function job(id: string, partitionKey = "tenant"): ClaimedItem {
  return { fencingToken: 7, id, leaseToken: lease, partitionKey, state: "running", type: "email" };
}

describe("FLOW.RELEASE", () => {
  it("hands one leased Flow back", async () => {
    const executor = new FakeExecutor([Buffer.from("OK")]);
    await new FerricStoreClient(executor).release("a", {
      fencingToken: 7,
      leaseToken: lease,
      nowMs: 1_000,
      partitionKey: "tenant",
      reason: "spot",
      runAtMs: 2_000
    });
    expect(executor.calls).toEqual([[
      "FLOW.RELEASE", "a", lease, "FENCING", 7, "NOW", 1_000,
      "PARTITION", "tenant", "RUN_AT", 2_000, "REASON", "spot"
    ]]);
  });

  it("hands a batch back", async () => {
    const executor = new FakeExecutor([[Buffer.from("OK"), Buffer.from("OK")]]);
    await new FerricStoreClient(executor).releaseMany(undefined, [job("a", "p"), job("b", "q")], {
      independent: true,
      nowMs: 1_000,
      reason: "spot",
      runAtMs: 2_000
    });
    expect(executor.calls).toEqual([[
      "FLOW.RELEASE_MANY", "MIXED", "RUN_AT", 2_000, "REASON", "spot", "NOW", 1_000,
      "INDEPENDENT", "true", "ITEMS", "a", "p", lease, 7, "b", "q", lease, 7
    ]]);
  });

  it("sends nothing for an empty batch and refuses a mismatched partition", async () => {
    const executor = new FakeExecutor([]);
    const client = new FerricStoreClient(executor);
    await expect(client.releaseMany("tenant", [])).resolves.toEqual([]);
    await expect(client.releaseMany("tenant", [job("a", "other")])).rejects.toThrow(/partition/i);
    expect(executor.calls).toEqual([]);
  });

  it.each(["", "x".repeat(65), "é".repeat(33)])("refuses reason %j before it is sent", async (reason) => {
    const executor = new FakeExecutor([]);
    const client = new FerricStoreClient(executor);
    await expect(client.release("a", { fencingToken: 7, leaseToken: lease, reason })).rejects.toThrow(/reason/);
    await expect(client.releaseMany("tenant", [job("a")], { reason })).rejects.toThrow(/reason/);
    expect(executor.calls).toEqual([]);
  });

  it("has its own native requests and routes as a retry does", () => {
    expect(COMMAND_OPCODES["FLOW.RELEASE"]).toBe(0x0261);
    expect(COMMAND_OPCODES["FLOW.RELEASE_MANY"]).toBe(0x0262);
    const single = ["a", lease, "FENCING", 7, "NOW", 1_000, "PARTITION", "tenant", "RUN_AT", 2_000];
    expect(buildProtocolCommand(["FLOW.RELEASE", ...single, "REASON", "spot"])).toMatchObject({
      opcode: 0x0261,
      payload: {
        fencing_token: 7, id: "a", lease_token: lease, now_ms: 1_000,
        partition_key: "tenant", reason: "spot", run_at_ms: 2_000
      }
    });
    const many = ["tenant", "RUN_AT", 2_000, "NOW", 1_000, "INDEPENDENT", "true", "ITEMS", "a", lease, 7];
    expect(buildProtocolCommand(["FLOW.RELEASE_MANY", ...many])).toMatchObject({
      opcode: 0x0262,
      payload: {
        independent: true, items: [["a", lease, 7]], now_ms: 1_000,
        partition_key: "tenant", run_at_ms: 2_000
      }
    });
    for (const [release, retry, args] of [
      ["FLOW.RELEASE", "FLOW.RETRY", single],
      ["FLOW.RELEASE_MANY", "FLOW.RETRY_MANY", many]
    ] as const) {
      const routing = flowRoutingData(release, [release, ...args]);
      expect(routing?.key).toBeDefined();
      expect(routing?.key).toEqual(flowRoutingData(retry, [retry, ...args])?.key);
    }
  });

  it("sets and reads the release limit", async () => {
    const policy = {
      generation: 1,
      indexed_attributes: [],
      max_releases: 7,
      retention: { history_max_events: 1, ttl_ms: 1 },
      retry: { backoff: { base_ms: 1, jitter_pct: 0, kind: "fixed", max_ms: 1 }, exhausted_to: "failed", max_retries: 1 },
      type: "email"
    };
    const executor = new FakeExecutor([policy]);
    const client = new FerricStoreClient(executor);
    expect((await client.installPolicy("email", { maxReleases: 7 })).maxReleases).toBe(7);
    expect(executor.calls[0]).toEqual(expect.arrayContaining(["MAX_RELEASES", 7]));
    expect(buildProtocolCommand(["FLOW.POLICY.SET", "email", "MAX_RELEASES", 7]).payload)
      .toEqual({ max_releases: 7, type: "email" });
    for (const maxReleases of [-1, 1.5, 1_000_001]) {
      await expect(client.installPolicy("email", { maxReleases })).rejects.toThrow(/maxReleases/);
    }
  });

  it("reads how often a Flow was released", async () => {
    const record = { fencing_token: 1, id: "a", partition_key: "tenant", state: "queued", type: "email", version: 1 };
    const executor = new FakeExecutor([{ ...record, releases: 2 }, record]);
    const client = new FerricStoreClient(executor);
    expect((await client.get("a", { partitionKey: "tenant" }))?.releases).toBe(2);
    expect((await client.get("a", { partitionKey: "tenant" }))?.releases).toBeUndefined();
  });

  it("releases what a queue handler hands back", async () => {
    const executor = new FakeExecutor([
      [["a", "tenant", lease, 7], ["b", "tenant", lease, 8]],
      Buffer.from("OK"),
      Buffer.from("OK")
    ]);
    const worker = new QueueClient(new FerricStoreClient(executor)).queue("email")
      .worker({ claimPayload: false, concurrency: 2, leaseRenewal: false });
    const result = await worker.runOnce((held) => held.id === "a" ? release({ reason: "spot", runAtMs: 9 }) : undefined);
    expect(result).toEqual({ claimed: 2, completed: 1, failed: 0, lost: 0, released: 1, retried: 0 });
    expect(executor.calls[1]).toEqual(expect.arrayContaining(["FLOW.RELEASE", "a", "REASON", "spot", "RUN_AT", 9]));
  });

  it("releases what a queue batch handler hands back", async () => {
    const executor = new FakeExecutor([[["a", "tenant", lease, 7], ["b", "tenant", lease, 8]], Buffer.from("OK")]);
    const worker = new QueueClient(new FerricStoreClient(executor)).queue("email")
      .worker({ claimPayload: false, leaseRenewal: false });
    const result = await worker.runBatchOnce(() => release({ reason: "spot" }));
    expect(result).toEqual({ claimed: 2, completed: 0, failed: 0, lost: 0, released: 2, retried: 0 });
    expect(executor.calls[1]?.map(String)).toEqual(
      expect.arrayContaining(["FLOW.RELEASE_MANY", "REASON", "spot", "a", "b"])
    );
  });

  it("releases what a workflow handler hands back", async () => {
    const executor = new FakeExecutor([[["a", "tenant", lease, 7, "charge"]], Buffer.from("OK")]);
    const workflow = new WorkflowClient(new FerricStoreClient(executor)).workflow({ type: "order" });
    workflow.state("charge", () => release({ reason: "gpu lost" }), { claimPayload: false, claimRecord: false });
    const result = await workflow.worker({ leaseRenewal: false }).runOnce();
    expect(result.applied).toBe(1);
    expect(executor.calls[1]).toEqual(expect.arrayContaining(["FLOW.RELEASE", "a", "REASON", "gpu lost"]));
  });
});
