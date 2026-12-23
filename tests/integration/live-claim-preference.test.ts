import { afterAll, beforeAll, describe, expect, it, type TestContext } from "vitest";
import {
  NativeAdapter,
  QueueClient,
  type ClaimedItem,
  type FerricStoreClient,
  type FlowRecord
} from "../../src/index.js";
import { httpIntegration, integrationClient, suffix, url } from "./live-support.js";

let client: FerricStoreClient;
let refusal: string | undefined;

/** Skip on a server that predates preferred partitions: it refuses them, it does not claim without. */
function supported(context: TestContext): void {
  if (refusal == null) return;
  expect(refusal).toContain("prefer_partitions");
  context.skip("server predates preferred partitions (ferricstore2 0.2.12)");
}

/** One Flow in each partition, each due after the one before it. */
async function create(names: readonly string[], apartMs = 100): Promise<{ keys: string[]; type: string }> {
  const type = `ts-sdk-prefer-${suffix()}`;
  const now = Date.now();
  const keys = names.map((name) => `${type}-${name}`);
  for (const [index, partitionKey] of keys.entries()) {
    await client.create(`${partitionKey}-flow`, {
      partitionKey, runAtMs: now - apartMs * (keys.length - index), state: "queued", type
    });
  }
  return { keys, type };
}

/** The partitions Flows were taken from, by the names they were created with. */
function taken(type: string, jobs: readonly (ClaimedItem | FlowRecord)[]): string[] {
  return jobs.map((job) => (job.partitionKey ?? "").slice(type.length + 1));
}

describe("claims that prefer partitions", () => {
  beforeAll(async () => {
    client = await integrationClient();
    try {
      await client.claimJobs(`none-${suffix()}`, { partitionKey: "ANY", preferPartitions: ["p"], worker: "w" });
    } catch (error) {
      refusal = String(error);
    }
  });
  afterAll(async () => await client.close());

  it("takes the preferred partitions first and then the oldest", async (context) => {
    supported(context);
    const { keys, type } = await create(["a", "b", "c", "d"]);
    const preferPartitions = [keys[3] ?? "", keys[2] ?? ""];
    const order: string[] = [];
    for (let claim = 0; claim < 4; claim += 1) {
      order.push(...taken(type, await client.claimJobs(type, {
        limit: 1, partitionKey: "ANY", preferPartitions, state: "queued", worker: "w"
      })));
    }
    expect(order).toEqual(["d", "c", "a", "b"]);
  });

  it("passes no Flow over for one that fell due a window later", async (context) => {
    supported(context);
    for (const [preferWindowMs, first] of [[5_000, "old"], [5_001, "warm"]] as const) {
      const { keys, type } = await create(["old", "warm"], 5_000);
      const records = await client.claimDue(type, {
        partitionKeys: keys, preferPartitions: keys.slice(1), preferWindowMs, state: "queued", worker: "w"
      });
      expect(taken(type, records)).toEqual([first]);
    }
  });

  it("refuses to prefer what the claim does not take from", async (context) => {
    supported(context);
    const claim = { partitionKeys: ["a", "b"], preferPartitions: ["c"], worker: "w" };
    await expect(client.claimJobs("t", claim)).rejects.toThrow(/prefer_partitions/u);
    await expect(client.reclaim("t", claim)).rejects.toThrow(/prefer_partitions/u);
  });

  it("completes and claims with a preference", async (context) => {
    supported(context);
    const { keys, type } = await create(["a", "b", "c"]);
    const claim = {
      jobOnly: true, limit: 1, partitionKey: "ANY", preferPartitions: keys.slice(2), state: "queued", worker: "w"
    };
    let held = await client.claimJobs(type, { partitionKey: keys[0], state: "queued", worker: "w" });
    for (const next of ["c", "b"]) {
      const result = await client.completeJobsAndClaimJobs(held, type, claim);
      expect(result.completionError ?? result.claimError).toBeUndefined();
      held = result.claimed;
      expect(taken(type, held)).toEqual([next]);
    }
  });

  it.skipIf(httpIntegration())("is pushed the preferred partitions first", async (context) => {
    supported(context);
    const { keys, type } = await create(["a", "b", "c"]);
    const adapter = await NativeAdapter.fromUrl(url());
    try {
      const subscription = await adapter.openFlowPushSubscription({
        claimCommand: [
          "FLOW.CLAIM_DUE", type, "STATE", "queued", "WORKER", "w", "LEASE_MS", 30_000, "LIMIT", 1,
          "PARTITION", "ANY", "RETURN", "JOBS_COMPACT", "PREFER_PARTITIONS", 2, keys[2] ?? "", keys[1] ?? ""
        ],
        initialCredits: 1,
        maxBatch: 1
      });
      const [pushed] = await subscription.next(5_000) ?? [];
      expect(String((pushed as unknown[])[1])).toBe(keys[2]);
      await subscription.close();
    } finally {
      await adapter.close();
    }
  });

  it("asks a worker what it holds now, refilling or not", async (context) => {
    supported(context);
    for (const mode of ["once", "continuous"]) {
      const { keys, type } = await create(["a", "b", "c", "d"]);
      const seen: string[] = [];
      const stop = new AbortController();
      let loaded = keys.slice(3);
      const worker = new QueueClient(client).queue(type).worker({
        batchSize: 1, claimPayload: false, concurrency: 1, partitionKeys: keys, preferPartitions: () => loaded, signal: stop.signal
      });
      const handler = (job: ClaimedItem): void => {
        seen.push(...taken(type, [job]));
        loaded = keys.slice(1, 2);
        if (seen.length === 4) stop.abort();
      };
      if (mode === "continuous") await worker.run(handler);
      else for (let claim = 0; claim < 4; claim += 1) await worker.runOnce(handler);
      expect(seen, mode).toEqual(["d", "b", "a", "c"]);
    }
  });
});
