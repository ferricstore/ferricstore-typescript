import { describe, expect, it, type TestContext } from "vitest";

import { FerricStoreClient, QueueClient, StaleLeaseError, type ClaimedItem } from "../../src/index.js";
import { httpIntegration, suffix, url } from "./live-support.js";

/** Connect, or skip on a server that predates FLOW.RELEASE (ferricstore2 0.2.11). */
async function connect(context: TestContext): Promise<FerricStoreClient> {
  const client = await FerricStoreClient.fromUrl(url());
  try {
    await client.release(`no-such-flow-${suffix()}`, { fencingToken: 1, leaseToken: Buffer.from("none") });
  } catch (error) {
    if (/unknown command|unsupported/i.test(String(error))) {
      await client.close();
      context.skip("server predates FLOW.RELEASE");
    }
  }
  return client;
}

async function createAll(client: FerricStoreClient, type: string, count: number): Promise<void> {
  for (let index = 0; index < count; index += 1) {
    await client.create(`${type}:${index}`, { partitionKey: type, state: "queued", type });
  }
}

async function claim(client: FerricStoreClient, type: string): Promise<ClaimedItem[]> {
  return await client.claimDue(type, {
    jobOnly: true, limit: 10, partitionKey: type, state: "queued", worker: "w"
  });
}

async function attempts(client: FerricStoreClient, id: string, partitionKey: string): Promise<number> {
  const raw = (await client.get(id, { partitionKey }))?.raw;
  const value = raw instanceof Map ? (raw as Map<unknown, unknown>).get("attempts") : (raw as { attempts?: unknown }).attempts;
  return Number(value ?? 0);
}

describe.skipIf(httpIntegration())("FLOW.RELEASE integration", () => {
  it("makes a released Flow due again with no attempt spent", async (context) => {
    const client = await connect(context);
    try {
      const type = `ts-sdk-release-${suffix()}`;
      await createAll(client, type, 1);
      const [held] = await claim(client, type);
      if (held == null) throw new Error("nothing was claimed");
      const lease = { fencingToken: held.fencingToken, leaseToken: held.leaseToken, partitionKey: type };
      await client.release(held.id, { ...lease, reason: "spot" });
      expect(await client.get(held.id, { partitionKey: type })).toMatchObject({ releases: 1, state: "queued" });
      expect(await attempts(client, held.id, type)).toBe(0);
      await expect(client.complete(held.id, lease)).rejects.toBeInstanceOf(StaleLeaseError);
      const again = await claim(client, type);
      expect(again.map((job) => job.id)).toEqual([held.id]);

      await client.releaseMany(type, again, { runAtMs: Date.now() + 60_000 });
      expect(await claim(client, type)).toEqual([]);
    } finally {
      await client.close();
    }
  });

  it("counts a release past the policy's limit as a retry", async (context) => {
    const client = await connect(context);
    try {
      const type = `ts-sdk-release-${suffix()}`;
      expect((await client.installPolicy(type, { maxReleases: 1 })).maxReleases).toBe(1);
      await createAll(client, type, 1);
      for (const expected of [0, 1]) {
        const [held] = await claim(client, type);
        if (held == null) throw new Error("nothing was claimed");
        await client.release(held.id, {
          fencingToken: held.fencingToken, leaseToken: held.leaseToken, partitionKey: type, runAtMs: 0
        });
        expect(await attempts(client, held.id, type)).toBe(expected);
      }
    } finally {
      await client.close();
    }
  });

  it("hands back what a drained worker did not finish", async (context) => {
    const client = await connect(context);
    try {
      const type = `ts-sdk-release-${suffix()}`;
      await createAll(client, type, 4);
      const worker = new QueueClient(client).queue(type)
        .worker({ batchSize: 4, concurrency: 4, partitionKey: type });
      let running = 0;
      let allRunning: () => void = () => undefined;
      const started = new Promise<void>((resolve) => {
        allRunning = resolve;
      });
      void worker.run(async () => {
        running += 1;
        if (running === 4) allRunning();
        await new Promise<void>(() => undefined);
      });
      await started;
      expect(await worker.drain({ timeoutMs: 50 })).toEqual({ released: 4, timedOut: true });
      expect(await claim(client, type)).toHaveLength(4);
    } finally {
      await client.close();
    }
  });
});
