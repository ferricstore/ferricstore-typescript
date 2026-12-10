import { describe, expect, it } from "vitest";

import { NativeAdapter, type FlowPushSubscription } from "../../src/index.js";
import { httpIntegration, suffix, text, url } from "./live-support.js";

function claimCommand(type: string, worker: string, limit: number): string[] {
  return [
    "FLOW.CLAIM_DUE", type, "STATE", "queued", "WORKER", worker,
    "LEASE_MS", "30000", "LIMIT", String(limit), "RETURN", "JOBS_COMPACT"
  ];
}

async function receive(subscription: FlowPushSubscription, want: number): Promise<unknown[][]> {
  const jobs: unknown[][] = [];
  while (jobs.length < want) {
    const batch = await subscription.next(5_000);
    if (batch == null) throw new Error(`timed out with ${jobs.length} of ${want} pushed flows`);
    jobs.push(...(batch as unknown[][]));
  }
  return jobs;
}

describe.skipIf(httpIntegration())("FerricStore Flow push delivery integration", () => {
  it("pushes queued flows within the granted credits", async (context) => {
    const adapter = await NativeAdapter.fromUrl(url());
    try {
      if (!adapter.supportsFlowPushDelivery()) context.skip();
      const type = `ts-sdk-push-${suffix()}`;
      const worker = `${type}-worker`;
      const create = async (id: string): Promise<unknown> =>
        await adapter.executeCommandArgs(["FLOW.CREATE", id, "TYPE", type, "STATE", "queued", "NOW", String(Date.now())]);

      const subscription = await adapter.openFlowPushSubscription({
        claimCommand: claimCommand(type, worker, 3),
        initialCredits: 3,
        maxBatch: 3
      });
      for (const index of [0, 1, 2]) await create(`${type}-${index}`);
      const first = await receive(subscription, 3);
      expect(first.map((job) => text(job[0])).sort()).toEqual([0, 1, 2].map((index) => `${type}-${index}`));

      for (const index of [3, 4]) await create(`${type}-${index}`);
      await expect(subscription.next(300)).resolves.toBeUndefined();

      const items = first.flatMap((job) => [job[0], job[1], job[2], job[3]]) as (string | Buffer | bigint | number)[];
      await adapter.executeCommandArgs(["FLOW.COMPLETE_MANY", "MIXED", "NOW", String(Date.now()), "ITEMS", ...items]);
      await subscription.grantCredits(2);
      const later = await receive(subscription, 2);
      expect(later.map((job) => text(job[0])).sort()).toEqual([`${type}-3`, `${type}-4`]);

      const loop = (async () => {
        let batches = 0;
        for await (const batch of subscription) batches += batch.length;
        return batches;
      })();
      setTimeout(() => void subscription.close(), 50);
      await expect(loop).resolves.toBe(0);
    } finally {
      await adapter.close();
    }
  });
});
