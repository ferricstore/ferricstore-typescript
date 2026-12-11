import { describe, expect, it } from "vitest";

import { FerricStoreClient } from "../../src/index.js";
import { httpIntegration, suffix, url } from "./live-support.js";

describe.skipIf(httpIntegration())("FerricStore compact Flow wire codecs integration", () => {
  it("round-trips compact createMany, get, valueMGet, query, claimDue, and completeMany", async () => {
    const client = await FerricStoreClient.fromUrl(url());
    try {
      const partition = `ts-compact-${suffix()}`;
      const type = `ts-compact-type-${suffix()}`;
      const payload = Buffer.from("compact-wire-payload");

      const created = await client.createMany(
        partition,
        [
          { id: `${type}-1`, payload },
          { id: `${type}-2`, payload }
        ],
        { type, state: "queued", independent: true }
      );
      expect(created).toEqual(Buffer.from("OK"));

      const record = await client.get(`${type}-1`, { partitionKey: partition });
      expect(record).not.toBeNull();
      expect(record?.id).toBe(`${type}-1`);
      expect(record?.type).toBe(type);
      expect(record?.state).toBe("queued");
      const payloadRef = record?.payloadRef;
      if (typeof payloadRef !== "string") throw new Error("expected payloadRef");

      const values = await client.valueMGet([payloadRef], { maxBytes: 1024 });
      expect(values).toEqual([payload]);

      const page = await client.query(
        "FROM runs WHERE partition_key = @partition AND type = @type " +
          "ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS",
        { partition, type }
      );
      expect(page.kind).toBe("records");
      if (page.kind === "records") expect(page.records).toHaveLength(2);

      const count = await client.query(
        "FROM runs WHERE partition_key = @partition AND type = @type RETURN COUNT",
        { partition, type }
      );
      expect(count.kind).toBe("count");
      if (count.kind === "count") expect(count.count).toBe(2);

      const claimed = await client.claimDue(type, {
        state: "queued",
        partitionKey: partition,
        worker: `${type}-worker`,
        leaseMs: 30_000,
        limit: 2,
        includeAttributes: false
      });
      expect(claimed).toHaveLength(2);

      const completed = await client.completeMany(partition, claimed, {
        independent: true
      });
      expect(completed).toEqual([Buffer.from("OK"), Buffer.from("OK")]);
    } finally {
      await client.close();
    }
  });
});
