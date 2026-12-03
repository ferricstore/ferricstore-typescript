import { Buffer } from "node:buffer";
import { describe, expect, it } from "vitest";
import type { CommandExecutor } from "../src/adapters.js";
import { FerricStoreClient, FlowBatchError } from "../src/client.js";
import { JsonCodec } from "../src/codecs.js";
import { autoPartitionKeyForId, type CommandArgument } from "../src/internal.js";
import { routesByKey } from "../src/executor-routing.js";
import { ReconnectingExecutor } from "../src/reconnecting-executor.js";
import { TopologyNativeAdapterPool } from "../src/topology.js";
import { FakeExecutor } from "./fake-executor.js";

/** Ids that each fall in a different auto-partition bucket. */
function idsInDistinctBuckets(count: number, prefix = "order"): string[] {
  const ids: string[] = [];
  const buckets = new Set<string>();
  for (let index = 0; ids.length < count; index += 1) {
    const id = `${prefix}-${index}`;
    const bucket = autoPartitionKeyForId(id);
    if (buckets.has(bucket)) continue;
    buckets.add(bucket);
    ids.push(id);
  }
  return ids;
}

/** The item ids of a FLOW.CREATE_MANY call with `[id, payload]` items. */
function itemIds(call: readonly CommandArgument[]): string[] {
  const itemsIndex = call.indexOf("ITEMS");
  const ids: string[] = [];
  for (let index = itemsIndex + 1; index < call.length; index += 2) {
    const id = call[index];
    if (typeof id !== "string") throw new TypeError("expected string item id");
    ids.push(id);
  }
  return ids;
}

/** Records each call and answers one result per item, named after its id. */
class EchoExecutor implements CommandExecutor {
  readonly calls: CommandArgument[][] = [];

  constructor(private readonly routes: boolean, private readonly failOn?: string) {}

  async executeCommand(...args: CommandArgument[]): Promise<unknown> {
    this.calls.push([...args]);
    const ids = itemIds(args);
    if (this.failOn != null && ids.includes(this.failOn)) throw new Error(`failed at ${this.failOn}`);
    return ids.map((id) => Buffer.from(`created:${id}`));
  }

  routesByKey(): boolean {
    return this.routes;
  }
}

describe("enqueueMany over a single endpoint", () => {
  it("sends items without partitions as one AUTO request, not one per auto bucket", async () => {
    const ids = idsInDistinctBuckets(6);
    const executor = new FakeExecutor([ids.map((id) => Buffer.from(`created:${id}`))]);
    const client = new FerricStoreClient(executor);

    const results = await client.enqueueMany(ids.map((id) => ({ id })), { nowMs: 100, type: "order" });

    expect(executor.calls).toHaveLength(1);
    const call = executor.calls[0] ?? [];
    expect(call.slice(0, 2)).toEqual(["FLOW.CREATE_MANY", "AUTO"]);
    expect(call[call.indexOf("INDEPENDENT") + 1]).toBe("true");
    expect(itemIds(call)).toEqual(ids);
    expect(results).toEqual(ids.map((id) => Buffer.from(`created:${id}`)));
  });

  it("chunks AUTO requests at the batch size and keeps the input order", async () => {
    const ids = idsInDistinctBuckets(5);
    const executor = new EchoExecutor(false);
    const client = new FerricStoreClient(executor);

    const results = await client.enqueueMany(
      ids.map((id) => ({ id })),
      { autoPartitionBatchSize: 2, nowMs: 100, type: "order" }
    );

    expect(executor.calls.map((call) => call[1])).toEqual(["AUTO", "AUTO", "AUTO"]);
    expect(executor.calls.map(itemIds)).toEqual([ids.slice(0, 2), ids.slice(2, 4), ids.slice(4)]);
    expect(results).toEqual(ids.map((id) => Buffer.from(`created:${id}`)));
  });

  it("stops at the first failed AUTO request and reports the items already created", async () => {
    const ids = idsInDistinctBuckets(5);
    const executor = new EchoExecutor(false, ids[2]);
    const client = new FerricStoreClient(executor);

    const caught = await client.enqueueMany(
      ids.map((id) => ({ id })),
      { autoPartitionBatchSize: 2, autoPartitionConcurrency: 1, nowMs: 100, type: "order" }
    ).then(() => undefined, (error: unknown) => error);

    expect(caught).toBeInstanceOf(FlowBatchError);
    expect(caught).toMatchObject({
      completedItems: [
        { index: 0, value: Buffer.from(`created:${ids[0]}`) },
        { index: 1, value: Buffer.from(`created:${ids[1]}`) }
      ],
      operation: "enqueueMany"
    });
    expect(executor.calls).toHaveLength(2);
  });

  it("closes an AUTO request at 4 MiB of values, so big payloads stay under a frame", async () => {
    const ids = idsInDistinctBuckets(10);
    const payload = Buffer.alloc(1024 * 1024, 1);
    const executor = new EchoExecutor(false);
    const client = new FerricStoreClient(executor);

    const results = await client.enqueueMany(ids.map((id) => ({ id, payload })), { nowMs: 100, type: "order" });

    expect(executor.calls.map((call) => call[1])).toEqual(["AUTO", "AUTO", "AUTO", "AUTO"]);
    expect(executor.calls.map(itemIds)).toEqual([ids.slice(0, 3), ids.slice(3, 6), ids.slice(6, 9), ids.slice(9)]);
    expect(results).toEqual(ids.map((id) => Buffer.from(`created:${id}`)));
  });

  it("sends an item bigger than 4 MiB alone", async () => {
    const ids = idsInDistinctBuckets(3);
    const executor = new EchoExecutor(false);
    const client = new FerricStoreClient(executor);

    await client.enqueueMany([
      { id: ids[0] ?? "", payload: Buffer.alloc(16) },
      { id: ids[1] ?? "", payload: Buffer.alloc(5 * 1024 * 1024) },
      { id: ids[2] ?? "", payload: Buffer.alloc(16) }
    ], { nowMs: 100, type: "order" });

    expect(executor.calls.map(itemIds)).toEqual([[ids[0]], [ids[1]], [ids[2]]]);
  });

  it("reports a payload the codec cannot encode as a failed batch, as before", async () => {
    const executor = new EchoExecutor(false);
    const client = new FerricStoreClient(executor, { codec: new JsonCodec() });

    const caught = await client.enqueueMany([{ id: "order-1", payload: 1n }], { nowMs: 100, type: "order" })
      .then(() => undefined, (error: unknown) => error);

    expect(caught).toBeInstanceOf(FlowBatchError);
    expect((caught as FlowBatchError).cause).toBeInstanceOf(TypeError);
    expect(executor.calls).toEqual([]);
  });

  it("sends AUTO requests with the auto-partition concurrency bound", async () => {
    const ids = idsInDistinctBuckets(6);
    let active = 0;
    let maxActive = 0;
    const executor: CommandExecutor = {
      async executeCommand(...args: CommandArgument[]): Promise<unknown> {
        active += 1;
        maxActive = Math.max(maxActive, active);
        await new Promise<void>((resolve) => setTimeout(resolve, 5));
        active -= 1;
        return itemIds(args).map((id) => Buffer.from(`created:${id}`));
      }
    };
    const client = new FerricStoreClient(executor);

    const results = await client.enqueueMany(
      ids.map((id) => ({ id })),
      { autoPartitionBatchSize: 1, autoPartitionConcurrency: 2, nowMs: 100, type: "order" }
    );

    expect(maxActive).toBe(2);
    expect(results).toEqual(ids.map((id) => Buffer.from(`created:${id}`)));
  });
});

describe("enqueueMany over a client that routes by key", () => {
  it("keeps one request per auto bucket, so each goes to the member owning it", async () => {
    const ids = idsInDistinctBuckets(4);
    const executor = new EchoExecutor(true);
    const client = new FerricStoreClient(executor, { autoBatch: true });

    const results = await client.enqueueMany(ids.map((id) => ({ id })), { nowMs: 100, type: "order" });

    expect(executor.calls.map((call) => call[1]).sort()).toEqual(ids.map(autoPartitionKeyForId).sort());
    expect(results).toEqual(ids.map((id) => Buffer.from(`created:${id}`)));
  });

  it("sees the routing of the executor behind a reconnecting wrapper", async () => {
    const ids = idsInDistinctBuckets(3);
    const routing = new EchoExecutor(true);
    const direct = new EchoExecutor(false);

    await new FerricStoreClient(new ReconnectingExecutor(async () => routing))
      .enqueueMany(ids.map((id) => ({ id })), { nowMs: 100, type: "order" });
    await new FerricStoreClient(new ReconnectingExecutor(async () => direct))
      .enqueueMany(ids.map((id) => ({ id })), { nowMs: 100, type: "order" });

    expect(routing.calls).toHaveLength(3);
    expect(direct.calls.map((call) => call[1])).toEqual(["AUTO"]);
  });

  it("is what a topology pool reports", async () => {
    const PoolConstructor = TopologyNativeAdapterPool as unknown as new (
      urls: readonly string[],
      options: { endpointPolicy: "any" }
    ) => TopologyNativeAdapterPool;
    const pool = new PoolConstructor(["ferric://127.0.0.1:1"], { endpointPolicy: "any" });

    expect(await routesByKey(pool)).toBe(true);
    await pool.close();
  });
});
