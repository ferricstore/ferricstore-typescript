import { Buffer } from "node:buffer";
import { append, appendBool, nowMs, type CommandArgument } from "./internal.js";
import type { ReleaseManyOptions, ReleaseOptions } from "./client-options.js";
import { appendClaimedItems, assertManyPartitionMatches } from "./client-helpers.js";
import { FerricStoreFlowSupportClient } from "./client-flow-support.js";
import { snapshotClaimedItem } from "./flow-many-snapshot.js";
import type { ClaimedItem, FlowRecord } from "./types.js";

const MAX_REASON_BYTES = 64;

export class FerricStoreReleaseClient extends FerricStoreFlowSupportClient {
  /**
   * Hand a claimed Flow back with no attempt spent. It returns to the state it
   * ran from, and nothing its old holder still sends is taken.
   * Needs ferricstore2 0.2.11 or newer.
   */
  async release(id: string, options: ReleaseOptions): Promise<FlowRecord | Buffer | unknown> {
    assertReleaseReason(options.reason);
    const partitionKey = options.partitionKey;
    const returnRecord = options.returnRecord === true;
    const args: CommandArgument[] = [
      "FLOW.RELEASE",
      id,
      options.leaseToken,
      "FENCING",
      options.fencingToken,
      "NOW",
      options.nowMs ?? nowMs()
    ];
    append(args, "PARTITION", partitionKey);
    append(args, "RUN_AT", options.runAtMs);
    append(args, "REASON", options.reason);
    const response = await this.commandArgs(args);
    if (returnRecord) return await this.recordOrGet(response, id, partitionKey);
    return response;
  }

  /** Hand claimed Flows back in one request. Needs ferricstore2 0.2.11 or newer. */
  async releaseMany(
    partitionKey: string | undefined,
    items: ClaimedItem[],
    options: ReleaseManyOptions = {}
  ): Promise<unknown[] | unknown> {
    assertReleaseReason(options.reason);
    if (items.length === 0) return [];
    assertManyPartitionMatches(partitionKey, items, "FLOW.RELEASE_MANY");
    if (items.length > this.flowManyBatchLimit) {
      if (options.independent !== true) throw this.flowManyLimitError("releaseMany");
      const capturedOptions = { ...options, nowMs: options.nowMs ?? nowMs() };
      return await this.executeIndependentManyChunks(
        "releaseMany",
        items,
        snapshotClaimedItem,
        async (batchItems) => await this.releaseMany(partitionKey, batchItems, capturedOptions)
      );
    }
    const args: CommandArgument[] = ["FLOW.RELEASE_MANY", partitionKey ?? "MIXED"];
    append(args, "RUN_AT", options.runAtMs);
    append(args, "REASON", options.reason);
    append(args, "NOW", options.nowMs ?? nowMs());
    appendBool(args, "INDEPENDENT", options.independent);
    appendClaimedItems(args, partitionKey, items, "FLOW.RELEASE_MANY");
    return this.recordsOrResponse(await this.commandArgs(args));
  }
}

/** @internal The server keeps a reason of 1 to 64 bytes. */
export function assertReleaseReason(reason: unknown): asserts reason is string | undefined {
  if (reason == null) return;
  if (typeof reason !== "string") throw new TypeError("release reason must be a string");
  const bytes = Buffer.byteLength(reason, "utf8");
  if (bytes < 1 || bytes > MAX_REASON_BYTES) {
    throw new RangeError(`release reason must be 1 to ${MAX_REASON_BYTES} bytes`);
  }
}
