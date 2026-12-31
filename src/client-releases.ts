import { Buffer } from "node:buffer";
import { append, appendBool, type CommandArgument } from "./internal.js";
import type { ReleaseManyOptions, ReleaseOptions } from "./client-options.js";
import { appendClaimedItems, assertManyPartitionMatches } from "./client-helpers.js";
import { FerricStoreArchiveWorkerClient } from "./client-archive-workers.js";
import { snapshotClaimedItem } from "./flow-many-snapshot.js";
import type { ClaimedItem, FlowRecord } from "./types.js";
import { markUnstorableError } from "./unstorable-error.js";

const MAX_REASON_BYTES = 64;

/**
 * The methods that hand claimed Flows back undone. Use them through {@link FerricStoreClient}.
 *
 * @example Give a job back
 * ```ts
 * await client.release(job.id, { ...job, reason: "shutdown" });
 * ```
 */
export class FerricStoreReleaseClient extends FerricStoreArchiveWorkerClient {
  /**
   * Hands a claimed Flow back undone, without counting it as a failed attempt.
   *
   * Use it when the reason is the worker's and not the Flow's: the process stops, or this machine
   * cannot do the work. The Flow returns to the state it was claimed from. For work that failed use
   * {@link retry}. After 100 releases in a row (`maxReleases` in the type's policy) one counts as a
   * failed attempt. Needs ferricstore2 0.2.11 or newer.
   *
   * @param id - The Flow's id.
   * @param options - The claim's tokens, and why.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link StaleLeaseError} when you no longer hold it. Then there is nothing to hand back.
   *
   * @example Leave a video to a worker with a graphics card
   * ```ts
   * const [video] = await client.claimJobs("video", { worker: "encoder-1", limit: 1 });
   * if (video) await client.release(video.id, { ...video, reason: "needs a GPU" });
   * ```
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
      options.fencingToken
    ];
    append(args, "NOW", options.nowMs);
    append(args, "PARTITION", partitionKey);
    append(args, "RUN_AT", options.runAtMs);
    append(args, "REASON", options.reason);
    const response = await this.commandArgs(args);
    if (returnRecord) return await this.recordOrGet(response, id, partitionKey);
    return response;
  }

  /**
   * Hands several claimed Flows back undone, in one request.
   *
   * @param partitionKey - The partition of all of them, or `undefined` when the items name their
   *   own.
   * @param items - The claimed jobs.
   * @param options - Why, and whether each is decided on its own.
   * @returns The bytes `OK`. With `independent: true`, or when some were refused in a batch without
   *   a partition key, one entry for each item: the bytes `ok`, or `["error", message]`. An empty
   *   list for no items.
   * @throws {@link StaleLeaseError} when one lease was lost in a batch for one partition that is
   *   not independent. None is handed back then.
   * @throws {@link FlowBatchError} when an independent batch was sent in several requests and one
   *   of them failed.
   *
   * @example Stop in the middle of a batch
   * ```ts
   * const jobs = await client.claimJobs("email", { worker: "mailer-1", limit: 100 });
   * await client.releaseMany(undefined, jobs, { reason: "shutdown", independent: true });
   * ```
   */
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
      const capturedOptions = { ...options };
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
    append(args, "NOW", options.nowMs);
    appendBool(args, "INDEPENDENT", options.independent);
    appendClaimedItems(args, partitionKey, items, "FLOW.RELEASE_MANY");
    return this.recordsOrResponse(await this.commandArgs(args));
  }
}

/** @internal The server keeps a reason of 1 to 64 bytes. */
export function assertReleaseReason(reason: unknown): asserts reason is string | undefined {
  if (reason == null) return;
  if (typeof reason !== "string") throw markUnstorableError(new TypeError("release reason must be a string"));
  const bytes = Buffer.byteLength(reason, "utf8");
  if (bytes < 1 || bytes > MAX_REASON_BYTES) {
    throw markUnstorableError(new RangeError(`release reason must be 1 to ${MAX_REASON_BYTES} bytes`));
  }
}
