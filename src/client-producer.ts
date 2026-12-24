import { Buffer } from "node:buffer";
import { finitePositiveInteger } from "./auto-batch.js";
import { FerricStoreClaimClient } from "./client-claims.js";
import { confirmedFlowBatchItems, FlowBatchError } from "./client-errors.js";
import { assertDenseCreateItems, autoBatchGroups, groupAutoPartitionItems } from "./client-grouping.js";
import { snapshotCreateItem, snapshotFlowManyOptions } from "./flow-many-snapshot.js";
import { encodeFlowValue } from "./flow-value-snapshot.js";
import {
  appendAttributes,
  appendNamedCounts,
  appendStateMeta,
  sharedCreateManyAttributes,
  sharedCreateManyStateMeta
} from "./client-helpers.js";
import type { CreateManyOptions, CreateOptions } from "./client-options.js";
import {
  append,
  appendBool,
  appendEncoded,
  appendNamedValues,
  expandManyResponse,
  nowMs,
  type CommandArgument
} from "./internal.js";
import type { CreateItem, FlowRecord } from "./types.js";

/**
 * The methods that make new Flows. Use them through {@link FerricStoreClient}.
 *
 * @example Put one e-mail into the queue
 * ```ts
 * await client.enqueue("email-1", { type: "email", payload: { to: "ada@example.com" } });
 * ```
 */
export class FerricStoreProducerClient extends FerricStoreClaimClient {
  /**
   * Makes a Flow: a unit of work that the server keeps until a worker has finished it.
   *
   * When the call returns, the Flow is stored on disk and survives a restart. When the server says
   * it is overloaded, the client waits and tries again by itself; see {@link BackpressurePolicy}.
   *
   * @param id - Your name for it, up to 256 bytes, such as the order's number. It is unique within
   *   its partition, so an id made from the order also stops a second Flow for the same order.
   * @param options - Its type and state, its input, and when it is due. Only `type` is required.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link FlowAlreadyExistsError} when the id is taken. With `idempotent: true` that is
   *   accepted if the content is the same.
   * @throws {@link FerricStoreError} with "ERR flow idempotency conflict" when `idempotent` is set
   *   and the content differs.
   * @throws {@link OverloadedError} when the server still has no room after all repeats. Slow down,
   *   and send it again later.
   *
   * @example Safe to call twice, for example when a webhook is delivered again
   * ```ts
   * await client.create("order-1001", {
   *   type: "order",
   *   state: "charge",
   *   payload: { sku: "book-7", quantity: 2 },
   *   idempotent: true
   * });
   * ```
   */
  async create(id: string, options: CreateOptions): Promise<FlowRecord | Buffer | unknown> {
    const currentNowMs = options.nowMs ?? nowMs();
    const partitionKey = options.partitionKey;
    const returnRecord = options.returnRecord === true;
    const args: CommandArgument[] = [
      "FLOW.CREATE",
      id,
      "TYPE",
      options.type,
      "STATE",
      options.state ?? "queued",
      "NOW",
      currentNowMs
    ];
    append(args, "PARTITION", partitionKey);
    appendEncoded(args, "PAYLOAD", this.codec, options.payload);
    append(args, "PARENT_FLOW_ID", options.parentFlowId);
    append(args, "ROOT_FLOW_ID", options.rootFlowId);
    append(args, "CORRELATION_ID", options.correlationId);
    append(args, "RUN_AT", options.runAtMs ?? currentNowMs);
    append(args, "PRIORITY", options.priority);
    appendBool(args, "IDEMPOTENT", options.idempotent);
    append(args, "RETENTION_TTL_MS", options.retentionTtlMs);
    append(args, "MAX_ACTIVE_MS", options.maxActiveMs);
    appendAttributes(args, options.attributes);
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);

    const response = await this.executeProducerWrite(args);
    return returnRecord
      ? await this.recordOrGet(response, id, partitionKey)
      : response;
  }

  /**
   * Makes a Flow in the state `queued`: the same as {@link create} without a state, for plain
   * queues.
   *
   * @param id - Your name for it, unique within its partition.
   * @param options - Its type, its input, and when it is due.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link FlowAlreadyExistsError} when the id is taken.
   *
   * @example Send a reminder tomorrow
   * ```ts
   * await client.enqueue("reminder-7", {
   *   type: "email",
   *   payload: { to: "ada@example.com", template: "reminder" },
   *   runAtMs: Date.now() + 86_400_000
   * });
   * ```
   */
  async enqueue(
    id: string,
    options: Omit<CreateOptions, "state"> & { state?: string }
  ): Promise<FlowRecord | Buffer | unknown> {
    return await this.create(id, { ...options, state: options.state ?? "queued" });
  }

  /**
   * Makes many Flows in the state `queued`, as many as you like in one call.
   *
   * Flows without a partition are spread over the server's partitions and sent in several requests
   * at once, which is the fast way to fill a queue. By default each Flow is decided on its own; see
   * `independent`.
   *
   * @param items - The Flows: an id each, and what differs between them.
   * @param options - What they have in common, such as the type.
   * @returns One entry for each item, in the same order: the bytes `ok`, or `["error", message]`
   *   for one that was refused. An empty list for no items.
   * @throws {@link FlowBatchError} when a request failed after others had worked. Its
   *   `completedItems` say what is stored.
   *
   * @example Fill a queue, and count the e-mails that were there already
   * ```ts
   * const results = await client.enqueueMany(emails, { type: "email" }) as unknown[];
   * const refused = results.filter((result) => Array.isArray(result));
   * console.log(`${results.length - refused.length} added, ${refused.length} refused`);
   * ```
   */
  async enqueueMany(items: CreateItem[], options: CreateManyOptions): Promise<unknown[] | unknown> {
    if (items.length === 0) return [];

    if (options.independent === false) {
      assertDenseCreateItems(items, "enqueueMany");
      if (items.length > this.flowManyBatchLimit) {
        throw new Error(
          `independent=false enqueueMany accepts at most ${this.flowManyBatchLimit.toLocaleString("en-US")} items because splitting would weaken batch semantics`
        );
      }
      return await this.createMany(options.partitionKey, items, {
        ...options,
        independent: false,
        state: options.state ?? "queued"
      });
    }

    if (options.partitionKey != null || items.some((item) => item?.partitionKey != null)) {
      assertDenseCreateItems(items, "enqueueMany");
      const partitionKey = options.partitionKey;
      const createOptions = snapshotFlowManyOptions({
        ...options,
        independent: options.independent ?? true,
        state: options.state ?? "queued"
      }, this.codec);
      if (items.length <= this.flowManyBatchLimit) {
        return await this.createMany(partitionKey, items, createOptions);
      }
      return await this.executeIndependentManyChunks(
        "enqueueMany",
        items,
        (item) => snapshotCreateItem(item, this.codec),
        async (batchItems) => await this.createMany(partitionKey, batchItems, createOptions)
      );
    }

    assertDenseCreateItems(items, "enqueueMany");
    const capturedItems = items.map((item) => snapshotCreateItem(item, this.codec));
    const groupedOptions = snapshotFlowManyOptions({
      ...options,
      independent: options.independent ?? true,
      state: options.state ?? "queued"
    }, this.codec);
    const results = Array<unknown>(items.length);
    const batchSize = Math.min(
      this.flowManyBatchLimit,
      finitePositiveInteger(options.autoPartitionBatchSize, this.flowManyBatchLimit)
    );
    // A client that routes by key sends each auto bucket to its owner; one
    // endpoint takes AUTO requests, and the server gives each item its bucket.
    const groups = await this.routesByKey()
      ? groupAutoPartitionItems(capturedItems)
      : autoBatchGroups(capturedItems, batchSize, (item) => this.createItemBytes(item));
    const concurrency = Math.min(
      groups.length,
      finitePositiveInteger(options.autoPartitionConcurrency, 8)
    );
    let cursor = 0;
    let failure: { readonly error: unknown } | undefined;

    const dispatch = async (): Promise<void> => {
      while (failure == null) {
        const groupIndex = cursor;
        cursor += 1;
        const group = groups[groupIndex];
        if (group == null) return;
        try {
          for (let start = 0; start < group.items.length; start += batchSize) {
            if (failure != null) return;
            const batchItems = group.items.slice(start, start + batchSize);
            const response = await this.createMany(group.bucket, batchItems, groupedOptions);
            const expanded = expandManyResponse(response, batchItems.length);
            for (let resultIndex = 0; resultIndex < expanded.length; resultIndex += 1) {
              const originalIndex = group.indices[start + resultIndex];
              if (originalIndex != null) results[originalIndex] = expanded[resultIndex];
            }
          }
        } catch (error) {
          failure ??= { error };
        }
      }
    };

    await Promise.all(Array.from({ length: concurrency }, dispatch));
    if (failure != null) {
      throw new FlowBatchError("enqueueMany", failure.error, confirmedFlowBatchItems(results));
    }
    return results;
  }

  /**
   * An item's id and value bytes, as an AUTO request carries them; 0 for a
   * value the codec failed to encode, which its request then reports.
   */
  private createItemBytes(item: CreateItem): number {
    try {
      let bytes = Buffer.byteLength(item.id) + encodeFlowValue(this.codec, item.payload).byteLength;
      for (const value of Object.values(item.values ?? {})) bytes += encodeFlowValue(this.codec, value).byteLength;
      return bytes;
    } catch {
      return 0;
    }
  }

  /**
   * Makes many Flows of one type in one request.
   *
   * With a `partitionKey`, and without `independent`, the whole batch is stored or nothing. Use it
   * for Flows that belong together, and {@link enqueueMany} to fill a queue. Without a partition
   * key there is no such promise: a taken id is refused in the answer while the others are stored.
   *
   * @param partitionKey - The partition of all of them. `undefined` when the items name their own,
   *   or when the server should choose.
   * @param items - The Flows: an id each, and what differs between them. Attributes and `stateMeta`
   *   must be the same for all; put them into `options`.
   * @param options - What they have in common, such as the type.
   * @returns The bytes `OK`. With `independent: true`, or when some were refused in a batch without
   *   a partition key, one entry for each item: the bytes `ok`, or `["error", message]`. An empty
   *   list for no items.
   * @throws {@link FlowAlreadyExistsError} when an id is taken in a batch for one partition that is
   *   not independent. Nothing is stored then.
   * @throws {@link FlowBatchError} when an independent batch was sent in several requests and one
   *   of them failed.
   *
   * @example The parcels of one order: all or none
   * ```ts
   * await client.createMany("customer-42", [
   *   { id: "parcel-1", payload: { weight: 2 } },
   *   { id: "parcel-2", payload: { weight: 5 } }
   * ], { type: "parcel", state: "pack" });
   * ```
   */
  async createMany(
    partitionKey: string | undefined,
    items: CreateItem[],
    options: CreateManyOptions
  ): Promise<unknown[] | unknown> {
    if (items.length === 0) return [];
    assertDenseCreateItems(items, "createMany");

    if (partitionKey != null) {
      for (const item of items) {
        if (item.partitionKey != null && item.partitionKey !== partitionKey) {
          throw new Error("createMany item partitionKey does not match batch partitionKey");
        }
      }
    }
    const currentNowMs = options.nowMs ?? nowMs();
    const attributes = sharedCreateManyAttributes(items, options.attributes);
    const stateMeta = sharedCreateManyStateMeta(items, options.stateMeta);
    if (items.length > this.flowManyBatchLimit) {
      if (options.independent !== true) throw this.flowManyLimitError("createMany");
      const capturedOptions = snapshotFlowManyOptions(
        { ...options, attributes, nowMs: currentNowMs, stateMeta },
        this.codec
      );
      return await this.executeIndependentManyChunks(
        "createMany",
        items,
        (item) => snapshotCreateItem(item, this.codec),
        async (batchItems) => await this.createMany(
          partitionKey,
          batchItems,
          capturedOptions
        )
      );
    }
    const mixed = partitionKey == null && items.some((item) => item.partitionKey != null);
    if (mixed && items.some((item) => item.partitionKey == null)) {
      throw new Error("mixed createMany items require partitionKey");
    }
    const auto = partitionKey == null && !mixed;
    const wirePartition = mixed ? "MIXED" : auto ? "AUTO" : partitionKey;
    const args: CommandArgument[] = [
      "FLOW.CREATE_MANY",
      wirePartition,
      "TYPE",
      options.type,
      "STATE",
      options.state ?? "queued",
      "NOW",
      currentNowMs
    ];
    append(args, "RUN_AT", options.runAtMs ?? currentNowMs);
    append(args, "PRIORITY", options.priority);
    appendBool(args, "IDEMPOTENT", options.idempotent);
    appendBool(args, "INDEPENDENT", options.independent);
    append(args, "RETENTION_TTL_MS", options.retentionTtlMs);
    append(args, "MAX_ACTIVE_MS", options.maxActiveMs);
    appendAttributes(args, attributes);
    appendStateMeta(args, stateMeta);

    const extendedItems = items.some((item) => item.values != null || item.valueRefs != null);
    if (extendedItems) {
      args.push("ITEMS_EXT", items.length);
      for (const item of items) {
        const itemValues = { ...(options.values ?? {}), ...(item.values ?? {}) };
        const itemRefs = { ...(options.valueRefs ?? {}), ...(item.valueRefs ?? {}) };
        args.push(item.id, mixed ? item.partitionKey ?? "-" : "-", encodeFlowValue(this.codec, item.payload));
        appendNamedCounts(args, this.codec, itemValues, itemRefs);
      }
    } else {
      appendNamedValues(args, this.codec, options);
      args.push("ITEMS");
      for (const item of items) {
        if (mixed) {
          if (item.partitionKey == null) throw new Error("mixed createMany items require partitionKey");
          args.push(item.id, item.partitionKey, encodeFlowValue(this.codec, item.payload));
        } else {
          args.push(item.id, encodeFlowValue(this.codec, item.payload));
        }
      }
    }

    return this.recordsOrResponse(await this.executeProducerWrite(args));
  }
}
