import {
  append,
  appendBool,
  appendEncoded,
  appendNamedValues,
  nowMs,
  type CommandArgument
} from "./internal.js";
import type {
  CancelOptions,
  CompleteManyOptions,
  CompleteOptions,
  FailOptions,
  RetryOptions,
  TransitionOptions
} from "./client-options.js";
import {
  appendAttributeMutations,
  appendClaimedItems,
  appendFencedItems,
  appendStateMeta,
  assertManyPartitionMatches
} from "./client-helpers.js";
import { FerricStoreReleaseClient } from "./client-releases.js";
import {
  snapshotClaimedItem,
  snapshotFencedItem,
  snapshotFlowManyOptions
} from "./flow-many-snapshot.js";
import type { ClaimedItem, FencedItem, FlowRecord, StateMeta } from "./types.js";

/**
 * The methods that move Flows on and finish them. Use them through {@link FerricStoreClient}.
 *
 * @example Finish a job
 * ```ts
 * await client.complete(job.id, { ...job, result: "sent" });
 * ```
 */
export class FerricStoreMutationClient extends FerricStoreReleaseClient {
  /**
   * Moves a claimed Flow to another state, and gives it back for whoever claims that state.
   *
   * Use it when the next step is somebody else's or comes later. To go on with the next step
   * yourself use {@link advance}. A Flow that waits, and that nobody holds, is moved with
   * {@link transitionMany} or a {@link signal}.
   *
   * @param id - The Flow's id.
   * @param options - The state it is in (`running` for a claimed Flow), the state it goes to, and
   *   the claim's tokens.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link StaleLeaseError} when you no longer hold it. Do not repeat the work: another
   *   worker has it.
   * @throws {@link FlowWrongStateError} when it is not in `fromState`.
   *
   * @example Charged: now the warehouse can pack it
   * ```ts
   * await client.transition(job.id, { ...job, fromState: "running", toState: "pack" });
   * ```
   */
  async transition(id: string, options: TransitionOptions): Promise<FlowRecord | Buffer | unknown> {
    const currentNowMs = options.nowMs ?? nowMs();
    const partitionKey = options.partitionKey;
    const returnRecord = options.returnRecord === true;
    const args: CommandArgument[] = [
      "FLOW.TRANSITION",
      id,
      options.fromState,
      options.toState,
      "LEASE_TOKEN",
      options.leaseToken,
      "FENCING",
      options.fencingToken,
      "NOW",
      currentNowMs
    ];
    append(args, "PARTITION", partitionKey);
    appendEncoded(args, "PAYLOAD", this.codec, options.payload);
    append(args, "RUN_AT", options.runAtMs ?? currentNowMs);
    append(args, "PRIORITY", options.priority);
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);
    appendAttributeMutations(args, options);
    const response = await this.commandArgs(args);
    if (returnRecord) {
      return await this.recordOrGet(response, id, partitionKey);
    }
    return response;
  }

  /**
   * Finishes a claimed Flow with success, and stores what came out.
   *
   * A finished Flow is not given out again. The server keeps it for the time of its retention, 7
   * days by default. Sending the same completion twice is safe.
   *
   * @param id - The Flow's id.
   * @param options - The claim's tokens, and a result if there is one.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link StaleLeaseError} when you no longer hold it. Another worker has it, or has
   *   finished it.
   * @throws {@link FerricStoreError} when the Flow has already ended in another way, or ran past
   *   its `maxActiveMs`.
   *
   * @example Store the tracking number
   * ```ts
   * await client.complete(job.id, { ...job, result: { trackingNumber: "1Z999" } });
   * ```
   */
  async complete(id: string, options: CompleteOptions): Promise<FlowRecord | Buffer | unknown> {
    const partitionKey = options.partitionKey;
    const returnRecord = options.returnRecord === true;
    const args: CommandArgument[] = [
      "FLOW.COMPLETE",
      id,
      options.leaseToken,
      "FENCING",
      options.fencingToken,
      "NOW",
      options.nowMs ?? nowMs()
    ];
    append(args, "PARTITION", partitionKey);
    appendEncoded(args, "RESULT", this.codec, options.result);
    appendEncoded(args, "PAYLOAD", this.codec, options.payload);
    append(args, "TTL", options.ttlMs);
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);
    appendAttributeMutations(args, options);
    const response = await this.commandArgs(args);
    if (returnRecord) {
      return await this.recordOrGet(response, id, partitionKey);
    }
    return response;
  }

  /**
   * Finishes several claimed Flows with the same result, in one request.
   *
   * {@link completeJobs} has better defaults for a batch that a worker has claimed.
   *
   * @param partitionKey - The partition of all of them, or `undefined` when the items name their
   *   own.
   * @param items - The claimed jobs.
   * @param options - What to store with each, and whether each is decided on its own.
   * @returns The bytes `OK`. With `independent: true`, or when some were refused in a batch without
   *   a partition key, one entry for each item: the bytes `ok`, or `["error", message]`.
   * @throws {@link StaleLeaseError} when one lease was lost in a batch for one partition that is
   *   not independent. None is finished then.
   * @throws {@link FlowBatchError} when an independent batch was sent in several requests and one
   *   of them failed.
   *
   * @example Finish the parcels of one customer, all or none
   * ```ts
   * const parcels = await client.claimJobs("parcel", { worker: "packer-1", partitionKey: "customer-42" });
   * await client.completeMany("customer-42", parcels, { result: { packed: true } });
   * ```
   */
  async completeMany(
    partitionKey: string | undefined,
    items: ClaimedItem[],
    options: CompleteManyOptions = {}
  ): Promise<unknown[] | unknown> {
    if (items.length === 0) return [];
    assertManyPartitionMatches(partitionKey, items, "FLOW.COMPLETE_MANY");
    if (items.length > this.flowManyBatchLimit) {
      if (options.independent !== true) throw this.flowManyLimitError("completeMany");
      const currentNowMs = options.nowMs ?? nowMs();
      const capturedOptions = snapshotFlowManyOptions(
        { ...options, nowMs: currentNowMs },
        this.codec
      );
      return await this.executeIndependentManyChunks("completeMany", items, snapshotClaimedItem, async (batchItems) => await this.completeMany(
        partitionKey,
        batchItems,
        capturedOptions
      ));
    }
    return this.recordsOrResponse(await this.commandArgs(this.completeManyRequest(partitionKey, items, options)));
  }

  /**
   * Builds the command that finishes a batch. For the SDK's own use.
   *
   * @param partitionKey - The partition of all items, or `undefined` for mixed ones.
   * @param items - The claimed jobs.
   * @param options - What to store with each.
   * @returns The command and its arguments.
   */
  protected completeManyRequest(
    partitionKey: string | undefined,
    items: ClaimedItem[],
    options: CompleteManyOptions
  ): CommandArgument[] {
    const args: CommandArgument[] = ["FLOW.COMPLETE_MANY", partitionKey ?? "MIXED"];
    appendEncoded(args, "RESULT", this.codec, options.result);
    appendEncoded(args, "PAYLOAD", this.codec, options.payload);
    append(args, "TTL", options.ttlMs);
    append(args, "NOW", options.nowMs ?? nowMs());
    appendBool(args, "INDEPENDENT", options.independent);
    if (options.returnOkOnSuccess === true) args.push("RETURN", "OK_ON_SUCCESS");
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);
    appendAttributeMutations(args, options);
    appendClaimedItems(args, partitionKey, items, "FLOW.COMPLETE_MANY");
    return args;
  }

  /**
   * Finishes a claimed batch, each job on its own.
   *
   * One job whose lease was lost does not hold up the others.
   *
   * @param jobs - The jobs from {@link claimJobs} or {@link claimDue}.
   * @param options - What to store with each.
   * @returns The bytes `OK` when all of them worked, else a list with one entry for each job: the
   *   bytes `ok`, or `["error", message]`.
   * @throws {@link FlowBatchError} when the batch was sent in several requests and one of them
   *   failed.
   *
   * @example Finish a batch and notice lost ones
   * ```ts
   * const jobs = await client.claimJobs("email", { worker: "mailer-1", limit: 100 });
   * const answer = await client.completeJobs(jobs);
   * if (Array.isArray(answer)) {
   *   const lost = jobs.filter((_, index) => Array.isArray(answer[index]));
   *   console.warn("another worker has these now", lost.map((job) => job.id));
   * }
   * ```
   */
  async completeJobs(jobs: ClaimedItem[], options: CompleteManyOptions = {}): Promise<unknown[] | unknown> {
    if (jobs.length === 0) return [];
    const firstPartition = jobs[0]?.partitionKey;
    const partitionKey = firstPartition != null && jobs.every((job) => job.partitionKey === firstPartition)
      ? firstPartition
      : undefined;
    return await this.completeMany(partitionKey, jobs, {
      ...options,
      independent: options.independent ?? true,
      returnOkOnSuccess: options.returnOkOnSuccess ?? true
    });
  }

  /**
   * Says that an attempt failed, so that the Flow is tried again later.
   *
   * The server chooses the wait from the type's policy: by default 1 second, doubling up to 30, and
   * after 3 retries the Flow ends as `failed`. For work that was not tried use {@link release}, and
   * for an error that will not go away use {@link fail}.
   *
   * @param id - The Flow's id.
   * @param options - The claim's tokens, what went wrong, and a time if you know a better one.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`. Its state shows whether
   *   it waits again or has failed.
   * @throws {@link StaleLeaseError} when you no longer hold it.
   *
   * @example The mail server did not answer
   * ```ts
   * const email = await client.retry(job.id, {
   *   ...job,
   *   error: { message: "connection timed out" },
   *   returnRecord: true
   * }) as FlowRecord;
   * if (email.state === "failed") console.error("given up on", email.id);
   * ```
   */
  async retry(id: string, options: RetryOptions): Promise<FlowRecord | Buffer | unknown> {
    const partitionKey = options.partitionKey;
    const returnRecord = options.returnRecord === true;
    const args: CommandArgument[] = [
      "FLOW.RETRY",
      id,
      options.leaseToken,
      "FENCING",
      options.fencingToken,
      "NOW",
      options.nowMs ?? nowMs()
    ];
    append(args, "PARTITION", partitionKey);
    appendEncoded(args, "ERROR", this.codec, options.error);
    appendEncoded(args, "PAYLOAD", this.codec, options.payload);
    append(args, "RUN_AT", options.runAtMs);
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);
    appendAttributeMutations(args, options);
    const response = await this.commandArgs(args);
    if (returnRecord) return await this.recordOrGet(response, id, partitionKey);
    return response;
  }

  /**
   * Says that the attempt failed for several claimed Flows, in one request.
   *
   * @param partitionKey - The partition of all of them, or `undefined` when the items name their
   *   own.
   * @param items - The claimed jobs.
   * @param options - The error to store with each, and when to try again.
   * @returns The bytes `OK`. With `independent: true`, or when some were refused in a batch without
   *   a partition key, one entry for each item: the bytes `ok`, or `["error", message]`.
   * @throws {@link StaleLeaseError} when one lease was lost in a batch for one partition that is
   *   not independent. None is changed then.
   * @throws {@link FlowBatchError} when an independent batch was sent in several requests and one
   *   of them failed.
   *
   * @example The whole batch failed because the mail server is down
   * ```ts
   * const jobs = await client.claimJobs("email", { worker: "mailer-1", limit: 100 });
   * await client.retryMany(undefined, jobs, { error: "mail server is down", independent: true });
   * ```
   */
  async retryMany(partitionKey: string | undefined, items: ClaimedItem[], options: {
    /** What went wrong, encoded by the codec and stored with every Flow. */
    error?: unknown;
    /** A new payload for the next attempt. Unchanged by default. */
    payload?: unknown;
    /** Named values to store with all of them, each encoded by the codec. */
    values?: Record<string, unknown>;
    /** Named values that point at bytes stored in the same partition: name to reference. */
    valueRefs?: Record<string, string>;
    /** Names of values to take away. */
    dropValues?: string[];
    /** Names that may replace a value that is there. */
    overrideValues?: string[];
    /** Attributes to set. Others stay as they are. */
    attributesMerge?: Record<string, CommandArgument>;
    /** Names of attributes to remove. */
    attributesDelete?: string[];
    /** Facts about the state they return to. */
    stateMeta?: StateMeta;
    /** Try again at this time, in milliseconds since 1970, in place of the policy's wait. */
    runAtMs?: number;
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
    /**
     * `true` decides each Flow on its own. `false`, the default: all or none, for a batch with one
     * `partitionKey`.
     */
    independent?: boolean;
    /** `true` answers one short `OK` when every Flow worked, in place of a list. */
    returnOkOnSuccess?: boolean;
  } = {}): Promise<unknown[] | unknown> {
    if (items.length === 0) return [];
    assertManyPartitionMatches(partitionKey, items, "FLOW.RETRY_MANY");
    if (items.length > this.flowManyBatchLimit) {
      if (options.independent !== true) throw this.flowManyLimitError("retryMany");
      const currentNowMs = options.nowMs ?? nowMs();
      const capturedOptions = snapshotFlowManyOptions(
        { ...options, nowMs: currentNowMs },
        this.codec
      );
      return await this.executeIndependentManyChunks("retryMany", items, snapshotClaimedItem, async (batchItems) => await this.retryMany(
        partitionKey,
        batchItems,
        capturedOptions
      ));
    }
    const args: CommandArgument[] = ["FLOW.RETRY_MANY", partitionKey ?? "MIXED"];
    appendEncoded(args, "ERROR", this.codec, options.error);
    appendEncoded(args, "PAYLOAD", this.codec, options.payload);
    append(args, "RUN_AT", options.runAtMs);
    append(args, "NOW", options.nowMs ?? nowMs());
    appendBool(args, "INDEPENDENT", options.independent);
    if (options.returnOkOnSuccess === true) args.push("RETURN", "OK_ON_SUCCESS");
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);
    appendAttributeMutations(args, options);
    appendClaimedItems(args, partitionKey, items, "FLOW.RETRY_MANY");
    return this.recordsOrResponse(await this.commandArgs(args));
  }

  /**
   * Ends a claimed Flow without success, now and for good.
   *
   * Use it for errors that another attempt would not cure, such as an address that does not exist.
   * Children waiting for a parent, and parents waiting for a child, are told. {@link rewind} can
   * bring a failed Flow back.
   *
   * @param id - The Flow's id.
   * @param options - The claim's tokens, and what went wrong.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link StaleLeaseError} when you no longer hold it.
   *
   * @example A bad address cannot be cured by waiting
   * ```ts
   * await client.fail(job.id, { ...job, error: { code: "unknown-address" } });
   * ```
   */
  async fail(id: string, options: FailOptions): Promise<FlowRecord | Buffer | unknown> {
    const partitionKey = options.partitionKey;
    const returnRecord = options.returnRecord === true;
    const args: CommandArgument[] = [
      "FLOW.FAIL",
      id,
      options.leaseToken,
      "FENCING",
      options.fencingToken,
      "NOW",
      options.nowMs ?? nowMs()
    ];
    append(args, "PARTITION", partitionKey);
    appendEncoded(args, "ERROR", this.codec, options.error);
    appendEncoded(args, "PAYLOAD", this.codec, options.payload);
    append(args, "TTL", options.ttlMs);
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);
    appendAttributeMutations(args, options);
    const response = await this.commandArgs(args);
    if (returnRecord) return await this.recordOrGet(response, id, partitionKey);
    return response;
  }

  /**
   * Ends several claimed Flows without success, in one request.
   *
   * @param partitionKey - The partition of all of them, or `undefined` when the items name their
   *   own.
   * @param items - The claimed jobs.
   * @param options - The error to store with each.
   * @returns The bytes `OK`. With `independent: true`, or when some were refused in a batch without
   *   a partition key, one entry for each item: the bytes `ok`, or `["error", message]`.
   * @throws {@link StaleLeaseError} when one lease was lost in a batch for one partition that is
   *   not independent. None is changed then.
   * @throws {@link FlowBatchError} when an independent batch was sent in several requests and one
   *   of them failed.
   *
   * @example The campaign was called off while its e-mails were claimed
   * ```ts
   * const jobs = await client.claimJobs("email", { worker: "mailer-1", limit: 100 });
   * await client.failMany(undefined, jobs, { error: "campaign withdrawn", independent: true });
   * ```
   */
  async failMany(partitionKey: string | undefined, items: ClaimedItem[], options: {
    /** What went wrong, encoded by the codec and stored with every Flow. */
    error?: unknown;
    /** A new payload for all of them. Unchanged by default. */
    payload?: unknown;
    /** Named values to store with all of them, each encoded by the codec. */
    values?: Record<string, unknown>;
    /** Named values that point at bytes stored in the same partition: name to reference. */
    valueRefs?: Record<string, string>;
    /** Names of values to take away. */
    dropValues?: string[];
    /** Names that may replace a value that is there. */
    overrideValues?: string[];
    /** Attributes to set. Others stay as they are. */
    attributesMerge?: Record<string, CommandArgument>;
    /** Names of attributes to remove. */
    attributesDelete?: string[];
    /** Facts about the failed state. */
    stateMeta?: StateMeta;
    /** Keep the failed Flows this long from now, in milliseconds, in place of their retention. */
    ttlMs?: number;
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
    /**
     * `true` decides each Flow on its own. `false`, the default: all or none, for a batch with one
     * `partitionKey`.
     */
    independent?: boolean;
    /** `true` answers one short `OK` when every Flow worked, in place of a list. */
    returnOkOnSuccess?: boolean;
  } = {}): Promise<unknown[] | unknown> {
    if (items.length === 0) return [];
    assertManyPartitionMatches(partitionKey, items, "FLOW.FAIL_MANY");
    if (items.length > this.flowManyBatchLimit) {
      if (options.independent !== true) throw this.flowManyLimitError("failMany");
      const currentNowMs = options.nowMs ?? nowMs();
      const capturedOptions = snapshotFlowManyOptions(
        { ...options, nowMs: currentNowMs },
        this.codec
      );
      return await this.executeIndependentManyChunks("failMany", items, snapshotClaimedItem, async (batchItems) => await this.failMany(
        partitionKey,
        batchItems,
        capturedOptions
      ));
    }
    const args: CommandArgument[] = ["FLOW.FAIL_MANY", partitionKey ?? "MIXED"];
    appendEncoded(args, "ERROR", this.codec, options.error);
    appendEncoded(args, "PAYLOAD", this.codec, options.payload);
    append(args, "TTL", options.ttlMs);
    append(args, "NOW", options.nowMs ?? nowMs());
    appendBool(args, "INDEPENDENT", options.independent);
    if (options.returnOkOnSuccess === true) args.push("RETURN", "OK_ON_SUCCESS");
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);
    appendAttributeMutations(args, options);
    appendClaimedItems(args, partitionKey, items, "FLOW.FAIL_MANY");
    return this.recordsOrResponse(await this.commandArgs(args));
  }

  /**
   * Calls a Flow off, whoever holds it.
   *
   * Read the Flow first, because you need its current fencing token; for one that a worker holds
   * you also need the lease token. That worker is not interrupted: its next call for this Flow
   * throws {@link StaleLeaseError}. The Flow's waiting children are cancelled too, unless they were
   * told to go on.
   *
   * @param id - The Flow's id.
   * @param options - The current tokens, and why.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link StaleLeaseError} when the Flow has moved on since you read it. Read it again and
   *   decide anew.
   * @throws {@link FlowNotFoundError} when there is no such Flow in that partition.
   *
   * @example The customer changed their mind
   * ```ts
   * const order = await client.get("order-1001");
   * if (order) {
   *   await client.cancel(order.id, {
   *     fencingToken: order.fencingToken,
   *     leaseToken: order.state === "running" ? order.leaseToken : undefined,
   *     reason: "customer request"
   *   });
   * }
   * ```
   */
  async cancel(id: string, options: CancelOptions): Promise<FlowRecord | Buffer | unknown> {
    const partitionKey = options.partitionKey;
    const returnRecord = options.returnRecord === true;
    const args: CommandArgument[] = ["FLOW.CANCEL", id, "FENCING", options.fencingToken, "NOW", options.nowMs ?? nowMs()];
    append(args, "LEASE_TOKEN", options.leaseToken);
    append(args, "PARTITION", partitionKey);
    appendEncoded(args, "REASON", this.codec, options.reason);
    append(args, "TTL", options.ttlMs);
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);
    appendAttributeMutations(args, options);
    const response = await this.commandArgs(args);
    if (returnRecord) return await this.recordOrGet(response, id, partitionKey);
    return response;
  }

  /**
   * Calls several Flows off with one reason, in one request.
   *
   * @param partitionKey - The partition of all of them, or `undefined` when the items name their
   *   own.
   * @param items - The Flows with their current fencing tokens; those that a worker holds need the
   *   lease token too.
   * @param options - Why, and whether each is decided on its own.
   * @returns The bytes `OK`. With `independent: true`, or when some were refused in a batch without
   *   a partition key, one entry for each item: the bytes `ok`, or `["error", message]`.
   * @throws {@link StaleLeaseError} when one of them has moved on, in a batch for one partition
   *   that is not independent. None is cancelled then.
   * @throws {@link FlowBatchError} when an independent batch was sent in several requests and one
   *   of them failed.
   *
   * @example Cancel everything a customer still has waiting
   * ```ts
   * const waiting = await client.list("order", { partitionKey: "customer-42", state: "queued" });
   * await client.cancelMany("customer-42", waiting, { reason: "account closed", independent: true });
   * ```
   */
  async cancelMany(partitionKey: string | undefined, items: FencedItem[], options: {
    /** Why, encoded by the codec. Read back as each Flow's `error`. */
    reason?: unknown;
    /** Named values to store with all of them, each encoded by the codec. */
    values?: Record<string, unknown>;
    /** Named values that point at bytes stored in the same partition: name to reference. */
    valueRefs?: Record<string, string>;
    /** Names of values to take away. */
    dropValues?: string[];
    /** Names that may replace a value that is there. */
    overrideValues?: string[];
    /** Attributes to set. Others stay as they are. */
    attributesMerge?: Record<string, CommandArgument>;
    /** Names of attributes to remove. */
    attributesDelete?: string[];
    /** Facts about the cancelled state. */
    stateMeta?: StateMeta;
    /** Keep the cancelled Flows this long from now, in milliseconds, in place of their retention. */
    ttlMs?: number;
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
    /**
     * `true` decides each Flow on its own. `false`, the default: all or none, for a batch with one
     * `partitionKey`.
     */
    independent?: boolean;
  } = {}): Promise<unknown[] | unknown> {
    if (items.length === 0) return [];
    assertManyPartitionMatches(partitionKey, items, "FLOW.CANCEL_MANY");
    if (items.length > this.flowManyBatchLimit) {
      if (options.independent !== true) throw this.flowManyLimitError("cancelMany");
      const currentNowMs = options.nowMs ?? nowMs();
      const capturedOptions = snapshotFlowManyOptions(
        { ...options, nowMs: currentNowMs },
        this.codec
      );
      return await this.executeIndependentManyChunks("cancelMany", items, snapshotFencedItem, async (batchItems) => await this.cancelMany(
        partitionKey,
        batchItems,
        capturedOptions
      ));
    }
    const args: CommandArgument[] = ["FLOW.CANCEL_MANY", partitionKey ?? "MIXED"];
    appendEncoded(args, "REASON", this.codec, options.reason);
    append(args, "TTL", options.ttlMs);
    append(args, "NOW", options.nowMs ?? nowMs());
    appendBool(args, "INDEPENDENT", options.independent);
    appendStateMeta(args, options.stateMeta);
    appendNamedValues(args, this.codec, options);
    appendAttributeMutations(args, options);
    appendFencedItems(args, partitionKey, items, "FLOW.CANCEL_MANY", false);
    return this.recordsOrResponse(await this.commandArgs(args));
  }
}
