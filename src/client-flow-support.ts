import { Buffer } from "node:buffer";
import {
  append,
  appendBool,
  appendEncoded,
  appendNamedValues,
  appendValueReturn,
  arrayResponse,
  expandManyResponse,
  nowMs,
  parseKvResponse,
  type CommandArgument
} from "./internal.js";
import { flowRecordFromResp, type ChildSpec, type FencingToken, type FlowRecord, type MaxActiveMs } from "./types.js";
import type {
  FlowPolicyOptions,
  HistoryOptions
} from "./client-options.js";
import {
  appendFlowStatePolicy,
  appendNamedCounts,
  appendPayloadRead,
  appendPolicyMode,
  appendRetryPolicy,
  isRecordLike
} from "./client-helpers.js";
import { FlowBatchError, confirmedFlowBatchItems } from "./client-errors.js";
import { FerricStoreFlowQueryClient } from "./client-flow-query.js";
import {
  flowForkArgs,
  flowForkCancelResult,
  flowForkGroup,
  flowForkResult,
  type FlowForkCancelResult,
  type FlowForkGroup,
  type FlowForkOptions,
  type FlowForkResult
} from "./flow-fork.js";
import { executeProducerWriteWithBackpressure } from "./producer-backpressure.js";
import {
  assertFlowPolicyGeneration,
  assertMaxReleases,
  flowPolicySnapshotFromResp,
  type FlowPolicySnapshot
} from "./flow-policy.js";

/**
 * @internal
 *
 * The methods that read Flows, go back in time, start children and set policies. Use them through
 * {@link FerricStoreClient}.
 *
 * @example Look at a Flow
 * ```ts
 * const order = await client.get("order-1001");
 * ```
 */
export class FerricStoreFlowSupportClient extends FerricStoreFlowQueryClient {
  /**
   * Puts a finished or waiting Flow back to an earlier point of its history, to do it again from
   * there.
   *
   * Use it after you have fixed the reason for a failure. The state and the values are those of
   * that event. Not possible while a worker holds the Flow, and not for parents and children.
   *
   * @param id - The Flow's id.
   * @param options - The event to go back to. `toEvent` is required by the server, although the
   *   type allows leaving it out.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link FlowNotFoundError} when there is no such Flow or no such event.
   * @throws {@link FlowWrongStateError} when it is not in `expectState`.
   * @throws {@link FerricStoreError} when it is held, or belongs to a family of Flows.
   *
   * @example Repeat a failed order from the step before the failure
   * ```ts
   * const events = await client.history("order-1001") as [Buffer, { event: Buffer }][];
   * const created = events.find(([, fields]) => String(fields.event) === "created");
   * if (created) {
   *   await client.rewind("order-1001", {
   *     toEvent: String(created[0]),
   *     expectState: "failed",
   *     reason: "address corrected"
   *   });
   * }
   * ```
   */
  async rewind(id: string, options: {
    /** The Flow's partition, when it was made with one. */
    partitionKey?: string;
    /** The id of the event to go back to, from {@link history}, such as `1770000000000-3`. */
    toEvent?: string;
    /** Go back only if the Flow is in this state now, such as `failed`. Not checked by default. */
    expectState?: string;
    /** Why. Kept in the history. */
    reason?: unknown;
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
    /** `true` reads the Flow back and returns it, for one more request. */
    returnRecord?: boolean;
  } = {}): Promise<FlowRecord | Buffer | unknown> {
    const partitionKey = options.partitionKey;
    const returnRecord = options.returnRecord === true;
    const args: CommandArgument[] = ["FLOW.REWIND", id, "NOW", options.nowMs ?? nowMs()];
    append(args, "PARTITION", partitionKey);
    append(args, "TO_EVENT", options.toEvent);
    append(args, "EXPECT_STATE", options.expectState);
    appendEncoded(args, "REASON", this.codec, options.reason);
    const response = await this.commandArgs(args);
    if (returnRecord) {
      return await this.recordOrGet(response, id, partitionKey);
    }
    return response;
  }

  /**
   * Copies a Flow as it stood at some event into new, separate runs, to try another way.
   *
   * The Flow itself does not change. Workers find the copies only when they claim with the same
   * `forkGroup` and `forkArm`, so real work and experiments do not mix. Copies are kept for 7 days
   * by default. Needs server 0.12.25 or newer.
   *
   * @param id - The Flow to copy.
   * @param options - The event to start from, the experiment's name, the variant's name, and how
   *   many copies.
   * @returns The ids of the copies, in {@link FlowForkResult.ids}, and what they were made from.
   * @throws {@link FlowNotFoundError} when there is no such Flow or no such event.
   *
   * @example Try a new prompt on a finished summary, five times
   * ```ts
   * const events = await client.history("summary-7") as [Buffer, unknown][];
   * const { ids } = await client.fork("summary-7", {
   *   toEvent: String(events[0]?.[0]),
   *   group: "shorter-prompt",
   *   arm: "prompt-b",
   *   count: 5
   * });
   * console.log(ids);
   * ```
   */
  async fork(id: string, options: FlowForkOptions): Promise<FlowForkResult> {
    return flowForkResult(await this.commandArgs(flowForkArgs(id, options)));
  }

  /**
   * Shows how the copies of one experiment are doing.
   *
   * @param group - The name given to {@link fork}.
   * @returns Each arm with its type, how many copies are in which state, and the copies themselves.
   *   No arms when there is no such group.
   *
   * @example Compare two prompts
   * ```ts
   * const { arms } = await client.forkGet("shorter-prompt");
   * for (const [arm, { counts }] of Object.entries(arms)) console.log(arm, counts);
   * ```
   */
  async forkGet(group: string): Promise<FlowForkGroup> {
    return flowForkGroup(await this.commandArgs(["FLOW.FORK.GET", group]));
  }

  /**
   * Calls off all copies of one experiment that have not ended yet.
   *
   * @param group - The name given to {@link fork}.
   * @param options - Why.
   * @returns The copies that were cancelled, how many had ended before, and those that could not be
   *   cancelled. Call it again for these.
   *
   * @example Stop an experiment that costs too much
   * ```ts
   * await client.forkCancel("shorter-prompt", { reason: "over budget" });
   * ```
   */
  async forkCancel(group: string, options: {
    /** Why. Kept in the history of each copy. */
    reason?: string;
  } = {}): Promise<FlowForkCancelResult> {
    const args: CommandArgument[] = ["FLOW.FORK.CANCEL", group];
    append(args, "REASON", options.reason);
    return flowForkCancelResult(await this.commandArgs(args));
  }

  /**
   * Reads one Flow: where it is, who holds it, and what was stored with it.
   *
   * The payload, result and error themselves are not sent unless you ask.
   *
   * @typeParam TPayload - The payload's type after decoding. It is not checked.
   * @param id - The Flow's id.
   * @param options - The partition, and what to bring along.
   * @returns The Flow, or `undefined` when there is none with that id in that partition.
   *
   * @example Show a customer where the order is
   * ```ts
   * const order = await client.get<{ sku: string }>("order-1001", { payload: true });
   * if (!order) console.log("no such order");
   * else console.log(order.runState ?? order.state, order.payload?.sku, order.result);
   * ```
   */
  async get<TPayload = unknown>(id: string, options: {
    /** The Flow's partition. A Flow made with one is not found without it. */
    partitionKey?: string;
    /** The same as `payload: true`. */
    full?: boolean;
    /**
     * `true` also brings the payload, and the result or error of a Flow that has ended. `false` by
     * default.
     */
    payload?: boolean;
    /**
     * Leave out a payload, result or error larger than this and say its size, in bytes. 65,536 by
     * default, which is also the most. Read larger ones with {@link FerricStoreClient.valueMGet}.
     */
    payloadMaxBytes?: number;
    /** The named values to bring along, by name. None by default. */
    values?: readonly string[];
    /** Leave out a named value larger than this, in bytes. */
    valueMaxBytes?: number;
  } = {}): Promise<FlowRecord<TPayload> | undefined> {
    const args: CommandArgument[] = ["FLOW.GET", id];
    append(args, "PARTITION", options.partitionKey);
    appendBool(args, "FULL", options.full);
    appendPayloadRead(args, options.payload, options.payloadMaxBytes);
    appendValueReturn(args, { values: options.values, valueMaxBytes: options.valueMaxBytes });
    const response = await this.commandArgs(args);
    if (response == null) {
      return undefined;
    }
    return flowRecordFromResp<TPayload>(response, this.codec);
  }

  /**
   * Counts the Flows of a type that are waiting, running and finished.
   *
   * It sees only Flows that were made without a partition, and only the states that every type has:
   * a Flow that waits in a state of your own, such as `charge`, is in none of the numbers. For the
   * others use {@link stats}.
   *
   * @param type - The kind of work.
   * @returns The numbers as `queued`, `running`, `completed`, `failed`, `cancelled` and `inflight`,
   *   which is how many a worker holds.
   *
   * @example Is the queue growing?
   * ```ts
   * const { queued, running } = await client.info("email");
   * console.log(`${queued} waiting, ${running} at work`);
   * ```
   */
  async info(type: string): Promise<Record<string, unknown>> {
    return parseKvResponse(await this.command("FLOW.INFO", type));
  }

  /**
   * Reads what happened to a Flow: every claim, step, retry and signal, with times and workers.
   *
   * Use it to find out why something took long or failed. Queries with `FROM events` in
   * {@link query} read the same events.
   *
   * @param id - The Flow's id.
   * @param options - Which events, how many, and in which order.
   * @returns One `[event id, fields]` pair for each event, the oldest first. Ids and texts are
   *   bytes; use `String(value)`. Over HTTP the fields are a `Map` with bytes as keys, over a
   *   native connection a plain object. An empty list when there is no such Flow.
   *
   * @example Print the story of an order
   * ```ts
   * for (const [id, fields] of await client.history("order-1001") as [Buffer, Record<string, unknown>][]) {
   *   console.log(String(id), String(fields.event), String(fields.worker ?? ""));
   * }
   * ```
   */
  async history(id: string, options: HistoryOptions = {}): Promise<unknown[]> {
    const args: CommandArgument[] = ["FLOW.HISTORY", id];
    append(args, "PARTITION", options.partitionKey);
    append(args, "COUNT", options.count);
    append(args, "FROM_EVENT", options.fromEvent);
    append(args, "TO_EVENT", options.toEvent);
    append(args, "FROM_MS", options.fromMs);
    append(args, "TO_MS", options.toMs);
    append(args, "FROM_VERSION", options.fromVersion);
    append(args, "TO_VERSION", options.toVersion);
    appendBool(args, "REV", options.rev);
    append(args, "EVENT", options.event);
    append(args, "WORKER", options.worker);
    appendBool(args, "INCLUDE_COLD", options.includeCold);
    appendBool(args, "CONSISTENT_PROJECTION", options.consistentProjection);
    appendBool(args, "VALUES", options.values);
    append(args, "PAYLOAD_MAX_BYTES", options.payloadMaxBytes);
    return arrayResponse(await this.commandArgs(args));
  }

   /**
    * Starts smaller Flows for a claimed parent, and lets the parent wait until they are done.
    *
    * Use it to split work over many workers. The parent goes to `waitState`, which no worker
    * claims, so nobody is kept busy; when the children are done the server moves it to `success` or
    * `failure`, and a worker of that state reads {@link childResults}. In a workflow handler return
    * {@link waitForChildren} instead.
    *
    * @param parentId - The parent's id. You hold it.
    * @param children - The Flows to start, up to 100,000. An id and a type each.
    * @param options - The parent's partition and tokens, and what to wait for. The server requires
    *   `partitionKey`, `fencingToken`, `success`, `failure` and, unless `wait` is `"none"`,
    *   `waitState`.
    * @returns The server's answer, the bytes `OK`. Spawning the same group with the same children
    *   again is answered the same and starts nothing.
    * @throws {@link FlowAlreadyExistsError} when a child's id is taken.
    * @throws {@link StaleLeaseError} when you no longer hold the parent.
    * @throws {@link FerricStoreError} when the group exists with other children, or a required
    *   option is missing.
    *
    * @example Encode a film in three sizes, then join the results
    * ```ts
    * await client.spawnChildren(film.id, ["480p", "720p", "1080p"].map((size) => (
    *   { id: `${film.id}:${size}`, type: "encode", payload: { size } }
    * )), {
    *   ...film,
    *   fromState: "running",
    *   waitState: "waiting-for-sizes",
    *   success: "publish",
    *   failure: "clean-up"
    * });
    * ```
    */
   async spawnChildren(parentId: string, children: ChildSpec[], options: {
    /**
     * A name for this group of children, up to 128 bytes. `"default"` by default; give one when a
     * parent starts several groups.
     */
    groupId?: string;
    /**
     * The parent's partition. Required by the server, also when it chose the partition: take it
     * from the claimed job. The children go there too, unless they name their own.
     */
    partitionKey?: string;
    /** The parent's lease token, when a worker holds it. */
    leaseToken?: Buffer;
    /** The parent's fencing token. Required by the server. */
    fencingToken?: FencingToken;
    /**
     * `"all"`, the default: wait until every child has ended. `"any"`: until one has completed.
     * `"none"`: do not wait.
     */
    wait?: string;
    /** The state the parent waits in. Choose one that no worker claims. */
    waitState?: string;
    /** The state the parent goes to when it need not wait any longer. */
    success?: string;
    /** The state it goes to when a child fails and that counts. */
    failure?: string;
    /**
     * Only if the parent is in this state: `running` when a worker holds it. Not checked by
     * default.
     */
    fromState?: string;
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
    /**
     * `"fail_parent"`, the default: one failed child sends the parent to `failure`. `"ignore"`: a
     * failed child counts as ended.
     */
    onChildFailed?: string;
    /**
     * What happens when the parent ends first. `"cancel_children"`, the default, or
     * `"abandon_children"`, which lets them go on.
     */
    onParentClosed?: string;
    /**
     * Give up on each child this long after it was made, in milliseconds, or `"infinity"`. It ends
     * when a worker next claims its type, or within ten minutes.
     */
    maxActiveMs?: MaxActiveMs;
    /** Named values to give to every child, each encoded by the codec. */
    values?: Record<string, unknown>;
    /**
     * Named values for every child that point at bytes stored in the same partition. Store a large
     * input once and share it this way.
     */
    valueRefs?: Record<string, string>;
  } = {}): Promise<unknown> {
    if (children.length === 0) throw new TypeError("spawnChildren children must be non-empty");
    let extendedItems = false;
    let mixed = false;
    for (let index = 0; index < children.length; index += 1) {
      const child = children[index];
      if (!Object.hasOwn(children, index) || child == null) {
        throw new TypeError("spawnChildren children must be dense");
      }
      if (child.values != null || child.valueRefs != null) extendedItems = true;
      if (child.partitionKey != null) mixed = true;
    }
    const args: CommandArgument[] = [
      "FLOW.SPAWN_CHILDREN",
      parentId,
      "GROUP",
      options.groupId ?? "default",
      "WAIT",
      options.wait ?? "all",
      "NOW",
      options.nowMs ?? nowMs()
    ];
    append(args, "PARTITION", options.partitionKey);
    append(args, "LEASE_TOKEN", options.leaseToken);
    append(args, "FENCING", options.fencingToken);
    append(args, "WAIT_STATE", options.waitState);
    append(args, "SUCCESS", options.success);
    append(args, "FAILURE", options.failure);
    append(args, "FROM_STATE", options.fromState);
    append(args, "ON_CHILD_FAILED", options.onChildFailed);
    append(args, "ON_PARENT_CLOSED", options.onParentClosed);
    append(args, "MAX_ACTIVE_MS", options.maxActiveMs);
    appendNamedValues(args, this.codec, options);
    if (extendedItems) {
      args.push("ITEMS_EXT", children.length);
      for (const child of children) {
        args.push(child.id, child.partitionKey ?? "-", child.type, this.codec.encode(child.payload));
        appendNamedCounts(args, this.codec, child.values ?? {}, child.valueRefs ?? {});
      }
    } else {
      args.push("ITEMS");
      if (mixed) {
        args.push("MIXED");
      }
      for (const child of children) {
        if (mixed) {
          if (child.partitionKey == null) {
            throw new Error("mixed spawnChildren children require partitionKey");
          }
          args.push(child.id, child.partitionKey, child.type, this.codec.encode(child.payload));
        } else {
          args.push(child.id, child.type, this.codec.encode(child.payload));
        }
      }
    }
    return await this.commandArgs(args);
  }

  /**
   * Sets the rules for a type: retries, one-at-a-time states, time limits and how long Flows are
   * kept.
   *
   * Call it when your program starts; it is safe to repeat. By default only what you name is
   * changed. Rules hold for Flows that are already there too, except where the option says
   * otherwise.
   *
   * @param type - The kind of work.
   * @param options - The rules.
   * @returns The whole policy after the change, with its new `generation`.
   * @throws {@link StalePolicyGenerationError} when `expectedGeneration` is given and somebody
   *   changed the policy since. Read it again.
   * @throws `TypeError` for options that do not go together, such as `mode` without `state`.
   *
   * @example Five patient retries, then hand the order to a person
   * ```ts
   * await client.installPolicy("order", {
   *   retry: { maxRetries: 5, backoff: "exponential", baseMs: 2_000, maxMs: 60_000, exhaustedTo: "needs-help" }
   * });
   * ```
   */
  async installPolicy(type: string, options: FlowPolicyOptions = {}): Promise<FlowPolicySnapshot> {
    const args: CommandArgument[] = ["FLOW.POLICY.SET", type];
    const expectedGeneration = Object.hasOwn(options, "expectedGeneration")
      ? options.expectedGeneration
      : undefined;
    const replace = Object.hasOwn(options, "replace") ? options.replace : undefined;
    if (expectedGeneration != null) assertFlowPolicyGeneration(expectedGeneration);
    if (replace != null && typeof replace !== "boolean") {
      throw new TypeError("replace must be a boolean");
    }
    append(args, "EXPECTED_GENERATION", expectedGeneration);
    appendBool(args, "REPLACE", replace);
    if (options.indexedAttributes != null) {
      args.push("INDEXED_ATTRIBUTES", JSON.stringify(options.indexedAttributes));
    }
    append(args, "INDEXED_STATE_META", options.indexedStateMeta);
    append(args, "MAX_ACTIVE_MS", options.maxActiveMs);
    if (options.maxReleases != null) assertMaxReleases(options.maxReleases);
    append(args, "MAX_RELEASES", options.maxReleases);
    if (options.state == null) append(args, "RETENTION_TTL_MS", options.retentionTtlMs);
    append(args, "STATE", options.state);
    appendPolicyMode(args, options.state, options.mode);
    if (options.retry != null) {
      appendRetryPolicy(args, options.retry);
    }
    if (options.state != null) append(args, "RETENTION_TTL_MS", options.retentionTtlMs);
    for (const [state, policy] of Object.entries(options.states ?? {})) {
      args.push("STATE", state);
      appendFlowStatePolicy(args, policy);
    }
    return flowPolicySnapshotFromResp(await this.commandArgs(args));
  }

  /**
   * Reads the rules of a type.
   *
   * @param type - The kind of work.
   * @param options - One state, or the whole type.
   * @returns The policy. For a type without one: the server's defaults, with `generation` 0.
   *
   * @example How often is a payment tried?
   * ```ts
   * const policy = await client.policyGet("payment", { state: "charge" });
   * console.log(policy.generation, policy.retry);
   * ```
   */
  async policyGet(type: string, options: {
    /** Only what holds in this state. The whole policy by default. */
    state?: string;
  } = {}): Promise<FlowPolicySnapshot> {
    const args: CommandArgument[] = ["FLOW.POLICY.GET", type];
    append(args, "STATE", options.state);
    return flowPolicySnapshotFromResp(await this.commandArgs(args));
  }

  /**
   * Removes Flows whose retention is over, now and not at the server's next round. It also ends the
   * Flows that ran past their `maxActiveMs`.
   *
   * The server does this by itself. Call it in tests, or to free space at once. It removes at most
   * 100 at a time.
   *
   * @returns The numbers of what was removed, as `flows`, `history` and `values`, and of Flows that
   *   ran out of time, as `active_timeouts`. `more?` is true when there is more to do.
   *
   * @example Remove everything that is due for removal
   * ```ts
   * let round = await client.retentionCleanup();
   * while (round["more?"] === true) round = await client.retentionCleanup();
   * ```
   */
  async retentionCleanup(): Promise<Record<string, unknown>> {
    return parseKvResponse(await this.command("FLOW.RETENTION_CLEANUP"));
  }

  /**
   * Sends a write that makes Flows, and repeats it while the server is overloaded. For the SDK's
   * own use.
   *
   * @param args - The command and its arguments.
   * @returns The server's answer.
   * @throws {@link OverloadedError} when all repeats were refused.
   */
  protected async executeProducerWrite(args: CommandArgument[]): Promise<unknown> {
    return await executeProducerWriteWithBackpressure(
      async () => await this.commandArgs(args),
      this.backpressure,
      this.closeSignal
    );
  }

  /**
   * Turns an answer into a Flow, and reads the Flow when the answer is only `OK`. For the SDK's own
   * use.
   *
   * @param response - The server's answer.
   * @param id - The Flow's id.
   * @param partitionKey - Its partition, when it was made with one.
   * @returns The Flow.
   * @throws {@link FerricStoreError} when it is gone.
   */
  protected async recordOrGet(response: unknown, id: string, partitionKey: string | undefined): Promise<FlowRecord> {
    if (isRecordLike(response)) {
      return flowRecordFromResp(response, this.codec);
    }
    const record = await this.get(id, { partitionKey });
    if (record == null) {
      throw new Error(`Flow ${id} was not returned and could not be loaded`);
    }
    return record;
  }

  /**
   * Turns a list of Flows in an answer into records, and leaves any other answer alone. For the
   * SDK's own use.
   *
   * @param value - The server's answer.
   * @returns The records, or the answer itself.
   */
  protected recordsOrResponse(value: unknown): unknown[] | unknown {
    if (Array.isArray(value) && value.every(isRecordLike)) {
      return this.records(value);
    }
    return value;
  }

  /**
   * Makes the error for a batch that is too large to be stored as a whole. For the SDK's own use.
   *
   * @param operation - The method's name, for the message.
   * @returns The error. It is not thrown here.
   */
  protected flowManyLimitError(operation: string): Error {
    return new Error(
      `${operation} accepts at most ${this.flowManyBatchLimit.toLocaleString("en-US")} items unless independent=true allows safe chunking`
    );
  }

  /**
   * Sends a large independent batch in several requests. For the SDK's own use.
   *
   * @typeParam T - The items' type.
   * @param operation - The method's name, for error messages.
   * @param items - All items.
   * @param capture - Copies one item, so that later changes by the caller do not matter.
   * @param execute - Sends one part.
   * @returns One entry for each item, in order.
   * @throws {@link FlowBatchError} when a part failed; the parts before it are done.
   */
  protected async executeIndependentManyChunks<T>(
    operation: string,
    items: readonly T[],
    capture: (item: T) => T,
    execute: (batchItems: T[]) => Promise<unknown[] | unknown>
  ): Promise<unknown[]> {
    const results: unknown[] = [];
    const captured = new Array<T>(items.length);
    for (let index = 0; index < items.length; index += 1) {
      if (!Object.hasOwn(items, index)) throw new TypeError(`${operation} items must be dense`);
      captured[index] = capture(items[index] as T);
    }
    for (let start = 0; start < captured.length; start += this.flowManyBatchLimit) {
      const batchItems = captured.slice(start, start + this.flowManyBatchLimit);
      try {
        const response = await execute(batchItems);
        for (const result of expandManyResponse(response, batchItems.length)) results.push(result);
      } catch (error) {
        throw new FlowBatchError(operation, error, confirmedFlowBatchItems(results));
      }
    }
    return results;
  }

  /**
   * Adds the chosen partitions to a command. For the SDK's own use.
   *
   * @param args - The command to extend.
   * @param options - One partition or several, not both.
   * @throws An `Error` when both are given.
   */
  protected appendPartitionOptions(
    args: CommandArgument[],
    options: { partitionKey?: string; partitionKeys?: string[] }
  ): void {
    if (options.partitionKey != null && options.partitionKeys != null) {
      throw new Error("partitionKey and partitionKeys are mutually exclusive");
    }
    append(args, "PARTITION", options.partitionKey);
    if (options.partitionKeys != null) {
      if (options.partitionKeys.length === 0) {
        throw new Error("partitionKeys must be non-empty");
      }
      args.push("PARTITIONS", options.partitionKeys.length);
      for (let index = 0; index < options.partitionKeys.length; index += 1) {
        const partitionKey = options.partitionKeys[index];
        if (!Object.hasOwn(options.partitionKeys, index) || typeof partitionKey !== "string") {
          throw new TypeError("partitionKeys must be a dense array of strings");
        }
        args.push(partitionKey);
      }
    }
  }
}
