import { FerricStoreError, InvalidCommandError } from "./errors.js";
import {
  append,
  appendBool,
  appendValueReturn,
  okResponse,
  type CommandArgument
} from "./internal.js";
import type {
  ClaimDueOptions,
  CompleteJobsAndClaimJobsResult,
  CompleteManyOptions,
  ExtendLeaseOptions,
  ReclaimOptions
} from "./client-options.js";
import {
  appendPayloadRead,
  claimDataRequested,
  compactClaimReturnMode,
  completeJobsResultError,
  errorFromUnknown,
  isCompactClaimTuple,
  requiredArrayResponse
} from "./client-helpers.js";
import {
  claimFailure,
  hydrateClaimedRecords,
  snapshotClaimOptions
} from "./client-claim-hydration.js";
import { appendClaimPreference } from "./claim-preference.js";
import { validatePipelineResponse } from "./adapters.js";
import { FerricStoreMutationClient } from "./client-mutations.js";
import {
  CLAIMED_ITEM_WIRE,
  claimedItemFromResp,
  type ClaimedItem,
  type FlowRecord
} from "./types.js";
import { validateFlowBlockMs } from "./flow-block-validation.js";
import { hydrateOmittedPayloads } from "./client-payload-hydration.js";
import { calibrateServerClockFromClaims } from "./client-runtime-meta.js";
import { mapUnsupportedV0218Error } from "./native-feature-gates.js";

type ClaimHydrationOptions = Pick<
  ClaimDueOptions,
  "leaseMs" | "nowMs" | "partitionKey" | "payload" | "payloadMaxBytes" | "valueMaxBytes" | "values"
>;

/**
 * The methods that take work and keep it. Use them through {@link FerricStoreClient}.
 *
 * @example Take up to ten e-mails
 * ```ts
 * const jobs = await client.claimJobs("email", { worker: "mailer-1", limit: 10 });
 * ```
 */
export class FerricStoreClaimClient extends FerricStoreMutationClient {
  /**
   * Takes Flows that are due, together with their payloads, and locks them for you for a while.
   *
   * This is how a worker gets work. A claimed Flow is in the state `running` and nobody else gets
   * it until the lease runs out; finish it with {@link complete}, {@link retry} or {@link fail}, or
   * move it on with {@link transition}. A Flow whose worker disappeared is given out again.
   * {@link QueueWorker} and {@link WorkflowWorker} do all this for you.
   *
   * @param type - The kind of work, as given to {@link create}.
   * @param options - Your name, how many to take, for how long, and from which states and
   *   partitions.
   * @returns The claimed Flows, those with a higher priority first. An empty list when nothing is
   *   due.
   * @throws {@link ClaimHydrationError} when Flows were claimed but reading one of them failed.
   *   Hand its `claimed` ones back.
   * @throws {@link FerricStoreError} when the type's policy limits how many may run at once and
   *   that many do.
   *
   * @example Take one order, do the work, finish it
   * ```ts
   * for (const order of await client.claimDue("order", { worker: "worker-1", leaseMs: 60_000 })) {
   *   console.log("shipping", order.id, order.payload);
   *   await client.complete(order.id, {
   *     leaseToken: order.leaseToken,
   *     fencingToken: order.fencingToken,
   *     partitionKey: order.partitionKey
   *   });
   * }
   * ```
   */
  async claimDue(type: string, options: ClaimDueOptions): Promise<(FlowRecord | ClaimedItem)[]> {
    const request = this.claimDueRequest(type, options);
    let response: unknown;
    try {
      response = await this.commandArgs(request.args);
    } catch (error) {
      if ((request.options.preferStates?.length ?? 0) > 0) {
        mapUnsupportedV0218Error(error, "PREFER_STATES");
      }
      throw error;
    }
    return await this.claimDueResponse(response, type, request.options, request.jobOnly);
  }

  private claimDueRequest(
    type: string,
    options: ClaimDueOptions,
    reusableAfterAwait = false
  ): { readonly args: CommandArgument[]; readonly jobOnly: boolean; readonly options: ClaimDueOptions } {
    const captured = snapshotClaimOptions(options, reusableAfterAwait);
    validateFlowBlockMs(captured.blockMs);
    if (captured.state != null && captured.states != null) {
      throw new Error("state and states are mutually exclusive");
    }
    const jobOnly = captured.jobOnly === true && !claimDataRequested(captured);
    const args: CommandArgument[] = ["FLOW.CLAIM_DUE", type];
    if (captured.states != null) {
      if (captured.states.length === 0) {
        throw new Error("states must be non-empty");
      }
      if (jobOnly) args.push("STATES", captured.states.length);
      for (let index = 0; index < captured.states.length; index += 1) {
        const state = captured.states[index];
        if (!Object.hasOwn(captured.states, index) || typeof state !== "string") {
          throw new TypeError("states must be a dense array of strings");
        }
        if (jobOnly) args.push(state);
        else args.push("STATE", state);
      }
    } else {
      append(args, "STATE", captured.state);
    }

    args.push("WORKER", captured.worker, "LEASE_MS", captured.leaseMs ?? 30_000, "LIMIT", captured.limit ?? 1);
    append(args, "NOW", captured.nowMs);
    this.appendPartitionOptions(args, captured);
    append(args, "PRIORITY", captured.priority);
    if (captured.includeState === true && captured.jobOnly !== true) {
      throw new Error("includeState requires jobOnly=true");
    }
    if (jobOnly) {
      append(args, "RETURN", compactClaimReturnMode(captured.includeState === true, captured.includeAttributes === true));
    } else {
      args.push("RETURN", "RECORDS");
    }
    append(args, "BLOCK", captured.blockMs);
    appendPayloadRead(args, captured.payload, captured.payloadMaxBytes);
    appendValueReturn(args, { values: captured.values, valueMaxBytes: captured.valueMaxBytes });
    appendBool(args, "RECLAIM_EXPIRED", captured.reclaimExpired);
    append(args, "RECLAIM_RATIO", captured.reclaimRatio);
    appendClaimPreference(args, captured);
    if ((captured.forkGroup == null) !== (captured.forkArm == null)) {
      throw new Error("forkGroup and forkArm are set together");
    }
    if (captured.forkGroup != null && (captured.partitionKey != null || captured.partitionKeys != null)) {
      throw new Error("fork claims take the fork group's partition; drop partitionKey");
    }
    append(args, "FORK_GROUP", captured.forkGroup);
    append(args, "ARM", captured.forkArm);

    return { args, jobOnly, options: captured };
  }

  private async claimDueResponse(
    response: unknown,
    type: string,
    options: ClaimHydrationOptions,
    jobOnly: boolean,
    command = "FLOW.CLAIM_DUE"
  ): Promise<(FlowRecord | ClaimedItem)[]> {
    const items = requiredArrayResponse(response, command);
    if (jobOnly) {
      const claimed = this.claimedItems(items, type, command);
      calibrateServerClockFromClaims(this, claimed, options.leaseMs, options.nowMs);
      return claimed;
    }
    if (items.length > 0 && isCompactClaimTuple(items[0])) {
      const claimed = this.claimedItems(items, type, command);
      const hydrated = await hydrateClaimedRecords(
        claimed,
        this.legacyClaimHydrationConcurrency,
        async (job) => {
          const record = await this.get(job.id, {
            full: options.payload ?? true,
            partitionKey: job.partitionKey,
            payload: options.payload,
            payloadMaxBytes: options.payloadMaxBytes,
            valueMaxBytes: options.valueMaxBytes,
            values: options.values
          });
          if (record == null) {
            throw new Error(`Claimed Flow ${job.id} could not be hydrated`);
          }
          return record;
        }
      );
      await hydrateOmittedPayloads(this, hydrated, options);
      calibrateServerClockFromClaims(this, hydrated, options.leaseMs, options.nowMs);
      return hydrated;
    }
    const records = this.records(items);
    await hydrateOmittedPayloads(this, records, options);
    calibrateServerClockFromClaims(this, records, options.leaseMs, options.nowMs);
    return records;
  }

  /**
   * Takes Flows that are due, but brings only their ids and tokens. The fastest way to claim many.
   *
   * Use it when the id tells the worker what to do, or when you ask for the payload only sometimes.
   * {@link claimDue} brings the whole Flow. The limit is 100 by default.
   *
   * @param type - The kind of work.
   * @param options - As for {@link claimDue}. With `payload` or `values` the jobs carry those too.
   * @returns The claimed jobs. An empty list when nothing is due.
   *
   * @example Take a batch and finish it in one request
   * ```ts
   * const jobs = await client.claimJobs("email", { worker: "mailer-1", limit: 100 });
   * for (const job of jobs) await sendEmail(job.id, "Your parcel is on its way");
   * await client.completeJobs(jobs);
   * ```
   */
  async claimJobs(type: string, options: Omit<ClaimDueOptions, "jobOnly">): Promise<ClaimedItem[]> {
    const requestedState = options.state;
    const singleNonReclaimingState = requestedState != null && options.reclaimExpired === false;
    const includeState = options.includeState ?? !singleNonReclaimingState;
    const jobs = (await this.claimDue(type, {
      ...options,
      includeState,
      jobOnly: true,
      limit: options.limit ?? 100
    })) as ClaimedItem[];
    if (!includeState && singleNonReclaimingState) {
      for (const job of jobs) {
        if (job[CLAIMED_ITEM_WIRE] != null) job.runState ??= requestedState;
      }
    }
    return jobs;
  }

  /**
   * Takes over Flows whose worker let the lease run out, and nothing else.
   *
   * A normal claim already does this with a part of its limit, so you need it only for a separate
   * clean-up worker, or to empty a backlog after a crash.
   *
   * @param type - The kind of work.
   * @param options - Your name, how many to take, and for how long.
   * @returns The Flows you now hold. An empty list when none was abandoned.
   *
   * @example Take over after a crash
   * ```ts
   * const abandoned = await client.reclaim("video", { worker: "encoder-2", limit: 10 });
   * console.log(`took over ${abandoned.length} videos`);
   * ```
   */
  async reclaim(type: string, options: ReclaimOptions): Promise<(FlowRecord | ClaimedItem)[]> {
    if ("preferStates" in options && (options as Record<string, unknown>).preferStates != null) {
      throw new TypeError("FLOW.RECLAIM does not support preferStates");
    }
    const captured = snapshotClaimOptions(options);
    if (captured.state != null && captured.state !== "running") {
      throw new Error("FLOW.RECLAIM only supports running state");
    }
    const jobOnly = captured.jobOnly === true && !claimDataRequested(captured);
    const args: CommandArgument[] = [
      "FLOW.RECLAIM",
      type,
      "WORKER",
      captured.worker,
      "LEASE_MS",
      captured.leaseMs ?? 30_000,
      "LIMIT",
      captured.limit ?? 1
    ];
    append(args, "NOW", captured.nowMs);
    this.appendPartitionOptions(args, captured);
    append(args, "PRIORITY", captured.priority);
    if (jobOnly) {
      append(args, "RETURN", compactClaimReturnMode(true, captured.includeAttributes === true));
    } else {
      args.push("RETURN", "RECORDS");
    }
    appendPayloadRead(args, captured.payload, captured.payloadMaxBytes);
    appendValueReturn(args, { values: captured.values, valueMaxBytes: captured.valueMaxBytes });
    appendClaimPreference(args, captured);
    if ((captured.forkGroup == null) !== (captured.forkArm == null)) {
      throw new Error("forkGroup and forkArm are set together");
    }
    append(args, "FORK_GROUP", captured.forkGroup);
    append(args, "ARM", captured.forkArm);
    const response = await this.commandArgs(args);
    return await this.claimDueResponse(response, type, captured, jobOnly, "FLOW.RECLAIM");
  }

  private claimedItems(items: unknown[], type: string, command: string): ClaimedItem[] {
    const claimed = new Array<ClaimedItem>(items.length);
    for (let index = 0; index < items.length; index += 1) {
      if (!Object.hasOwn(items, index)) {
        throw new FerricStoreError(`${command} response item ${index} is missing`, { raw: items });
      }
      claimed[index] = claimedItemFromResp(items[index], this.codec, { type });
    }
    return claimed;
  }

  /**
   * Keeps a claimed Flow for longer, and answers only whether that worked.
   *
   * Call it before the lease runs out, for work that takes longer than expected. The workers of
   * this SDK renew by themselves.
   *
   * @param id - The Flow's id.
   * @param options - The claim's tokens and the new time, with `returnOkOnSuccess: true`.
   * @returns `true` when you hold it for the new time.
   * @throws {@link StaleLeaseError} when the lease had already run out and another worker has the
   *   Flow, or when it was cancelled. Stop working on it.
   *
   * @example Renew while a long upload runs
   * ```ts
   * await client.extendLease(job.id, { ...job, leaseMs: 60_000, returnOkOnSuccess: true });
   * ```
   */
  async extendLease(
    id: string,
    options: ExtendLeaseOptions & { readonly returnOkOnSuccess: true }
  ): Promise<boolean>;
  /**
   * Keeps a claimed Flow for longer, and returns the whole Flow.
   *
   * @param id - The Flow's id.
   * @param options - The claim's tokens and the new time.
   * @returns The Flow. Its tokens are the ones you have.
   * @throws {@link StaleLeaseError} when you no longer hold it. Stop working on it.
   *
   * @example Keep the job for one more minute, counted from now
   * ```ts
   * const order = await client.extendLease(job.id, { ...job, leaseMs: 60_000 });
   * console.log(order.state); // "running"
   * ```
   */
  async extendLease(
    id: string,
    options: ExtendLeaseOptions & { readonly returnOkOnSuccess?: false }
  ): Promise<FlowRecord>;
  /**
   * Keeps a claimed Flow for longer; what it returns depends on `returnOkOnSuccess`.
   *
   * This form is for options that are put together at run time.
   *
   * @param id - The Flow's id.
   * @param options - The claim's tokens and the new time.
   * @returns `true` with `returnOkOnSuccess: true`, else the whole Flow.
   * @throws {@link StaleLeaseError} when you no longer hold it. Stop working on it.
   *
   * @example Options from elsewhere
   * ```ts
   * const options: ExtendLeaseOptions = { ...job, leaseMs: 60_000 };
   * await client.extendLease(job.id, options);
   * ```
   */
  async extendLease(id: string, options: ExtendLeaseOptions): Promise<FlowRecord | boolean>;
  async extendLease(id: string, options: ExtendLeaseOptions): Promise<FlowRecord | boolean> {
    const partitionKey = options.partitionKey;
    const args: CommandArgument[] = [
      "FLOW.EXTEND_LEASE",
      id,
      options.leaseToken,
      "FENCING",
      options.fencingToken,
      "LEASE_MS",
      options.leaseMs
    ];
    append(args, "NOW", options.nowMs);
    append(args, "PARTITION", partitionKey);
    const wantsOkResponse = options.returnOkOnSuccess === true;
    const ownsOkResponseProbe = wantsOkResponse && this.extendLeaseOkResponseSupport == null;
    const requestOkResponse = wantsOkResponse && this.extendLeaseOkResponseSupport !== false
      && this.extendLeaseOkResponseSupport !== "probing";
    if (ownsOkResponseProbe) this.extendLeaseOkResponseSupport = "probing";
    if (requestOkResponse) {
      args.push("RETURN", "OK_ON_SUCCESS");
    }
    let legacyResponse = !requestOkResponse;
    let response: unknown;
    try {
      response = await this.commandArgs(args);
    } catch (error) {
      if (!requestOkResponse || !(error instanceof InvalidCommandError)) {
        if (ownsOkResponseProbe && this.extendLeaseOkResponseSupport === "probing") {
          this.extendLeaseOkResponseSupport = undefined;
        }
        throw error;
      }

      // RETURN was added after FLOW.EXTEND_LEASE. A syntax rejection cannot
      // have mutated the lease, so retry the legacy form once and remember the
      // capability to keep subsequent renewals on the single-request path.
      this.extendLeaseOkResponseSupport = false;
      legacyResponse = true;
      response = await this.commandArgs(args.slice(0, -2));
    }
    if (wantsOkResponse) {
      if (!legacyResponse) {
        let ok: boolean;
        try {
          ok = okResponse(response);
        } catch (error) {
          if (ownsOkResponseProbe && this.extendLeaseOkResponseSupport === "probing") {
            this.extendLeaseOkResponseSupport = undefined;
          }
          throw error;
        }
        if (this.extendLeaseOkResponseSupport !== false) {
          this.extendLeaseOkResponseSupport = true;
        }
        return ok;
      }
      await this.recordOrGet(response, id, partitionKey);
      return true;
    }
    const record = await this.recordOrGet(response, id, partitionKey);
    calibrateServerClockFromClaims(this, [record], options.leaseMs, options.nowMs);
    return record;
  }

  /**
   * Finishes one batch and claims the next in one go, which saves a busy worker a round trip.
   *
   * Failures are not thrown but returned beside the newly claimed jobs, because you hold the leases
   * of those jobs either way.
   *
   * @param jobs - The jobs that are done.
   * @param type - The kind of work to claim.
   * @param claimOptions - As for {@link claimJobs}: your name, how many, for how long.
   * @param completeOptions - What to store with the finished jobs. Each is finished on its own
   *   unless `independent: false`.
   * @returns The answers of both halves. Look at `completionError` and `claimError`.
   * @throws `TypeError` for options that could not be sent. Nothing has happened then.
   *
   * @example The loop of a fast mailer
   * ```ts
   * let jobs = await client.claimJobs("email", { worker: "mailer-1", limit: 100 });
   * while (jobs.length > 0) {
   *   for (const job of jobs) await sendEmail(job.id, "Your parcel is on its way");
   *   const next = await client.completeJobsAndClaimJobs(jobs, "email", { worker: "mailer-1", limit: 100, jobOnly: true });
   *   if (next.completionError) console.error(next.completionError);
   *   if (next.claimError) throw next.claimError;
   *   jobs = next.claimed as ClaimedItem[];
   * }
   * ```
   */
  async completeJobsAndClaimJobs(
    jobs: ClaimedItem[],
    type: string,
    claimOptions: ClaimDueOptions,
    completeOptions: Omit<CompleteManyOptions, "returnOkOnSuccess"> = {}
  ): Promise<CompleteJobsAndClaimJobsResult> {
    const claimRequest = this.claimDueRequest(type, claimOptions, true);
    const jobCount = jobs.length;
    if (jobCount === 0) {
      try {
        return {
          claimed: await this.claimDue(type, claimRequest.options),
          completion: [],
          fused: false
        };
      } catch (error) {
        const failure = claimFailure(error);
        return {
          ...failure,
          completion: [],
          fused: false
        };
      }
    }

    const capturedCompleteOptions = { ...completeOptions };
    const normalizedCompleteOptions: CompleteManyOptions = {
      ...capturedCompleteOptions,
      independent: capturedCompleteOptions.independent ?? true,
      returnOkOnSuccess: true
    };
    const claimPartition = claimRequest.options.partitionKey;
    const firstJobPartition = jobs[0]?.partitionKey;
    const sharedJobPartition = firstJobPartition != null
      && jobs.every((job) => job.partitionKey === firstJobPartition)
      ? firstJobPartition
      : undefined;
    const completionPartition = claimPartition ?? sharedJobPartition;
    const canShareRoute = claimRequest.options.partitionKeys == null && (
      claimPartition == null || jobs.every((job) => job.partitionKey == null || job.partitionKey === claimPartition)
    );

    let preparedCompletionRequest: CommandArgument[] | undefined;
    if (
      jobCount <= this.flowManyBatchLimit &&
      canShareRoute &&
      this.executor.executeFusedPipeline != null
    ) {
      preparedCompletionRequest = this.completeManyRequest(
        completionPartition,
        jobs,
        normalizedCompleteOptions
      );
      const rawResponses = await this.executor.executeFusedPipeline([
        preparedCompletionRequest,
        claimRequest.args
      ], { ordered: true, throwOnItemError: false });
      const responses = rawResponses == null
        ? undefined
        : validatePipelineResponse(rawResponses, 2, "complete-and-claim pipeline");

      if (responses != null) {
        const completion = responses[0];
        const completionError = completeJobsResultError(completion, jobCount);
        const claimResponse = responses[1];
        if (claimResponse instanceof Error) {
          let mapped: unknown = claimResponse;
          if ((claimRequest.options.preferStates?.length ?? 0) > 0) {
            try { mapUnsupportedV0218Error(claimResponse, "PREFER_STATES"); } catch (err) { mapped = err; }
          }
          const failure = claimFailure(mapped);
          return {
            ...failure,
            completion,
            ...(completionError == null ? {} : { completionError }),
            fused: true
          };
        }
        try {
          return {
            claimed: await this.claimDueResponse(
              claimResponse,
              type,
              claimRequest.options,
              claimRequest.jobOnly
            ),
            completion,
            ...(completionError == null ? {} : { completionError }),
            fused: true
          };
        } catch (error) {
          const failure = claimFailure(error);
          return {
            ...failure,
            completion,
            ...(completionError == null ? {} : { completionError }),
            fused: true
          };
        }
      }
    }

    let completion: unknown;
    try {
      completion = preparedCompletionRequest == null
        ? await this.completeJobs(jobs, normalizedCompleteOptions)
        : this.recordsOrResponse(await this.commandArgs(preparedCompletionRequest));
    } catch (error) {
      const completionError = errorFromUnknown(error);
      return { claimed: [], completion: completionError, completionError, fused: false };
    }
    const completionError = completeJobsResultError(completion, jobCount);
    if (completionError != null) {
      return { claimed: [], completion, completionError, fused: false };
    }
    try {
      return {
        claimed: await this.claimDue(type, claimRequest.options),
        completion,
        fused: false
      };
    } catch (error) {
      const failure = claimFailure(error);
      return {
        ...failure,
        completion,
        fused: false
      };
    }
  }

  /**
   * The same as {@link completeJobsAndClaimJobs}, under another name.
   *
   * @param jobs - The Flows that are done.
   * @param type - The kind of work to claim.
   * @param claimOptions - Your name, how many to take, and for how long.
   * @param completeOptions - What to store with the finished Flows.
   * @returns The answers of both halves. Look at `completionError` and `claimError`.
   *
   * @example Finish one order and take the next
   * ```ts
   * const next = await client.completeFlowsAndClaimFlows([job], "order", { worker: "worker-1", limit: 1 });
   * console.log(next.claimed.map((order) => order.id));
   * ```
   */
  async completeFlowsAndClaimFlows(
    jobs: ClaimedItem[],
    type: string,
    claimOptions: ClaimDueOptions,
    completeOptions: Omit<CompleteManyOptions, "returnOkOnSuccess"> = {}
  ): Promise<CompleteJobsAndClaimJobsResult> {
    return await this.completeJobsAndClaimJobs(jobs, type, claimOptions, completeOptions);
  }

}
