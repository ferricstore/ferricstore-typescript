import { fail, retry, type CompleteOutcome, type FailOutcome, type ReleaseOutcome, type RetryOutcome } from "./outcomes.js";
import type { Queue, QueueJob } from "./queue.js";
import { normalizeExceptionPolicy, type WorkerConfig } from "./types.js";
import { settleQueueBatch } from "./queue-batch-settlement.js";
import { commonQueuePartition } from "./queue-worker-utilities.js";
import { workerBatchSize, workerErrorPayload } from "./worker-internal.js";
import { HandlerFailure, Settlement, lostTheServer, settleOrFail } from "./worker-recovery.js";

export type QueueOutcome = CompleteOutcome | RetryOutcome | FailOutcome | ReleaseOutcome;

export async function applyQueueOutcome(queue: Queue, job: QueueJob, outcome: QueueOutcome): Promise<void> {
  if (outcome.kind === "retry") {
    await queue.client.retry(job.id, {
      attributesDelete: outcome.attributesDelete,
      attributesMerge: outcome.attributesMerge,
      dropValues: outcome.dropValues,
      error: outcome.error,
      fencingToken: job.fencingToken,
      leaseToken: job.leaseToken,
      overrideValues: outcome.overrideValues,
      partitionKey: job.partitionKey,
      payload: outcome.payload,
      runAtMs: outcome.runAtMs,
      stateMeta: outcome.stateMeta,
      valueRefs: outcome.valueRefs,
      values: outcome.values
    });
    return;
  }
  if (outcome.kind === "release") {
    await queue.client.release(job.id, {
      fencingToken: job.fencingToken,
      leaseToken: job.leaseToken,
      partitionKey: job.partitionKey,
      reason: outcome.reason,
      runAtMs: outcome.runAtMs
    });
    return;
  }
  if (outcome.kind === "fail") {
    await queue.client.fail(job.id, {
      attributesDelete: outcome.attributesDelete,
      attributesMerge: outcome.attributesMerge,
      dropValues: outcome.dropValues,
      error: outcome.error,
      fencingToken: job.fencingToken,
      leaseToken: job.leaseToken,
      overrideValues: outcome.overrideValues,
      partitionKey: job.partitionKey,
      payload: outcome.payload,
      stateMeta: outcome.stateMeta,
      ttlMs: outcome.ttlMs,
      valueRefs: outcome.valueRefs,
      values: outcome.values
    });
    return;
  }
  await queue.client.complete(job.id, {
    attributesDelete: outcome.attributesDelete,
    attributesMerge: outcome.attributesMerge,
    dropValues: outcome.dropValues,
    fencingToken: job.fencingToken,
    leaseToken: job.leaseToken,
    overrideValues: outcome.overrideValues,
    partitionKey: job.partitionKey,
    payload: outcome.payload,
    result: outcome.result,
    stateMeta: outcome.stateMeta,
    ttlMs: outcome.ttlMs,
    valueRefs: outcome.valueRefs,
    values: outcome.values
  });
}

/** End the jobs of a batch the same way. Any refusal is kept until all of them had their turn. */
export async function applyQueueBatchOutcome(
  queue: Queue,
  options: WorkerConfig,
  jobs: QueueJob[],
  outcome: QueueOutcome
): Promise<Settlement> {
  const settlement = new Settlement();
  if (jobs.length === 0) return settlement;
  const independent = options.completeIndependent ?? true;
  const batchSize = Math.min(workerBatchSize(options, queue.client.flowManyBatchLimit), jobs.length);
  for (let index = 0; index < jobs.length; index += batchSize) {
    const batch = jobs.slice(index, index + batchSize);
    const [command, send] = queueBatchRequest(queue, batch, outcome, independent);
    await settleQueueBatch(settlement, batch, command, send);
    if (settlement.refusal != null && lostTheServer(settlement.refusal.error)) break;
  }
  return settlement;
}

function queueBatchRequest(
  queue: Queue,
  batch: QueueJob[],
  outcome: QueueOutcome,
  independent: boolean
): readonly [command: string, send: () => Promise<unknown>] {
  const partition = commonQueuePartition(batch);
  if (outcome.kind === "retry") {
    return ["FLOW.RETRY_MANY", async () => await queue.client.retryMany(partition, batch, {
      attributesDelete: outcome.attributesDelete,
      attributesMerge: outcome.attributesMerge,
      dropValues: outcome.dropValues,
      error: outcome.error,
      independent,
      overrideValues: outcome.overrideValues,
      payload: outcome.payload,
      returnOkOnSuccess: true,
      runAtMs: outcome.runAtMs,
      stateMeta: outcome.stateMeta,
      valueRefs: outcome.valueRefs,
      values: outcome.values
    })];
  }
  if (outcome.kind === "release") {
    return ["FLOW.RELEASE_MANY", async () => await queue.client.releaseMany(partition, batch, {
      independent,
      reason: outcome.reason,
      runAtMs: outcome.runAtMs
    })];
  }
  if (outcome.kind === "fail") {
    return ["FLOW.FAIL_MANY", async () => await queue.client.failMany(partition, batch, {
      attributesDelete: outcome.attributesDelete,
      attributesMerge: outcome.attributesMerge,
      dropValues: outcome.dropValues,
      error: outcome.error,
      independent,
      overrideValues: outcome.overrideValues,
      payload: outcome.payload,
      returnOkOnSuccess: true,
      stateMeta: outcome.stateMeta,
      ttlMs: outcome.ttlMs,
      valueRefs: outcome.valueRefs,
      values: outcome.values
    })];
  }
  return ["FLOW.COMPLETE_MANY", async () => await queue.client.completeJobs(batch, {
    attributesDelete: outcome.attributesDelete,
    attributesMerge: outcome.attributesMerge,
    dropValues: outcome.dropValues,
    independent,
    overrideValues: outcome.overrideValues,
    payload: outcome.payload,
    result: outcome.result,
    returnOkOnSuccess: true,
    stateMeta: outcome.stateMeta,
    ttlMs: outcome.ttlMs,
    valueRefs: outcome.valueRefs,
    values: outcome.values
  })];
}

/** What a job ends with when its handler threw. Throws with the policy `"raise"`. */
export function queueExceptionOutcome(queue: Queue, options: WorkerConfig, error: unknown): QueueOutcome {
  const policy = normalizeExceptionPolicy(options.exceptionPolicy);
  if (policy === "raise") throw new HandlerFailure(error);
  const payload = workerErrorPayload(error, options, queue.client.codec);
  return policy === "fail" ? fail({ error: payload }) : retry({ error: payload });
}

/** End one job. Answers how it ended: a job whose outcome cannot be stored fails. */
export async function settleQueueJob(
  queue: Queue,
  job: QueueJob,
  outcome: QueueOutcome
): Promise<QueueOutcome["kind"]> {
  const ended = await settleOrFail(queue.client, job, async () => await applyQueueOutcome(queue, job, outcome));
  return ended === "failed" ? "fail" : outcome.kind;
}
