import { complete, isOutcome, type CompleteOutcome, type Outcome } from "./outcomes.js";
import type { QueueOutcome } from "./queue-worker-outcomes.js";
import { normalizeExceptionPolicy, type WorkerConfig } from "./types.js";
import type { LeaseRenewalGuard } from "./worker-internal.js";
import { snapshotWorkerConfig } from "./worker-config.js";
import type { QueueJob } from "./queue.js";

/** Stop the renewal of jobs that are done, and answer them with the tokens they have now. */
export async function stopQueueBatchGuards(guards: readonly LeaseRenewalGuard[]): Promise<QueueJob[]> {
  await Promise.all(guards.map(async (guard) => await guard.stop()));
  return guards.map((guard) => guard.job);
}

export function commonQueuePartition(jobs: readonly QueueJob[]): string | undefined {
  const first = jobs[0]?.partitionKey;
  return first != null && jobs.every((job) => job.partitionKey === first) ? first : undefined;
}

/** What a queue handler answered, or nothing for a plain completion, which batches with others. */
export function queueOutcome(value: unknown, handlers: string): QueueOutcome | undefined {
  if (value === undefined) return undefined;
  const outcome: Outcome = isOutcome(value) ? value : complete({ result: value });
  if (outcome.kind === "transition") {
    throw new Error(`${handlers} cannot return transition(); use Workflow for state transitions`);
  }
  return isBatchableComplete(outcome) ? undefined : outcome;
}

function isBatchableComplete(outcome: QueueOutcome): outcome is CompleteOutcome {
  return (
    outcome.kind === "complete" &&
    outcome.payload === undefined &&
    outcome.result === undefined &&
    outcome.ttlMs === undefined &&
    outcome.values === undefined &&
    outcome.valueRefs === undefined &&
    outcome.dropValues === undefined &&
    outcome.overrideValues === undefined &&
    outcome.attributesMerge === undefined &&
    outcome.attributesDelete === undefined &&
    outcome.stateMeta === undefined
  );
}

export function normalizeWorkerConfig(options: WorkerConfig): WorkerConfig {
  const captured = snapshotWorkerConfig(options);
  if (captured.exceptionPolicy != null) normalizeExceptionPolicy(captured.exceptionPolicy);
  if (captured.profile !== "throughput") return captured;
  return Object.freeze({
    batchSize: 500,
    claimPayload: false,
    completeAsyncDepth: 8,
    completeIndependent: true,
    ...captured
  });
}

export function finiteNonNegativeInteger(value: number | undefined, fallback: number): number {
  return value == null || !Number.isFinite(value) ? fallback : Math.max(0, Math.trunc(value));
}
