import type { Queue, QueueWorkerResult } from "./queue.js";
import { QueueCompletionError } from "./queue-completion-error.js";
import type { QueuePendingCompletions } from "./queue-pending-completions.js";
import { completeQueueJobs } from "./queue-batch-settlement.js";
import { finiteNonNegativeInteger } from "./queue-worker-utilities.js";
import type { ClaimedItem, WorkerConfig } from "./types.js";
import { workerBatchSize } from "./worker-internal.js";
import { Settlement, lostTheServer } from "./worker-recovery.js";

export async function flushQueueCompletions(
  queue: Queue,
  options: WorkerConfig,
  pending: QueuePendingCompletions,
  jobs: ClaimedItem[],
  result: QueueWorkerResult
): Promise<void> {
  if (jobs.length === 0) return;
  const depth = finiteNonNegativeInteger(options.completeAsyncDepth, 0);
  const batchSize = Math.min(workerBatchSize(options, queue.client.flowManyBatchLimit), jobs.length);
  if (depth > 0) {
    let completed = 0;
    let firstFailure: { readonly error: unknown } | undefined;
    const drainPending = async (all: boolean): Promise<void> => {
      try {
        const stored = all ? await pending.drain(true) : await pending.drainOne();
        completed += stored.completed;
        result.completed += stored.completed;
        result.lost += stored.lost;
      } catch (error) {
        if (error instanceof QueueCompletionError) {
          completed += error.completed;
          result.completed += error.completed;
          firstFailure ??= { error: error.cause ?? error };
        } else {
          firstFailure ??= { error };
        }
      }
    };
    for (let index = 0; index < jobs.length; index += batchSize) {
      while (pending.size >= depth) await drainPending(false);
      pending.enqueue(jobs.slice(index, index + batchSize));
    }
    if (firstFailure != null) {
      await drainPending(true);
      throw new QueueCompletionError(firstFailure.error, completed);
    }
    return;
  }

  const settlement = new Settlement();
  for (let index = 0; index < jobs.length; index += batchSize) {
    await completeQueueJobs(queue, options, jobs.slice(index, index + batchSize), settlement);
    if (settlement.refusal != null && lostTheServer(settlement.refusal.error)) break;
  }
  settlement.warn(options);
  result.completed += settlement.taken;
  result.lost += settlement.lost;
  if (settlement.refusal == null) return;
  if (jobs.length <= batchSize && settlement.taken === 0) settlement.throwRefusal();
  throw new QueueCompletionError(settlement.refusal.error, settlement.taken);
}
