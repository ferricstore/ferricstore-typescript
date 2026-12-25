import { completeJobsResults } from "./client-response-helpers.js";
import type { Queue, QueueJob } from "./queue.js";
import type { ClaimedItem, WorkerConfig } from "./types.js";
import { Settlement } from "./worker-recovery.js";

/** Send one request for several jobs, and count what became of each. */
export async function settleQueueBatch(
  settlement: Settlement,
  jobs: readonly QueueJob[],
  command: string,
  send: () => Promise<unknown>
): Promise<void> {
  let results: unknown[];
  try {
    results = completeJobsResults(await send(), jobs.length, command);
  } catch (error) {
    settlement.refused(error, jobs.length);
    return;
  }
  settlement.count(results);
}

/** Finish jobs without a result. */
export async function completeQueueJobs(
  queue: Queue,
  options: WorkerConfig,
  jobs: ClaimedItem[],
  settlement = new Settlement()
): Promise<Settlement> {
  await settleQueueBatch(settlement, jobs, "FLOW.COMPLETE_MANY", async () =>
    await queue.client.completeJobs(jobs, {
      independent: options.completeIndependent ?? true,
      returnOkOnSuccess: true
    }));
  return settlement;
}
