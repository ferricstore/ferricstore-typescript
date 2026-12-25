import { sleep } from "./internal.js";
import { ServerPauses } from "./worker-recovery.js";
import type { QueueHandler, QueueWorkerResult } from "./queue.js";
import type { WorkerConfig } from "./types.js";
import {
  nextWorkerIdleSleepMs,
  waitedAtServer,
  workerClaimBlockMs,
  workerIdleSleepMs,
  workerMaxIdleSleepMs,
  workerSignalAborted
} from "./worker-internal.js";

interface WaveWorker {
  flush(): Promise<number>;
  runOnce(handler: QueueHandler): Promise<QueueWorkerResult>;
}

/** Run claim waves with bounded idle backoff until cancellation. */
export async function runQueueWorkerInWaves(
  worker: WaveWorker,
  handler: QueueHandler,
  options: WorkerConfig
): Promise<void> {
  try {
    await runWorkerWaves(options, async () => (await worker.runOnce(handler)).claimed);
  } finally {
    await worker.flush();
  }
}

/**
 * Repeat `runOnce`, which answers how many Flows it claimed, until the signal is aborted. The worker
 * goes on when it lost the server for a while.
 */
export async function runWorkerWaves(options: WorkerConfig, runOnce: () => Promise<number>): Promise<void> {
  const { signal } = options;
  const idleSleepMs = workerIdleSleepMs(options);
  const maxIdleSleepMs = workerMaxIdleSleepMs(options, idleSleepMs);
  const pauses = new ServerPauses(options);
  let currentIdleSleepMs = idleSleepMs;

  while (!workerSignalAborted(signal)) {
    const startedAt = performance.now();
    let sleepMs: number;
    try {
      const claimed = await runOnce();
      pauses.reached();
      if (claimed > 0 || waitedAtServer(startedAt, workerClaimBlockMs(options, true))) {
        currentIdleSleepMs = idleSleepMs;
        continue;
      }
      sleepMs = currentIdleSleepMs;
      currentIdleSleepMs = nextWorkerIdleSleepMs(currentIdleSleepMs, maxIdleSleepMs);
    } catch (error) {
      const pauseMs = pauses.after(error);
      if (pauseMs == null) throw error;
      sleepMs = Math.ceil(pauseMs);
    }
    try {
      await sleep(sleepMs, signal);
    } catch (error) {
      if (!workerSignalAborted(signal)) throw error;
    }
  }
}
