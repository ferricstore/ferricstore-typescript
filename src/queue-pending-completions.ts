import type { Queue } from "./queue.js";
import { QueueCompletionError } from "./queue-completion-error.js";
import { completeQueueJobs } from "./queue-batch-settlement.js";
import type { ClaimedItem, WorkerConfig } from "./types.js";
import type { Settlement } from "./worker-recovery.js";

interface PendingCompletion {
  promise: Promise<void>;
  settlement?: Settlement;
}

/** What became of finished jobs. */
export interface StoredCompletions {
  readonly completed: number;
  readonly lost: number;
}

export class QueuePendingCompletions {
  private readonly pending: PendingCompletion[] = [];
  private readonly settledWaiters = new Set<() => void>();

  constructor(
    private readonly queue: Queue,
    private readonly options: WorkerConfig
  ) {}

  get size(): number {
    return this.pending.length;
  }

  enqueue(jobs: ClaimedItem[]): void {
    const pending: PendingCompletion = { promise: Promise.resolve() };
    pending.promise = completeQueueJobs(this.queue, this.options, jobs).then((settlement) => {
      pending.settlement = settlement;
      this.notifySettled();
    });
    this.pending.push(pending);
  }

  async drain(block: boolean): Promise<StoredCompletions> {
    if (block && this.pending.length > 0) {
      await Promise.all(this.pending.map((pending) => pending.promise));
    }
    return this.collectSettled();
  }

  async drainOne(): Promise<StoredCompletions> {
    const initialSize = this.pending.length;
    const completed = this.collectSettled();
    if (this.pending.length < initialSize || this.pending.length === 0) return completed;
    await new Promise<void>((resolve) => this.settledWaiters.add(resolve));
    return this.collectSettled();
  }

  private collectSettled(): StoredCompletions {
    let completed = 0;
    let lost = 0;
    let refusal: { readonly error: unknown } | undefined;
    let remaining = 0;
    for (const pending of this.pending) {
      const { settlement } = pending;
      if (settlement == null) {
        this.pending[remaining] = pending;
        remaining += 1;
        continue;
      }
      settlement.warn(this.options);
      completed += settlement.taken;
      lost += settlement.lost;
      refusal ??= settlement.refusal;
    }
    this.pending.length = remaining;
    if (refusal != null) throw new QueueCompletionError(refusal.error, completed);
    return { completed, lost };
  }

  private notifySettled(): void {
    const waiters = [...this.settledWaiters];
    this.settledWaiters.clear();
    for (const resolve of waiters) resolve();
  }
}
