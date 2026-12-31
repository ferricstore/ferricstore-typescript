import type { PreferredPartitions, PreferredStates } from "./claim-preference.js";
import type { LoginExpiringEvent } from "./temporary-logins.js";
import type { WorkerPoolOptions } from "./worker-heartbeat.js";

/**
 * What a worker does when a handler throws: `"retry"`, the default, tries the Flow again later;
 * `"fail"` ends it; `"raise"` stops the worker with the error, and the Flow is given out again when
 * its lease runs out.
 *
 * @example In a test, show the error at once
 * ```ts
 * const exceptionPolicy: ExceptionPolicy = "raise";
 * await queue.worker({ exceptionPolicy }).runOnce(async (job) => await sendEmail(job.id, "Hello"));
 * ```
 */
export type ExceptionPolicy = "retry" | "fail" | "raise";
/**
 * How the wait between two attempts grows: `"fixed"` stays the same, `"linear"` adds the first wait
 * each time, `"exponential"` doubles it.
 *
 * @example The same minute every time
 * ```ts
 * const backoff: BackoffKind = "fixed";
 * await client.installPolicy("payment", { retry: { backoff, baseMs: 60_000, maxMs: 60_000, maxRetries: 10 } });
 * ```
 */
export type BackoffKind = "fixed" | "linear" | "exponential";
/**
 * A set of worker defaults: `"latency"`, the default, for work that should start at once, or
 * `"throughput"` for as many small jobs per second as possible.
 *
 * `"throughput"` claims 500 at a time, leaves the payload out, and finishes jobs in up to 8
 * requests at once. What you set yourself wins.
 *
 * @example Empty a large queue of tiny jobs
 * ```ts
 * const profile: WorkerProfile = "throughput";
 * const worker = queue.worker({ profile, concurrency: 50 });
 * ```
 */
export type WorkerProfile = "latency" | "throughput";
/**
 * When a running worker claims more: `"continuous"`, the default, as soon as one job is done, or
 * `"wave"`, when all jobs of a claim are done.
 *
 * `"wave"` is right when jobs of one batch share something expensive, such as a loaded model.
 *
 * @example Load the model once per wave
 * ```ts
 * const refillStrategy: WorkerRefillStrategy = "wave";
 * const worker = queue.worker({ refillStrategy, batchSize: 16, concurrency: 16 });
 * ```
 */
export type WorkerRefillStrategy = "continuous" | "wave";

/**
 * How often a failed Flow is tried again, and how long to wait in between.
 *
 * @example Five tries, waiting 2, 4, 8, 16 and 32 seconds, then ask a person
 * ```ts
 * const retry: RetryPolicy = {
 *   maxRetries: 5,
 *   backoff: "exponential",
 *   baseMs: 2_000,
 *   maxMs: 60_000,
 *   exhaustedTo: "needs-help"
 * };
 * await client.installPolicy("payment", { retry });
 * ```
 */
export interface RetryPolicy {
  /** How many times to try again, 0 to 1,000. 3 unless set. */
  maxRetries?: number;
  /** How the wait grows. `"exponential"` unless set; `"none"` tries again at once. */
  backoff?: BackoffKind | string;
  /** The first wait, in milliseconds. 1,000 unless set. */
  baseMs?: number;
  /** The longest wait, in milliseconds. 30,000 unless set. */
  maxMs?: number;
  /**
   * How much to vary each wait, 0 to 100 percent, so that Flows that failed together do not all
   * come back together. 20 unless set.
   */
  jitterPct?: number;
  /**
   * The state a Flow goes to when the retries are used up. `failed` unless set. A state of your own
   * keeps it from ending.
   */
  exhaustedTo?: string;
}

/**
 * What the client does when the server says it is overloaded: how often and how long it waits and
 * tries again.
 *
 * It holds for `create`, `createMany` and the methods built on them. After the last try the
 * {@link OverloadedError} reaches you.
 *
 * @example Give a night job more patience
 * ```ts
 * const backpressure: BackpressurePolicy = { maxRetries: 20, maxDelayMs: 10_000 };
 * const patient = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { backpressure });
 * ```
 */
export interface BackpressurePolicy {
  /** How many times to try again. 8 by default; 0 gives you the error at once. */
  maxRetries?: number;
  /**
   * The first wait, in milliseconds. 25 by default; it doubles each time. A longer wait that the
   * server asks for wins.
   */
  baseDelayMs?: number;
  /** The longest wait, in milliseconds. 1,000 by default. */
  maxDelayMs?: number;
  /**
   * How much to vary each wait, in percent, so that many clients do not come back at the same
   * moment. 20 by default.
   */
  jitterPct?: number;
}

/**
 * How a workflow reads the named values of its Flows.
 *
 * @example Read each value once per run
 * ```ts
 * const valueConfig: ValueConfig = { localCache: true, valueMaxBytes: 1_000_000 };
 * const orders = new WorkflowClient(client).workflow({ type: "order", valueConfig });
 * ```
 */
export interface ValueConfig {
  /** Leave out a named value larger than this, in bytes, unless a state says otherwise. */
  valueMaxBytes?: number;
  /**
   * `true` keeps a value that was read for the rest of the handler's run, so asking again costs
   * nothing. `false` by default.
   */
  localCache?: boolean;
}

/**
 * How a worker claims, how many jobs it runs at once, and what it does with errors. For
 * {@link Queue.worker} and {@link Workflow.worker}.
 *
 * The defaults suit a worker that does one job at a time. Raise `concurrency` for work that mostly
 * waits for other systems.
 *
 * @example Twenty e-mails at once, and a clean stop
 * ```ts
 * const stop = new AbortController();
 * process.once("SIGTERM", () => stop.abort());
 *
 * const worker = queue.worker({
 *   worker: "mailer-1",
 *   concurrency: 20,
 *   batchSize: 20,
 *   leaseMs: 60_000,
 *   blockMs: 5_000,
 *   signal: stop.signal
 * });
 * await worker.run(async (job) => await sendEmail(job.id, "Hello"));
 * ```
 */
export interface WorkerConfig {
  /** A set of defaults. See {@link WorkerProfile}. `"latency"` unless set. */
  profile?: WorkerProfile;
  /** Another name for `concurrency`, used when that is not set. */
  workers?: number;
  /**
   * How many handlers run at the same time. 1 by default. JavaScript runs them on one thread, so
   * more helps only when they wait for something.
   */
  concurrency?: number;
  /** When to claim more. See {@link WorkerRefillStrategy}. `"continuous"` by default in `run()`. */
  refillStrategy?: WorkerRefillStrategy;
  /**
   * Wait this long for more free places before claiming again, in milliseconds. 0 by default. A few
   * milliseconds make fewer and larger claims.
   */
  refillDelayMs?: number;
  /**
   * Send the finished jobs and the next claim in one request where possible, which saves a round
   * trip for each batch. `true` by default.
   */
  fuseCompleteClaim?: boolean;
  /**
   * How many Flows to claim and to finish in one request. 10 by default, 500 with the
   * `"throughput"` profile, and at most 1,000.
   */
  batchSize?: number;
  /**
   * How long a claimed Flow is held, in milliseconds. 30,000 by default. After a crash, others wait
   * this long before they take over.
   */
  leaseMs?: number;
  /**
   * Keep the lease while a handler runs, however long that takes. `true` by default. With `false`,
   * choose a `leaseMs` longer than the slowest job.
   */
  leaseRenewal?: boolean;
  /** How often to renew, in milliseconds. A third of `leaseMs` by default. */
  leaseRenewIntervalMs?: number;
  /**
   * Called with trouble the worker copes with by itself: it lost the server and asks again, or it no
   * longer held a Flow when it was done with it. By default Node prints it as a warning.
   */
  onWarning?: (message: string, error: unknown) => void;
  /**
   * Called once when a temporary login used by this worker reaches its maximum lifetime
   * (`maxExpiresAtMs`) or is revoked/expired and the worker begins draining gracefully.
   */
  onLoginExpiring?: (event: LoginExpiringEvent) => void | Promise<void>;
  /** Take only Flows of this priority: 0, 1 or 2. All by default, higher ones first. */
  priority?: number;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
  /**
   * Take only Flows of this partition, or `"ANY"` for all of them. Left out, only Flows that were
   * made without one.
   */
  partitionKey?: string;
  /** Take only Flows of these partitions. Not together with `partitionKey`. */
  partitionKeys?: string[];
  /**
   * Partitions to take from first, best first: a list, or a function that is asked before each
   * claim. At most 16, and each must be one the worker claims from. An empty list prefers nothing.
   * Mutually exclusive with `workerPool`. ferricstore2 0.2.12 or newer.
   */
  preferPartitions?: PreferredPartitions;
  /**
   * States to take from first, best first: a list, or a function that is asked before each claim.
   * At most 16 unique non-empty names (excluding `"running"` and `"any"`), and
   * `max(1, preferPartitions.length) * max(1, preferStates.length) <= 64`. ferricstore2 0.2.18 or
   * newer.
   */
  preferStates?: PreferredStates;
  /**
   * Opt-in worker pool heartbeats (`FLOW.WORKER_HEARTBEAT` / `FLOW.WORKER_LEAVE`, ADR-067). Off by
   * default (existing workers send zero heartbeats). Mutually exclusive with `preferPartitions`.
   * ferricstore2 0.2.18 or newer.
   */
  workerPool?: WorkerPoolOptions;
  /** How long a Flow may be passed over for a preferred one, in milliseconds. 60,000 by default. */
  preferWindowMs?: number;
  /** Whether to take over Flows whose worker let the lease run out. `true` by default. */
  reclaimExpired?: boolean;
  /** How much of a claim goes to those abandoned Flows first, in percent. 25 by default. */
  reclaimRatio?: number;
  /** Whether to bring the payload. `true` by default, `false` with the `"throughput"` profile. */
  claimPayload?: boolean;
  /** The named values to bring along, by name. None by default. */
  claimValues?: string[];
  /**
   * Whether to bring the attributes. `false` by default. ferricstore2 up to 0.2.13 answers with
   * empty ones on a native connection; read them with {@link FerricStoreClient.get} there.
   */
  claimAttributes?: boolean;
  /** Leave out a named value larger than this, in bytes. */
  valueMaxBytes?: number;
  /**
   * When nothing is due, let the server hold the claim this long and answer as soon as there is
   * work, in milliseconds. Better than asking again and again. `0` waits until there is work. Not
   * set by default.
   */
  blockMs?: number;
  /**
   * With a `signal`: the longest single wait at the server, in milliseconds, so that a stop does
   * not take the whole `blockMs`. 1,000 by default.
   */
  abortPollMs?: number;
  /**
   * Without `blockMs`: how long to wait after an empty claim, in milliseconds. 250 by default; it
   * doubles while nothing comes.
   */
  idleSleepMs?: number;
  /** The longest of these waits, in milliseconds. 5,000 by default. */
  maxIdleSleepMs?: number;
  /** What to do when a handler throws. See {@link ExceptionPolicy}. `"retry"` by default. */
  exceptionPolicy?: ExceptionPolicy;
  /**
   * Store the error's stack with the Flow. `false` by default, because a stack can show paths and
   * secrets.
   */
  includeErrorStack?: boolean;
  /**
   * How many requests that finish jobs may be on their way at once. 1 by default in `run()`, 8 with
   * the `"throughput"` profile.
   */
  completeAsyncDepth?: number;
  /**
   * Whether each job of a batch is finished on its own, so that one lost lease does not hold up the
   * others. `true` with the `"throughput"` profile.
   */
  completeIndependent?: boolean;
  /** How many claims one `runOnce()` makes one after another while there is work. 1 by default. */
  claimDrainBatches?: number;
  /**
   * Stops `run()` when it is aborted: running handlers may finish, nothing new is claimed. See
   * {@link QueueWorker.drain} to set a time limit.
   */
  signal?: AbortSignal;
  /**
   * The worker's name, up to 256 bytes, shown as the holder of the lease and in the history.
   * `<type>-<random id>` by default.
   */
  worker?: string;
}
