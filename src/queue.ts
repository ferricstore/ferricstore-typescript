import { randomUUID } from "node:crypto";
import type { FerricStoreClient } from "./client.js";
import {
  type ClaimedItem,
  type CreateItem,
  type FlowRecord,
  type MaxActiveMs,
  type StateMeta,
  type WorkerConfig
} from "./types.js";
import { type CommandArgument } from "./internal.js";
import { QueueWorker } from "./queue-worker.js";
import { snapshotFlowClientOptions } from "./flow-client-options.js";
export { QueueWorker } from "./queue-worker.js";
export { QueueCompletionError } from "./queue-completion-error.js";

/**
 * A job as a queue handler gets it: the whole {@link FlowRecord}, or the shorter
 * {@link ClaimedItem} when the payload was left out.
 *
 * @example A handler with a typed payload
 * ```ts
 * const send = async (job: QueueJob) => {
 *   const { to } = job.payload as { to: string };
 *   await sendEmail(to, "Hello");
 * };
 * await queue.worker().runOnce(send);
 * ```
 */
export type QueueJob = FlowRecord | ClaimedItem;
/**
 * Your function that does one job.
 *
 * What it returns decides about the job: nothing or a plain value finishes it (the value is stored
 * as the result), {@link retry}, {@link fail} and {@link release} do what they say. A thrown error
 * counts as a failed attempt.
 *
 * @example Store a result
 * ```ts
 * const handler: QueueHandler = async (job) => {
 *   await sendEmail(job.id, "Hello");
 *   return { sentAt: Date.now() };
 * };
 * await queue.worker().runOnce(handler);
 * ```
 */
export type QueueHandler = (job: QueueJob) => Promise<unknown> | unknown;
/**
 * Your function that does several jobs at once. What it returns holds for all of them.
 *
 * @example One request to the mail service for the whole batch
 * ```ts
 * const handler: QueueBatchHandler = async (jobs) => {
 *   await sendEmail(jobs.map((job) => job.id).join(), "Hello");
 * };
 * await queue.worker({ batchSize: 100 }).runBatchOnce(handler);
 * ```
 */
export type QueueBatchHandler = (jobs: QueueJob[]) => Promise<unknown> | unknown;

/**
 * Which queue to use. For {@link QueueClient.queue}.
 *
 * @example A queue with a state of its own
 * ```ts
 * const reviews = new QueueClient(client).queue({ type: "photo", state: "review" });
 * ```
 */
export interface QueueOptions {
  /** What kind of work is in the queue. Workers of the same type share it. */
  type: string;
  /** The state its Flows wait in. `queued` by default. */
  state?: string;
  /** The name of workers that give none themselves. `<type>-<random id>` by default. */
  worker?: string;
}

/**
 * What one round of a queue worker did.
 *
 * @example Work until the queue is empty
 * ```ts
 * const worker = queue.worker({ batchSize: 50, concurrency: 50 });
 * let round: QueueWorkerResult;
 * do {
 *   round = await worker.runOnce(async (job) => await sendEmail(job.id, "Hello"));
 * } while (round.claimed > 0);
 * ```
 */
export interface QueueWorkerResult {
  /** How many jobs were taken. */
  claimed: number;
  /** How many were finished. With `completeAsyncDepth` this can include jobs of the round before. */
  completed: number;
  /** How many are tried again later. */
  retried: number;
  /** How many ended without success. */
  failed: number;
  /**
   * How many the handler handed back with {@link release}. What a drain hands back is in its own
   * result.
   */
  released: number;
  /**
   * How many another worker had taken over when this one was done with them. Their work is done
   * twice. They are not in the other numbers, but for `claimed`.
   */
  lost: number;
}

/**
 * The start for plain queues: work that is put in at one end, and done once by one of many workers.
 *
 * Use {@link WorkflowClient} when a job goes through several states.
 *
 * @example A queue of e-mails, from both sides
 * ```ts
 * const emails = new QueueClient(client).queue("email");
 * await emails.enqueue("email-1", { payload: { to: "ada@example.com" } });
 * await emails.worker().runOnce(async (job) => await sendEmail(job.id, "Hello"));
 * ```
 */
export class QueueClient {
  /** The client that the queues use. */
  readonly flow: FerricStoreClient;

  /**
   * Makes queues on a connected client. It sends nothing.
   *
   * @param flow - A connected client.
   *
   * @example With a client of your own
   * ```ts
   * const queues = new QueueClient(client);
   * ```
   */
  constructor(flow: FerricStoreClient) {
    this.flow = flow;
  }

  /**
   * Opens a queue. It need not exist: a queue is all Flows of one type in one state.
   *
   * @param options - The type, or an object with more settings.
   * @returns The queue.
   *
   * @example By its type
   * ```ts
   * const emails = new QueueClient(client).queue("email");
   * ```
   */
  queue(options: QueueOptions | string): Queue {
    return new Queue(this.flow, typeof options === "string" ? { type: options } : options);
  }
}

/**
 * One queue: put jobs in with {@link enqueue}, and do them with a {@link worker}.
 *
 * @example Put a job in
 * ```ts
 * await queue.enqueue("email-1", { payload: { to: "ada@example.com" } });
 * ```
 */
export class Queue {
  /** The client that the queue uses. */
  readonly client: FerricStoreClient;
  /** What kind of work is in the queue. */
  readonly type: string;
  /** The state its Flows wait in. */
  readonly state: string;
  /** The name of workers that give none themselves. */
  readonly defaultWorker: string;

  /**
   * Opens a queue on a client. {@link QueueClient.queue} is the shorter way.
   *
   * @param client - A connected client.
   * @param options - The type, and more settings.
   *
   * @example Without a queue client
   * ```ts
   * const emails = new Queue(client, { type: "email" });
   * ```
   */
  constructor(client: FerricStoreClient, options: QueueOptions) {
    const captured = snapshotFlowClientOptions(options, "Queue");
    this.client = client;
    this.type = captured.type;
    this.state = captured.state ?? "queued";
    this.defaultWorker = captured.worker ?? `${this.type}-${randomUUID()}`;
  }

  /**
   * Puts one job into the queue. When the call returns, the job is stored on disk.
   *
   * @param id - Your name for the job. One made from the thing it is about, such as the order's
   *   number, also stops doubles.
   * @param options - Its input, and when it is due.
   * @returns The bytes `OK`, or the whole Flow with `returnRecord: true`.
   * @throws {@link FlowAlreadyExistsError} when the id is taken. With `idempotent: true` that is
   *   accepted if the content is the same.
   * @throws {@link OverloadedError} when the server still has no room after all repeats.
   *
   * @example Send a receipt in five minutes
   * ```ts
   * await queue.enqueue("receipt:order-1001", {
   *   payload: { to: "ada@example.com" },
   *   runAtMs: Date.now() + 5 * 60_000,
   *   idempotent: true
   * });
   * ```
   */
  async enqueue(id: string, options: {
    /** Facts to filter and count by, such as `{ region: "eu" }`. Up to 16, and nothing secret. */
    attributes?: Record<string, CommandArgument>;
    /** The work's input, encoded by the client's codec. The handler gets it as `payload`. */
    payload?: unknown;
    /**
     * The group the Flow belongs to, such as a customer. Give the same key when you read it later.
     * Left out, the server chooses one from the id.
     */
    partitionKey?: string;
    /** No worker gets it before this time, in milliseconds since 1970. Now by default. */
    runAtMs?: number;
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
    /**
     * `0`, `1` or `2`; a higher one is claimed first. `0` by default. Not allowed in a `fifo`
     * state.
     */
    priority?: number;
    /**
     * `true` accepts that the same Flow is already there with the same content, so a repeated call
     * is safe. `false` by default.
     */
    idempotent?: boolean;
    /**
     * How long to keep it after it ends, in milliseconds. The policy's time by default, else 7
     * days.
     */
    retentionTtlMs?: number;
    /**
     * Give up on it this long after it was made, in milliseconds, or `"infinity"`. The policy
     * decides by default.
     */
    maxActiveMs?: MaxActiveMs;
    /** Named values to store beside the payload, each encoded by the codec. */
    values?: Record<string, unknown>;
    /**
     * Named values that point at bytes already stored with {@link FerricStoreClient.valuePut}, in
     * the same partition: name to reference.
     */
    valueRefs?: Record<string, string>;
    /** Facts about the state it starts in. */
    stateMeta?: StateMeta;
    /** `true` reads the Flow back and returns it, for one more request. */
    returnRecord?: boolean;
  } = {}): Promise<FlowRecord | Buffer | unknown> {
    return await this.client.enqueue(id, {
      ...options,
      state: this.state,
      type: this.type
    });
  }

  /**
   * Puts many jobs into the queue, as many as you like in one call. Each is decided on its own by
   * default.
   *
   * @param items - The jobs: an id each, and what differs between them.
   * @param options - What they have in common.
   * @returns One entry for each job, in the same order: the bytes `ok`, or `["error", message]` for
   *   one that was refused. An empty list for no jobs.
   * @throws {@link FlowBatchError} when a request failed after others had worked. Its
   *   `completedItems` say what is stored.
   *
   * @example A newsletter
   * ```ts
   * await queue.enqueueMany(
   *   emails.map(({ id, payload }) => ({ id: `newsletter-9:${id}`, payload })),
   *   { attributes: { campaign: "newsletter-9" } }
   * );
   * ```
   */
  async enqueueMany(items: CreateItem[], options: {
    /** Facts to filter and count by, such as `{ region: "eu" }`. Up to 16, and nothing secret. */
    attributes?: Record<string, CommandArgument>;
    /**
     * The group the Flow belongs to, such as a customer. Give the same key when you read it later.
     * Left out, the server chooses one from the id.
     */
    partitionKey?: string;
    /**
     * The most jobs in one request when they have no partition. The client's `flowManyBatchLimit`
     * by default.
     */
    autoPartitionBatchSize?: number;
    /** How many requests run at the same time when the jobs have no partition. 8 by default. */
    autoPartitionConcurrency?: number;
    /** No worker gets it before this time, in milliseconds since 1970. Now by default. */
    runAtMs?: number;
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
    /**
     * `0`, `1` or `2`; a higher one is claimed first. `0` by default. Not allowed in a `fifo`
     * state.
     */
    priority?: number;
    /**
     * `true` accepts that the same Flow is already there with the same content, so a repeated call
     * is safe. `false` by default.
     */
    idempotent?: boolean;
    /**
     * Whether each job is decided on its own. `true` by default. `false` stores all or none for a
     * batch with one `partitionKey`, and then at most 1,000 fit into one call.
     */
    independent?: boolean;
    /**
     * How long to keep it after it ends, in milliseconds. The policy's time by default, else 7
     * days.
     */
    retentionTtlMs?: number;
    /**
     * Give up on it this long after it was made, in milliseconds, or `"infinity"`. The policy
     * decides by default.
     */
    maxActiveMs?: MaxActiveMs;
    /** Named values to store beside the payload, each encoded by the codec. */
    values?: Record<string, unknown>;
    /**
     * Named values that point at bytes already stored with {@link FerricStoreClient.valuePut}, in
     * the same partition: name to reference.
     */
    valueRefs?: Record<string, string>;
    /** Facts about the state it starts in. */
    stateMeta?: StateMeta;
  } = {}): Promise<unknown[] | unknown> {
    return await this.client.enqueueMany(items, {
      ...options,
      state: this.state,
      type: this.type
    });
  }

  /**
   * Makes a worker for this queue. It does nothing until you call one of its `run` methods.
   *
   * @param options - How many jobs at once, for how long to hold them, and when to stop.
   * @returns The worker.
   *
   * @example A worker that runs until the process is stopped
   * ```ts
   * const stop = new AbortController();
   * process.once("SIGTERM", () => stop.abort());
   * await queue.worker({ concurrency: 10, blockMs: 5_000, signal: stop.signal })
   *   .run(async (job) => await sendEmail(job.id, "Hello"));
   * ```
   */
  worker(options: WorkerConfig = {}): QueueWorker {
    return new QueueWorker(this, options);
  }
}
