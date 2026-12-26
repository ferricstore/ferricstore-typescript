import type { FerricStoreClient } from "./client.js";
import {
  ConnectionClosedError,
  FerricStoreError,
  FlowNotFoundError,
  FlowWrongStateError,
  GovernanceError,
  HTTPTransportError,
  OverloadedError,
  RequestNotSentError,
  RequestTimeoutError,
  StaleLeaseError,
  structuredIntegerField
} from "./errors.js";
import { sleep } from "./internal.js";
import { RequestFrameTooLargeError } from "./protocol-constants.js";
import { QueueCompletionError } from "./queue-completion-error.js";
import type { FencingToken, WorkerConfig } from "./types.js";
import { isMarkedUnstorableError } from "./unstorable-error.js";

const FIRST_PAUSE_MS = 100;
const LONGEST_PAUSE_MS = 5_000;
const LONGEST_WAIT_FOR_ROOM_MS = 250;

/** Whether the server said that a Flow is no longer the caller's to finish. */
export function isLostFlow(error: unknown): boolean {
  return error instanceof StaleLeaseError ||
    error instanceof FlowNotFoundError ||
    error instanceof FlowWrongStateError;
}

/** What a handler threw, so that it is not taken for trouble with the server. */
export class HandlerFailure extends Error {
  constructor(readonly thrown: unknown) {
    super("the handler threw", { cause: thrown });
    this.name = "HandlerFailure";
  }
}

/** The error to give to the caller of the worker: a handler's own one comes out as it was thrown. */
export function thrownError(error: unknown): unknown {
  return error instanceof HandlerFailure ? error.thrown : error;
}

/** Whether the server could not be asked, or not now: a later try may work. */
export function lostTheServer(error: unknown): boolean {
  if (error instanceof HandlerFailure) return false;
  const seen = new Set<unknown>();
  let cause: unknown = error;
  while (cause instanceof Error && !seen.has(cause)) {
    seen.add(cause);
    if (cause instanceof RequestNotSentError) return false;
    if (cause instanceof HTTPTransportError) {
      if (cause.retryable === true) return true;
      if (cause.retryable === false) return false;
      if (cause.statusCode != null) return isTransientHTTPStatus(cause.statusCode);
      cause = cause.cause;
      continue;
    }
    if (
      cause instanceof ConnectionClosedError ||
      cause instanceof OverloadedError ||
      cause instanceof RequestTimeoutError
    ) return true;
    if (cause instanceof FerricStoreError) {
      if (cause.retryable === true) return true;
      if (cause.retryable === false) return false;
      cause = cause.cause;
      continue;
    }
    if (isNetworkError(cause)) return true;
    if (!(cause instanceof QueueCompletionError)) return false;
    cause = cause.cause;
  }
  return false;
}

function isTransientHTTPStatus(status: number): boolean {
  return status === 408 || status === 425 || status === 429 || status >= 500;
}

function isOversizedHTTPError(error: HTTPTransportError): boolean {
  if (error.statusCode === 413) return true;
  if (error.cause instanceof RequestFrameTooLargeError) return true;
  return error.retryable === false && error.message.includes("maxRequestBytes");
}

/** An error of the operating system or fetch about a connection or abort, such as `ECONNREFUSED`. */
function isNetworkError(error: unknown, seen = new Set<unknown>()): boolean {
  let current: unknown = error;
  while (current instanceof Error && !seen.has(current)) {
    seen.add(current);
    if (current.name === "AbortError" || current.name === "TimeoutError") return true;
    if (current instanceof AggregateError && current.errors.some((each) => isNetworkError(each, seen))) {
      return true;
    }
    const { code, syscall } = current as NodeJS.ErrnoException;
    if (typeof code === "string" && (typeof syscall === "string" || /^(?:E[A-Z]+|UND_ERR_[A-Z_]+)$/u.test(code))) {
      return true;
    }
    current = current.cause;
  }
  return false;
}

/** Tells the program what the worker could cope with by itself. */
export function warnOfWorker(options: WorkerConfig, message: string, error: unknown): void {
  if (options.onWarning == null) {
    const detail = error instanceof Error ? `${error.name}: ${error.message}` : String(error);
    process.emitWarning(`${message}: ${detail}`, "FerricStoreWorkerWarning");
    return;
  }
  try {
    options.onWarning(message, error);
  } catch {
    // The worker goes on whatever the program does with the message.
  }
}

/**
 * How long a worker's loop waits after it lost the server. Each time in a row is longer.
 *
 * A worker that has not reached the server yet ends: its address may be wrong.
 */
export class ServerPauses {
  private nextMs = FIRST_PAUSE_MS;
  private until = 0;
  private wasReached = false;

  constructor(private readonly options: WorkerConfig) {}

  /** Say that the server answered. */
  reached(): void {
    this.wasReached = true;
    this.nextMs = FIRST_PAUSE_MS;
  }

  /** The pause in milliseconds, or nothing when the worker cannot go on. */
  after(error: unknown): number | undefined {
    if (!this.wasReached || !lostTheServer(error)) return undefined;
    // Several handlers notice the same outage at about the same time. A timer may fire a little
    // before its time, and then this is the next try.
    const left = this.until - performance.now();
    if (left >= 1) return left;
    const pauseMs = Math.max(this.nextMs, error instanceof FerricStoreError ? error.retryAfterMs ?? 0 : 0);
    this.nextMs = Math.min(this.nextMs * 2, LONGEST_PAUSE_MS);
    this.until = performance.now() + pauseMs;
    warnOfWorker(this.options, `the worker lost the server and asks again in ${pauseMs} ms`, error);
    return pauseMs;
  }
}

/**
 * Counts what the server took of a batch, and the Flows that were lost to others.
 *
 * Any other refusal is kept until all of the batch had its turn.
 */
export class Settlement {
  lost = 0;
  taken = 0;
  /** The first refusal that was not about a lost Flow. */
  refusal?: { readonly error: unknown };
  private firstLost?: unknown;

  /** Count what the server answered for each Flow of a batch, an error or not. */
  count(results: readonly unknown[]): this {
    for (const result of results) {
      if (result instanceof Error) this.refused(result);
      else this.taken += 1;
    }
    return this;
  }

  /** Keep the refusal of `flows` Flows. Those that another worker has are only counted. */
  refused(error: unknown, flows = 1): this {
    if (isLostFlow(error)) {
      this.lost += flows;
      this.firstLost ??= error;
    } else {
      this.refusal ??= { error };
    }
    return this;
  }

  /** Tell the program about the Flows that were lost. */
  warn(options: WorkerConfig): this {
    if (this.lost > 0) {
      const flows = this.lost === 1 ? "a Flow when it was done with it" : `${this.lost} Flows when it was done with them`;
      warnOfWorker(options, `the worker no longer held ${flows}`, this.firstLost);
    }
    return this;
  }

  /** Throw the first refusal, when there was one. */
  throwRefusal(): void {
    if (this.refusal != null) throwUnknown(this.refusal.error);
  }
}

/** Throw what a worker met, as the caller should see it. */
export function throwUnknown(error: unknown): never {
  const thrown = thrownError(error);
  throw thrown instanceof Error ? thrown : new Error("FerricStore worker failed", { cause: thrown });
}

/**
 * Claims up to `asked` Flows, or as many as may run. Empty when no more may.
 *
 * The server gives a claim of a state with a running limit all it asks for or nothing. Its refusal
 * does not say how much room there is, so this tries the whole limit and then a single Flow. `full`
 * is called when there is no room at all.
 */
export async function claimWithinLimit<T>(
  asked: number,
  claim: (limit: number) => Promise<T[]>,
  full?: () => Promise<void>
): Promise<T[]> {
  let sizes: readonly number[];
  try {
    return await claim(asked);
  } catch (error) {
    sizes = smallerClaims(error, asked);
  }
  for (const size of sizes) {
    try {
      return await claim(size);
    } catch (error) {
      if (smallerClaims(error, size).length === 0) break;
    }
  }
  await full?.();
  return [];
}

/**
 * Wait a little for room under a running limit, no longer than the claim would have waited at the
 * server.
 */
export async function waitForRoom(blockMs: number | undefined, signal?: AbortSignal): Promise<void> {
  if (blockMs == null || blockMs <= 0) return;
  try {
    await sleep(Math.min(blockMs, LONGEST_WAIT_FOR_ROOM_MS), signal);
  } catch (error) {
    if (signal?.aborted !== true) throw error;
  }
}

/** Whether a claim was refused because as many Flows run as may. */
export function limitIsFull(error: unknown): boolean {
  return error instanceof GovernanceError && error.reason === "limit_exhausted";
}

function smallerClaims(error: unknown, asked: number): readonly number[] {
  if (!limitIsFull(error)) throw error;
  const raw = (error as GovernanceError).raw;
  const free = structuredIntegerField(raw, "free");
  if (free === 0) return [];
  const limit = structuredIntegerField(raw, "limit");
  const candidates = free != null
    ? [free, 1]
    : limit != null && limit > 1 ? [limit, 1] : [1];
  return [...new Set(candidates)].filter((size) => size > 0 && size < asked);
}

/**
 * Ends a Flow the way its handler said. When that cannot be stored, the Flow fails and says so: the
 * work is done, and doing it again would end the same way.
 */
export async function settleOrFail(
  client: FerricStoreClient,
  job: { readonly fencingToken: FencingToken; readonly id: string; readonly leaseToken: Buffer; readonly partitionKey?: string },
  settle: () => Promise<void>
): Promise<"failed" | "settled"> {
  try {
    await settle();
    return "settled";
  } catch (error) {
    if (!isUnstorable(error)) throw error;
    await client.fail(job.id, {
      error: unstorableError(error, client),
      fencingToken: job.fencingToken,
      leaseToken: job.leaseToken,
      partitionKey: job.partitionKey
    });
    return "failed";
  }
}

/** Whether an error was thrown before anything was sent, by a codec, local check, or payload size limit. */
export function isUnstorable(error: unknown): boolean {
  if (error instanceof HandlerFailure || isNetworkError(error)) return false;
  const seen = new Set<unknown>();
  let current: unknown = error;
  while (current instanceof Error && !seen.has(current)) {
    seen.add(current);
    if (isMarkedUnstorableError(current)) return true;
    if (current instanceof RequestFrameTooLargeError) return true;
    if (current instanceof HTTPTransportError && isOversizedHTTPError(current)) return true;
    current = current.cause;
  }
  return false;
}

/** What a Flow keeps as its error when what its handler returned cannot be sent. */
export function unstorableError(error: unknown, client: FerricStoreClient): unknown {
  const cause = error instanceof Error ? error : new Error(String(error));
  const message = `what the handler returned cannot be stored: ${cause.name}: ${cause.message}`;
  const payload = { message, name: cause.name };
  try {
    client.codec.encode(payload);
    return payload;
  } catch {
    return message;
  }
}
