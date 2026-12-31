/**
 * The base of every error this SDK makes for a failed command or connection.
 *
 * Catch it to tell a FerricStore failure from a bug in your own code. More specific failures are
 * subclasses, so test for those first. An answer such as `WRONGTYPE …` that has no class of its own
 * arrives as this class itself, with the server's text in `message`.
 *
 * @example Treat known failures differently, pass on the rest
 * ```ts
 * try {
 *   await client.create("order-1001", { type: "order", partitionKey: "customer-42" });
 * } catch (error) {
 *   if (error instanceof FlowAlreadyExistsError) console.log("this order was placed before");
 *   else if (error instanceof FerricStoreError) console.error(error.code, error.message);
 *   else throw error;
 * }
 * ```
 */
export class FerricStoreError extends Error {
  /**
   * A short fixed name for the kind of error, such as `stale_lease`. Use it in logs and metrics;
   * `instanceof` is the better test in code.
   */
  readonly code: string = "ferricstore_error";
  /**
   * What the server sent, undecoded, or the local error that was wrapped. `undefined` when there is
   * none.
   */
  readonly raw: unknown;
  /**
   * Whether the server says that the same command may succeed later. `undefined` when it did not
   * say.
   */
  readonly retryable: boolean | undefined;
  /**
   * Whether the server says that the command had no effect, so sending it again cannot do the work
   * twice. `undefined` when it did not say.
   */
  readonly safeToRetry: boolean | undefined;
  /**
   * How long the server asks you to wait before the next try, in milliseconds. `undefined` when it
   * did not say.
   */
  readonly retryAfterMs: number | undefined;

  /**
   * Makes an error. Applications normally only catch these; a test double may want to throw one.
   *
   * @param message - The text to show.
   * @param options - The original answer or error, and what is known about trying again. Fields
   *   left out are read from `raw` when it holds them.
   */
  constructor(message: string, options: {
    raw?: unknown;
    cause?: unknown;
    retryable?: boolean;
    safeToRetry?: boolean;
    retryAfterMs?: number;
  } = {}) {
    super(message, { cause: options.cause });
    this.name = new.target.name;
    this.raw = options.raw;
    this.retryable = options.retryable ?? structuredBooleanField(options.raw, "retryable");
    this.safeToRetry = options.safeToRetry ?? structuredBooleanField(options.raw, "safe_to_retry");
    this.retryAfterMs = options.retryAfterMs ?? structuredIntegerField(options.raw, "retry_after_ms");
  }
}

/**
 * Whether a failed request can have reached the server.
 *
 * `"unsent"` means it certainly did not, so sending it again is safe. `"possibly_sent"` means the
 * server may have done the work although no answer came.
 *
 * @example Only repeat what was certainly not done
 * ```ts
 * async function incrementOnce(key: string): Promise<void> {
 *   try {
 *     await client.kv.incr(key);
 *   } catch (error) {
 *     if (!(error instanceof ConnectionClosedError) || error.requestDisposition !== "unsent") throw error;
 *     await client.kv.incr(key);
 *   }
 * }
 * ```
 */
export type RequestDisposition = "unsent" | "possibly_sent";
/**
 * The old name of {@link RequestDisposition}.
 *
 * @deprecated Use RequestDisposition; retained for source compatibility.
 */
export type ConnectionRequestDisposition = RequestDisposition;

/**
 * An HTTP request failed: the network, the status code, or an answer that is not FerricStore's.
 *
 * Errors of a single command (a missing Flow, a wrong type) arrive as their own classes, also over
 * HTTP. This one means that the request as a whole did not work.
 *
 * @example Tell a wrong password from a server that is away
 * ```ts
 * try {
 *   await client.ping();
 * } catch (error) {
 *   if (error instanceof HTTPTransportError && error.statusCode === 401) {
 *     throw new Error("the user name or password is wrong", { cause: error });
 *   }
 *   throw error;
 * }
 * ```
 */
export class HTTPTransportError extends FerricStoreError {
  /** Always `http_transport`. */
  override readonly code = "http_transport";
  /** Whether the request can have reached the server. `undefined` when that is not known. */
  readonly requestDisposition: RequestDisposition | undefined;
  /** The HTTP status, such as 401 or 503. `undefined` when no answer came. */
  readonly statusCode: number | undefined;

  /**
   * Makes an HTTP error, for a test double.
   *
   * @param message - The text to show.
   * @param options - The status code, whether the request can have been sent, and what is known
   *   about trying again.
   */
  constructor(message: string, options: ConstructorParameters<typeof FerricStoreError>[1] & {
    requestDisposition?: RequestDisposition;
    statusCode?: number;
  } = {}) {
    const disposition = options.requestDisposition;
    super(message, {
      ...options,
      retryable: options.retryable ?? (disposition === "unsent" ? false : undefined),
      safeToRetry: options.safeToRetry ?? (
        disposition === "unsent" ? true : disposition === "possibly_sent" ? false : undefined
      )
    });
    this.requestDisposition = disposition;
    this.statusCode = options.statusCode;
  }
}

/**
 * The connection closed before the answer came.
 *
 * The client connects again for the next command. Whether this one ran is told by
 * {@link requestDisposition}. The SDK already repeated it when it was certainly unsent, as far as
 * `maxRetries` allows.
 *
 * @example Repeat a read, but not a payment
 * ```ts
 * async function readPrice(sku: string): Promise<unknown> {
 *   try {
 *     return await client.kv.get(`price:${sku}`);
 *   } catch (error) {
 *     if (!(error instanceof ConnectionClosedError)) throw error;
 *     return await client.kv.get(`price:${sku}`); // reading twice does no harm
 *   }
 * }
 * ```
 */
export class ConnectionClosedError extends FerricStoreError {
  /** Always `connection_closed`. */
  override readonly code = "connection_closed";
  /** `"unsent"` when the command certainly did not reach the server, otherwise `"possibly_sent"`. */
  readonly requestDisposition: RequestDisposition;

  /**
   * Makes a closed-connection error, for a test double.
   *
   * @param requestDisposition - Whether the command can have reached the server.
   * @param options - The original error, and a text to show instead of the standard one.
   */
  constructor(
    requestDisposition: RequestDisposition,
    options: { raw?: unknown; cause?: unknown; message?: string } = {}
  ) {
    super(
      options.message ?? (requestDisposition === "unsent"
        ? "FerricStore connection is closed"
        : "FerricStore connection closed"),
      options
    );
    this.requestDisposition = requestDisposition;
  }
}

/**
 * No answer came within the time limit of the request.
 *
 * The command may still run on the server. Change the limit with `timeoutMs` in the connection
 * options. Commands that wait on purpose, such as a blocking claim, get their waiting time added.
 *
 * @example Log how long was waited
 * ```ts
 * try {
 *   await client.get("order-1001");
 * } catch (error) {
 *   if (error instanceof RequestTimeoutError) console.warn(`no answer after ${error.timeoutMs} ms`);
 *   throw error;
 * }
 * ```
 */
export class RequestTimeoutError extends FerricStoreError {
  /** Always `request_timeout`. */
  override readonly code = "request_timeout";
  /** `"unsent"` when the request was still waiting in this process, otherwise `"possibly_sent"`. */
  readonly requestDisposition: RequestDisposition;
  /** The limit that was reached, in milliseconds. */
  readonly timeoutMs: number;

  /**
   * Makes a timeout error, for a test double.
   *
   * @param timeoutMs - The limit that was reached, in milliseconds.
   * @param requestDisposition - Whether the command can have reached the server.
   * @param options - The original error.
   */
  constructor(
    timeoutMs: number,
    requestDisposition: RequestDisposition,
    options: { raw?: unknown; cause?: unknown } = {}
  ) {
    super(`FerricStore request timed out after ${timeoutMs}ms`, options);
    this.requestDisposition = requestDisposition;
    this.timeoutMs = timeoutMs;
  }
}

/**
 * The SDK refused or failed to send the request, so the server knows nothing about it.
 *
 * Typical reasons: the client is closed, a command is larger than the limit, or a value cannot be
 * encoded. Trying again helps only after you removed the reason.
 *
 * @example Notice that the program is already closing
 * ```ts
 * try {
 *   await client.kv.set("last-seen", "now");
 * } catch (error) {
 *   if (!(error instanceof RequestNotSentError)) throw error;
 *   console.log("skipped, the client is closed");
 * }
 * ```
 */
export class RequestNotSentError extends FerricStoreError {
  /** Always `request_not_sent`. */
  override readonly code = "request_not_sent";
  /** Always `"unsent"`. */
  readonly requestDisposition = "unsent" as const;

  /**
   * Makes an error for a request that was not sent, for a test double.
   *
   * @param message - The text to show.
   * @param options - The original error.
   */
  constructor(message: string, options: { raw?: unknown; cause?: unknown } = {}) {
    super(message, { ...options, retryable: false, safeToRetry: true });
  }
}

/** @internal Preserve a local cause while attaching an explicit unsent outcome. */
export function requestNotSentError(error: unknown, message?: string): RequestNotSentError {
  if (error instanceof RequestNotSentError) return error;
  return new RequestNotSentError(
    message ?? (error instanceof Error ? error.message : String(error)),
    { cause: error, raw: error }
  );
}

/**
 * There is no Flow with this id in this partition.
 *
 * The id may be wrong, the partition key may be missing, or the Flow has finished and its keeping
 * time is over. Reading with {@link FerricStoreClient.get} gives `undefined` instead of this error.
 *
 * @example Cancel an order that may be gone already
 * ```ts
 * try {
 *   await client.signal("order-1001", { signal: "cancel", partitionKey: "customer-42" });
 * } catch (error) {
 *   if (!(error instanceof FlowNotFoundError)) throw error;
 * }
 * ```
 */
export class FlowNotFoundError extends FerricStoreError {
  /** Always `flow_not_found`. */
  override readonly code = "flow_not_found";
}

/**
 * The Flow is not in the state the command needs.
 *
 * Someone else moved it on, or the command belongs to another step. Read the Flow again and decide
 * from its present state; repeating the same command gives the same error.
 *
 * A signal with `ifState` and `transitionTo` is the exception: it throws a plain
 * {@link FerricStoreError} with the text "ERR flow state mismatch".
 *
 * @example Accept that somebody else let the parcels go already
 * ```ts
 * const held = await client.list("parcel", { partitionKey: "customer-42", state: "on-hold" });
 * try {
 *   await client.transitionMany("customer-42", {
 *     fromState: "on-hold",
 *     toState: "ship",
 *     items: held.map(({ id, fencingToken }) => ({ id, fencingToken, leaseToken: Buffer.from("-") }))
 *   });
 * } catch (error) {
 *   if (!(error instanceof FlowWrongStateError)) throw error;
 *   console.log("the parcels are no longer on hold");
 * }
 * ```
 */
export class FlowWrongStateError extends FerricStoreError {
  /** Always `flow_wrong_state`. */
  override readonly code = "flow_wrong_state";
}

/**
 * You no longer hold the lease of this Flow, so your result was refused.
 *
 * The lease ran out and another worker may have taken the Flow. Stop working on it and do not
 * repeat the command. When it happens often, claim with a longer `leaseMs` or extend the lease
 * during the work; {@link QueueWorker} does that for you.
 *
 * @example Drop the result of a job that took too long
 * ```ts
 * try {
 *   await client.complete("video-7", { leaseToken: job.leaseToken, fencingToken: job.fencingToken, partitionKey: job.partitionKey });
 * } catch (error) {
 *   if (!(error instanceof StaleLeaseError)) throw error;
 *   console.warn("another worker has video-7 now");
 * }
 * ```
 */
export class StaleLeaseError extends FerricStoreError {
  /** Always `stale_lease`. */
  override readonly code = "stale_lease";
}

/**
 * The policy of a Flow type changed since you read it, so your change was refused.
 *
 * You asked for that check with `expectedGeneration`. Read the policy again, make your change on
 * the new version and send that.
 *
 * @example Change a policy only if nobody else did
 * ```ts
 * const policy = await client.policyGet("order");
 * try {
 *   await client.installPolicy("order", { maxActiveMs: 3_600_000, expectedGeneration: policy.generation });
 * } catch (error) {
 *   if (!(error instanceof StalePolicyGenerationError)) throw error;
 *   console.log("someone changed the policy, look at it again");
 * }
 * ```
 */
export class StalePolicyGenerationError extends FerricStoreError {
  /** Always `stale_policy_generation`. */
  override readonly code = "stale_policy_generation";
}

/**
 * There is a Flow with this id already.
 *
 * For a request that may arrive twice this is good news: the work was accepted before. Pass
 * `idempotent: true` to {@link FerricStoreClient.create} when you want no error in that case.
 *
 * @example Answer a repeated order like the first one
 * ```ts
 * try {
 *   await client.create("order-1001", { type: "order", partitionKey: "customer-42" });
 * } catch (error) {
 *   if (!(error instanceof FlowAlreadyExistsError)) throw error;
 * }
 * ```
 */
export class FlowAlreadyExistsError extends FerricStoreError {
  /** Always `flow_already_exists`. */
  override readonly code = "flow_already_exists";
}

/**
 * Another owner holds the lock that you tried to take with {@link FerricStoreClient.lock}.
 *
 * @example Leave the job to the server that has it
 * ```ts
 * try {
 *   await client.lock("lock:nightly-report", "server-3", 60_000);
 * } catch (error) {
 *   if (!(error instanceof LockHeldError)) throw error;
 *   console.log("another server makes the report");
 * }
 * ```
 */
export class LockHeldError extends FerricStoreError {
  /** Always `lock_held`. */
  override readonly code = "lock_held";
}

/**
 * Which rule refused a call. In {@link GovernanceError.reason}.
 *
 * - `budget_exhausted`: the budget has not that much left. `error.retryAfterMs` says when it starts
 *   anew.
 * - `limit_exhausted`: no credits are left, or as many Flows run as the policy allows.
 * - `effect_denied`: a policy does not allow this effect.
 * - `approval_required`: somebody has to approve first.
 * - `circuit_open`: the circuit is open.
 * - `governance_unavailable`: the server could not look at the rules now.
 *
 * @example Wait only for what comes back by itself
 * ```ts
 * const worthWaiting = (reason: GovernanceReason | undefined) =>
 *   reason === "budget_exhausted" || reason === "limit_exhausted";
 * ```
 */
export type GovernanceReason =
  | "approval_required"
  | "budget_exhausted"
  | "circuit_open"
  | "effect_denied"
  | "governance_unavailable"
  | "limit_exhausted";

const GOVERNANCE_REASONS: ReadonlyMap<string, GovernanceReason> = new Map([
  ["GOVERNANCE_APPROVAL_REQUIRED", "approval_required"],
  ["GOVERNANCE_BUDGET_EXHAUSTED", "budget_exhausted"],
  ["GOVERNANCE_CIRCUIT_OPEN", "circuit_open"],
  ["GOVERNANCE_EFFECT_DENIED", "effect_denied"],
  ["GOVERNANCE_LIMIT_EXCEEDED", "limit_exhausted"],
  ["GOVERNANCE_UNAVAILABLE", "governance_unavailable"]
]);

/**
 * A rule of yours said no: a budget is used up, a limit is full, an effect is not allowed.
 *
 * Nothing was done. Ask again when there is room, or do something else.
 *
 * @example Wait until the budget starts anew
 * ```ts
 * try {
 *   await client.budgetReserve("sms:acme", 60, { limit: 100, windowMs: 60_000 });
 * } catch (error) {
 *   if (!(error instanceof GovernanceError)) throw error;
 *   console.log(error.reason, "again in", error.retryAfterMs, "ms");
 * }
 * ```
 */
export class GovernanceError extends FerricStoreError {
  /** Always `governance_refused`. */
  override readonly code = "governance_refused";
  /** Which rule it was. `undefined` when the server did not say. */
  readonly reason: GovernanceReason | undefined;

  /**
   * The SDK makes it.
   *
   * @param message - What went wrong.
   * @param options - What the server sent, and what it says about another try.
   */
  constructor(message: string, options: ConstructorParameters<typeof FerricStoreError>[1] = {}) {
    super(message, options);
    this.reason = governanceReason(options.raw) ?? (saysLimitIsFull(message) ? "limit_exhausted" : undefined);
  }
}

/**
 * How a claim refused by a limit begins where the server has no room for the code, as in the answer
 * to a completion and a claim in one request.
 */
function saysLimitIsFull(message: string): boolean {
  const normalized = message.startsWith("ERR ") ? message.slice(4) : message;
  return normalized.startsWith("Governance credits exhausted for ") ||
    normalized.startsWith("Governance limit exceeded");
}

function governanceReason(raw: unknown): GovernanceReason | undefined {
  return GOVERNANCE_REASONS.get(structuredStringField(raw, "code") ?? "");
}

/**
 * You tried to extend or give back a lock that you do not hold any more.
 *
 * Its time ran out during your work, and someone else may have taken it. Stop the work that the
 * lock protects.
 *
 * @example Stop when the lock is lost
 * ```ts
 * async function stillMine(): Promise<boolean> {
 *   try {
 *     return await client.extendLock("lock:import", "server-3", 30_000) === 1;
 *   } catch (error) {
 *     if (error instanceof LockNotOwnedError) return false;
 *     throw error;
 *   }
 * }
 * ```
 */
export class LockNotOwnedError extends FerricStoreError {
  /** Always `lock_not_owned`. */
  override readonly code = "lock_not_owned";
}

/**
 * The command is not one the server or this connection can run: wrong arguments, or not allowed
 * here.
 *
 * It points to a mistake in the program, or to a feature the transport does not have, such as
 * signing in with a command on a client that reconnects. Trying again does not help.
 *
 * @example See why a command is refused
 * ```ts
 * try {
 *   await client.command("SET", "only-a-key");
 * } catch (error) {
 *   if (error instanceof InvalidCommandError) console.error(error.message);
 * }
 * ```
 */
export class InvalidCommandError extends FerricStoreError {
  /** Always `invalid_command`. */
  override readonly code = "invalid_command";
}

/**
 * The server, or this client's own queue, has too much to do right now.
 *
 * Creating Flows already waits and tries again by itself, as the option `backpressure` says; you
 * see this error when that was not enough. Wait for {@link FerricStoreError.retryAfterMs}, then
 * send less at once.
 *
 * @example Tell the caller to come back
 * ```ts
 * try {
 *   await client.create("order-1001", { type: "order", partitionKey: "customer-42" });
 * } catch (error) {
 *   if (!(error instanceof OverloadedError)) throw error;
 *   console.log(`503, Retry-After: ${Math.ceil((error.retryAfterMs ?? 1_000) / 1_000)}`);
 * }
 * ```
 */
export class OverloadedError extends FerricStoreError {
  /** Always `overloaded`. */
  override readonly code = "overloaded";
  /** What is overloaded, such as `lane_queue_full`. `undefined` when the server did not say. */
  readonly reason: string | undefined;

  /**
   * Makes an overload error, for a test double.
   *
   * @param message - The text to show.
   * @param options - The server's answer, how long to wait, and the reason. Without `raw` the error
   *   counts as safe to retry.
   */
  constructor(
    message: string,
    options: {
      raw?: unknown;
      cause?: unknown;
      retryAfterMs?: number;
      reason?: string;
      retryable?: boolean;
      safeToRetry?: boolean;
    } = {}
  ) {
    const local = options.raw == null;
    super(message, {
      ...options,
      retryable: options.retryable ?? (local ? true : undefined),
      safeToRetry: options.safeToRetry ?? (local ? true : undefined)
    });
    this.reason = options.reason;
  }
}

/**
 * The node you asked does not lead this shard any more, so it cannot run the command.
 *
 * A client made for a cluster asks for the new map and tries again by itself. You see this error
 * when that failed too, or on a client that is connected to a single node of a cluster: use
 * {@link FerricStoreClient.fromUrls} there.
 *
 * @example Connect to a cluster so that moves are followed
 * ```ts
 * const client = await FerricStoreClient.fromUrls([
 *   "ferric://fs0.example.com:6388",
 *   "ferric://fs1.example.com:6388"
 * ]);
 * ```
 */
export class RerouteError extends FerricStoreError {
  /** Always `reroute`. */
  override readonly code = "reroute";
}

/**
 * Why an S3 Flow archive operation was refused. In {@link ArchiveError.reason}.
 *
 * - `later_run_unreadable`: without `toMs`, a newer pack that may hold a later run of the same id
 *   could not be read; pass `toMs` to restore an earlier run.
 * - `later_run_deleted`: a later run of the same id was deleted from the bucket; pass `toMs` to
 *   select which run to restore.
 * - `reference_conflict`: a value referenced by the archived Flow now holds different bytes on the
 *   node (for example because the referenced Flow's id was reused).
 * - `reference_unreadable`: a value referenced by the archived Flow cannot be read on the node.
 * - `flow_too_large`: the archived Flow exceeds the single log-entry limit for restore (use
 *   {@link FerricStoreClient.archiveGet} to read it).
 * - `erase_incomplete`: some packs could not be rewritten or scanned during erase; resolve the
 *   underlying issue and call {@link FerricStoreClient.archiveErase} again.
 * - `store_unavailable`: the archive bucket could not be reached.
 * - `not_configured`: this node was started without an S3 archive configured.
 * - `unknown_class`: the requested archive class is not configured on this node.
 *
 * @example Check whether a restore needs an explicit toMs bound
 * ```ts
 * const needsToMs = (reason: ArchiveErrorReason | undefined) =>
 *   reason === "later_run_unreadable" || reason === "later_run_deleted";
 * ```
 */
export type ArchiveErrorReason =
  | "erase_incomplete"
  | "flow_too_large"
  | "later_run_deleted"
  | "later_run_unreadable"
  | "not_configured"
  | "reference_conflict"
  | "reference_unreadable"
  | "store_unavailable"
  | "unknown_class";

/**
 * An S3 Flow archive command was refused for an archive-specific reason.
 *
 * Check {@link reason} to distinguish a damaged or deleted later run on restore, an incomplete
 * erase, an unconfigured node, or a temporarily unreachable bucket. `ERR flow already exists`,
 * `ERR flow not found`, and `busy` still arrive as {@link FlowAlreadyExistsError},
 * {@link FlowNotFoundError}, and {@link OverloadedError}.
 *
 * @example Handle a damaged or deleted later run during restore
 * ```ts
 * try {
 *   await client.archiveRestore("invoice-7", { partitionKey: "acme" });
 * } catch (error) {
 *   if (error instanceof ArchiveError && error.reason === "later_run_deleted") {
 *     console.warn("pass toMs to pick an earlier run");
 *   } else {
 *     throw error;
 *   }
 * }
 * ```
 */
export class ArchiveError extends FerricStoreError {
  /** Always `archive_error`. */
  override readonly code = "archive_error";
  /** Which archive failure occurred, when classified from the server's answer. */
  readonly reason: ArchiveErrorReason | undefined;

  /**
   * Makes an archive error, for a test double.
   *
   * @param message - The server's error text.
   * @param options - The archive error reason, raw response, and retry metadata.
   */
  constructor(
    message: string,
    options: ConstructorParameters<typeof FerricStoreError>[1] & {
      reason?: ArchiveErrorReason;
    } = {}
  ) {
    super(message, options);
    this.reason = options.reason ?? archiveErrorReason(message);
  }
}

function archiveErrorReason(message: string): ArchiveErrorReason | undefined {
  const lower = message.toLowerCase();
  if (lower.includes("a later flow of the id may be in a pack that cannot be read")) {
    return "later_run_unreadable";
  }
  if (lower.includes("a later flow of the id was in") && lower.includes("deleted")) {
    return "later_run_deleted";
  }
  if (lower.includes("the flow refers to") && lower.includes("names another value")) {
    return "reference_conflict";
  }
  if (lower.includes("the flow refers to") && lower.includes("cannot be read")) {
    return "reference_unreadable";
  }
  if (lower.includes("flow is too large")) {
    return "flow_too_large";
  }
  if (lower.includes("not all is erased")) {
    return "erase_incomplete";
  }
  if (lower.includes("the archive cannot be read now")) {
    return "store_unavailable";
  }
  if (lower.includes("this node has no archive class")) {
    return "unknown_class";
  }
  if (/this node has no archive(?::|\s|$)/u.test(lower)) {
    return "not_configured";
  }
  return undefined;
}

const OVERLOAD_CODES = new Set([
  "backpressure",
  "busy",
  "flow_control_window_exhausted",
  "lane_queue_full",
  "overloaded"
]);

/**
 * Turns a server's error text into the matching error class.
 *
 * You need it only when you write your own {@link CommandExecutor} or read raw pipeline answers.
 *
 * @param message - The server's error text.
 * @param raw - The whole answer, from which the retry fields are read.
 * @param cause - The original error, if there is one.
 * @param status - The status code of the native protocol, if there is one.
 * @returns The most specific error for the text, {@link FerricStoreError} when nothing fits.
 *
 * @example Classify an error from another tool
 * ```ts
 * const error = classifyServerError("ERR flow already exists");
 * console.log(error instanceof FlowAlreadyExistsError); // true
 * ```
 */
export function classifyServerError(
  message: string,
  raw?: unknown,
  cause?: unknown,
  status?: number | string
): FerricStoreError {
  const lower = message.toLowerCase();
  const structuredCode = structuredStringField(raw, "code");
  const code = structuredCode?.toLowerCase();
  const retry = {
    retryable: structuredBooleanField(raw, "retryable"),
    safeToRetry: structuredBooleanField(raw, "safe_to_retry"),
    retryAfterMs: structuredIntegerField(raw, "retry_after_ms") ?? intField(lower, "retry_after_ms")
  };

  if (isRerouteStatus(status) || code === "reroute") {
    return new RerouteError(message, { cause, raw, ...definedRetryMetadata(retry) });
  }
  if (isBusyStatus(status) || isOverloadCode(structuredCode) || overloadMessage(lower)) {
    return new OverloadedError(message, {
      cause,
      raw,
      ...definedRetryMetadata({ ...retry, retryable: retry.retryable ?? true }),
      reason: structuredStringField(raw, "reason") ?? structuredCode ?? stringField(lower, "reason"),
      retryAfterMs: retry.retryAfterMs
    });
  }
  if (governanceReason(raw) != null || saysLimitIsFull(message)) {
    return new GovernanceError(message, { cause, raw, ...definedRetryMetadata(retry) });
  }
  if (code === "flow_already_exists" || (lower.includes("flow") && lower.includes("already exists"))) {
    return new FlowAlreadyExistsError(message, { cause, raw });
  }
  if (lower.includes("flow wrong state") || code === "flow_wrong_state") {
    return new FlowWrongStateError(message, { cause, raw });
  }
  if (
    code === "stale_lease"
    || code === "stale_flow_lease"
    || lower.includes("stale flow lease")
    || lower.includes("stale lease")
    || lower.includes("stale token")
  ) {
    return new StaleLeaseError(message, { cause, raw });
  }
  if (
    code === "stale_generation"
    || code === "stale_policy_generation"
    || code === "stale_flow_policy_generation"
    || lower.includes("stale flow policy generation")
    || lower.includes("stale policy generation")
  ) {
    return new StalePolicyGenerationError(message, { cause, raw });
  }
  if (
    code === "flow_not_found"
    || (lower.includes("flow") && (lower.includes("not found") || lower.includes("does not exist")))
  ) {
    return new FlowNotFoundError(message, { cause, raw });
  }
  if (code === "lock_held" || lower.includes("lock is held") || lower.includes("held by another owner")) {
    return new LockHeldError(message, { cause, raw });
  }
  if (code === "lock_not_owned" || lower.includes("not the lock owner") || lower.includes("lock does not exist")) {
    return new LockNotOwnedError(message, { cause, raw });
  }
  if (code === "invalid_command" || lower.includes("wrong number of arguments") || lower.includes("syntax error")) {
    return new InvalidCommandError(message, { cause, raw });
  }
  const archiveReason = archiveErrorReason(message);
  if (archiveReason != null) {
    const archiveRetryable = retry.retryable ?? (archiveReason === "store_unavailable" ? true : false);
    const archiveSafeToRetry = retry.safeToRetry ?? (
      archiveReason === "erase_incomplete" ? false : true
    );
    return new ArchiveError(message, {
      cause,
      raw,
      reason: archiveReason,
      ...definedRetryMetadata({
        ...retry,
        retryable: archiveRetryable,
        safeToRetry: archiveSafeToRetry
      })
    });
  }

  return new FerricStoreError(message, { cause, raw, ...definedRetryMetadata(retry) });
}

/**
 * Turns an error of another client library into this SDK's classes, when it came from the server.
 *
 * @param error - Anything that was thrown.
 * @returns A {@link FerricStoreError} for a server error, otherwise the same value.
 *
 * @example In an executor built on another library
 * ```ts
 * async function send(run: () => Promise<unknown>): Promise<unknown> {
 *   try {
 *     return await run();
 *   } catch (error) {
 *     throw mapException(error);
 *   }
 * }
 * ```
 */
export function mapException(error: unknown): unknown {
  if (error instanceof FerricStoreError) {
    return error;
  }

  if (!(error instanceof Error)) {
    return error;
  }

  const message = error.message;
  const serverLike =
    error.name === "ResponseError" ||
    message.startsWith("ERR ") ||
    message.startsWith("WRONGTYPE ") ||
    message.startsWith("DISTLOCK ");

  if (!serverLike) {
    return error;
  }

  return classifyServerError(message, error, error);
}

function intField(message: string, name: string): number | undefined {
  const match = new RegExp(`\\b${name}=([0-9]+)\\b`).exec(message);
  return match?.[1] == null ? undefined : nonNegativeSafeIntegerText(match[1]);
}

function isBusyStatus(status: number | string | undefined): boolean {
  return status === 4 || (typeof status === "string" && (status === "4" || status.toLowerCase() === "busy"));
}

function isRerouteStatus(status: number | string | undefined): boolean {
  return status === 5 || (typeof status === "string" && (status === "5" || status.toLowerCase() === "reroute"));
}

function isOverloadCode(code: string | undefined): boolean {
  return code != null && OVERLOAD_CODES.has(code.toLowerCase());
}

function overloadMessage(message: string): boolean {
  return /\boverloaded\b/u.test(message) || /(?:^|\s)busy(?:\s|:|$)/u.test(message);
}

export function structuredIntegerField(raw: unknown, name: string): number | undefined {
  const value = structuredField(raw, name);
  if (typeof value === "number") {
    return Number.isSafeInteger(value) && value >= 0 ? value : undefined;
  }
  if (typeof value === "bigint") {
    return value >= 0n && value <= BigInt(Number.MAX_SAFE_INTEGER) ? Number(value) : undefined;
  }
  const text = binaryText(value);
  return text == null ? undefined : nonNegativeSafeIntegerText(text);
}

function structuredBooleanField(raw: unknown, name: string): boolean | undefined {
  const value = structuredField(raw, name);
  if (typeof value === "boolean") return value;
  const text = binaryText(value)?.toLowerCase();
  if (text === "true" || text === "1") return true;
  if (text === "false" || text === "0") return false;
  return undefined;
}

function definedRetryMetadata(metadata: {
  readonly retryable?: boolean;
  readonly safeToRetry?: boolean;
  readonly retryAfterMs?: number;
}): { retryable?: boolean; safeToRetry?: boolean; retryAfterMs?: number } {
  return {
    ...(metadata.retryable == null ? {} : { retryable: metadata.retryable }),
    ...(metadata.safeToRetry == null ? {} : { safeToRetry: metadata.safeToRetry }),
    ...(metadata.retryAfterMs == null ? {} : { retryAfterMs: metadata.retryAfterMs })
  };
}

function nonNegativeSafeIntegerText(value: string): number | undefined {
  if (!/^[0-9]+$/u.test(value)) return undefined;
  const parsed = Number.parseInt(value, 10);
  return Number.isSafeInteger(parsed) && parsed >= 0 ? parsed : undefined;
}

function structuredStringField(raw: unknown, name: string): string | undefined {
  return binaryText(structuredField(raw, name));
}

function structuredField(raw: unknown, name: string): unknown {
  if (raw instanceof Map) {
    if (raw.has(name)) return raw.get(name);
    for (const [key, value] of raw.entries()) {
      if (binaryText(key) === name) return value;
    }
    return undefined;
  }
  if (typeof raw === "object" && raw != null && Object.hasOwn(raw, name)) {
    return (raw as Record<string, unknown>)[name];
  }
  return undefined;
}

function binaryText(value: unknown): string | undefined {
  if (typeof value === "string") return value;
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) return Buffer.from(value).toString("utf8");
  return undefined;
}

function stringField(message: string, name: string): string | undefined {
  const match = new RegExp(`\\b${name}=([a-z0-9_:-]+)\\b`).exec(message);
  return match?.[1];
}
