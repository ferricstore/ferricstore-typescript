import {
  ConnectionClosedError,
  FerricStoreError,
  HTTPTransportError,
  InvalidCommandError,
  OverloadedError,
  RequestNotSentError,
  RequestTimeoutError,
  RerouteError
} from "./errors.js";
import { setLongTimeout, type CommandArgument, type LongTimer } from "./internal.js";
import {
  getClientCloseSignal,
  getConfiguredUsername,
  getServerClockSample,
  recordServerClockSample,
  subscribeServerClock,
  type ServerClockSample
} from "./client-runtime-meta.js";
import {
  MAX_TEMPORARY_LOGIN_TTL_SECONDS,
  parseTemporaryLoginRenewalResponse,
  type LoginExpiringEvent,
  type TemporaryLoginRenewal
} from "./temporary-logins.js";

const INITIAL_BACKOFF_MS = 1_000;
const MAX_BACKOFF_MS = 30_000;
const MIN_DELAY_MS = 100;
const MAX_VALID_WALL_REMAINING_MS = MAX_TEMPORARY_LOGIN_TTL_SECONDS * 1_000;
const UNCALIBRATED_FALLBACK_MIN_MS = 1_000;
const UNCALIBRATED_FALLBACK_MAX_MS = 10_000;

/** @internal Minimal command-sending surface needed by {@link WorkerLoginKeeper}. */
export interface LoginKeeperTarget {
  commandArgs?(args: readonly CommandArgument[]): Promise<unknown>;
  executeCommandArgs?(args: readonly CommandArgument[]): Promise<unknown>;
  executeCommand?(...args: CommandArgument[]): Promise<unknown>;
}

/** @internal Options for {@link WorkerLoginKeeper}. */
export interface WorkerLoginKeeperOptions {
  readonly onDrain: (reason: LoginExpiringEvent["reason"], drainTimeoutMs?: number) => void | Promise<void>;
  readonly onLoginExpiring?: (event: LoginExpiringEvent) => void | Promise<void>;
  readonly signal?: AbortSignal;
  readonly nowMonoMs?: () => number;
  readonly nowWallMs?: () => number;
  readonly rng?: () => number;
  readonly setTimer?: (fn: () => void, ms: number) => LongTimer;
}

type KeeperState = "idle" | "probing" | "active" | "disabled" | "expiring" | "stopped";

/**
 * @internal
 *
 * Automatically self-renews a worker's temporary login (ADR-064 Decision 14) with zero
 * application configuration, using a 4-tier clock-skew-safe renewal schedule anchored to the
 * monotonic clock.
 */
export class WorkerLoginKeeper {
  private readonly nowMonoMs: () => number;
  private readonly nowWallMs: () => number;
  private readonly rng: () => number;
  private readonly setTimer: (fn: () => void, ms: number) => LongTimer;
  private state: KeeperState = "idle";
  private username?: string;
  private timer?: LongTimer;
  private scheduledRenewMonoMs?: number;
  private retryingFailure = false;
  private consecutiveFailures = 0;
  private lastExpiresAtMs = 0;
  private lastMaxExpiresAtMs: number | null = null;
  private calibration?: ServerClockSample;
  private unsubscribeClock?: () => void;
  private expiringNotified = false;
  private expiringCallbackPromise?: Promise<void>;
  private readonly abortCleanups: (() => void)[] = [];

  constructor(
    private readonly target: LoginKeeperTarget & object,
    private readonly options: WorkerLoginKeeperOptions
  ) {
    this.nowMonoMs = options.nowMonoMs ?? (() => performance.now());
    this.nowWallMs = options.nowWallMs ?? (() => Date.now());
    this.rng = options.rng ?? (() => Math.random());
    this.setTimer = options.setTimer ?? ((fn, ms) => {
      const timer = setLongTimeout(fn, ms);
      timer.unref();
      return timer;
    });
  }

  /** Whether self-renewal has been confirmed active for a temporary login with `MAX`. */
  get isActive(): boolean {
    return this.state === "active";
  }

  /** Start the zero-config probe and background self-renewal lifecycle. */
  start(): void {
    if (this.state !== "idle") return;
    const username = getConfiguredUsername(this.target);
    if (username == null || username === "" || username === "default") {
      this.state = "disabled";
      return;
    }
    this.username = username;
    this.calibration = getServerClockSample(this.target);
    this.state = "probing";

    this.attachAbortSignal(this.options.signal);
    this.attachAbortSignal(getClientCloseSignal(this.target));
    if (this.state !== "probing") return;

    this.unsubscribeClock = subscribeServerClock(this.target, (sample) => {
      this.onServerClockSample(sample);
    });

    void this.runRenewAttempt();
  }

  /**
   * Notify the keeper when a worker claim hits an authentication/revocation refusal.
   * Returns `true` when the keeper was active and took ownership by draining the worker.
   */
  handleAuthFailure(error: unknown): boolean {
    if (this.state !== "active" || !isPermanentActiveAuthError(error)) return false;
    this.triggerExpiry("revoked_or_expired", undefined);
    return true;
  }

  /** Stop renewal timers immediately and wait for any triggered `onLoginExpiring` callback. */
  async stop(): Promise<void> {
    this.cancelTimer();
    this.detachListeners();
    if (this.state !== "expiring") this.state = "stopped";
    if (this.expiringCallbackPromise != null) {
      await this.expiringCallbackPromise;
    }
  }

  private attachAbortSignal(signal: AbortSignal | undefined): void {
    if (signal == null) return;
    if (signal.aborted) {
      this.state = "stopped";
      this.cancelTimer();
      this.detachListeners();
      return;
    }
    const onAbort = (): void => {
      this.cancelTimer();
      this.detachListeners();
      if (this.state !== "expiring") this.state = "stopped";
    };
    signal.addEventListener("abort", onAbort, { once: true });
    this.abortCleanups.push(() => signal.removeEventListener("abort", onAbort));
  }

  private detachListeners(): void {
    this.unsubscribeClock?.();
    this.unsubscribeClock = undefined;
    for (const cleanup of this.abortCleanups.splice(0)) cleanup();
  }

  private cancelTimer(): void {
    this.timer?.cancel();
    this.timer = undefined;
    this.scheduledRenewMonoMs = undefined;
  }

  private onServerClockSample(sample: ServerClockSample): void {
    if (this.state !== "active" && this.state !== "probing") return;
    if (this.calibration == null || sample.marginMs <= this.calibration.marginMs) {
      this.calibration = sample;
    }
    if (
      this.state !== "active" ||
      this.retryingFailure ||
      this.lastMaxExpiresAtMs == null ||
      this.scheduledRenewMonoMs == null ||
      this.lastExpiresAtMs >= this.lastMaxExpiresAtMs
    ) {
      return;
    }
    const monoNow = this.nowMonoMs();
    const delayMs = this.computeNextDelayMs(this.lastExpiresAtMs, this.lastMaxExpiresAtMs, undefined, monoNow);
    const nextRenewMonoMs = monoNow + delayMs;
    if (nextRenewMonoMs < this.scheduledRenewMonoMs) {
      this.scheduleRenewIn(delayMs, false);
    }
  }

  private async runRenewAttempt(): Promise<void> {
    if (this.state !== "probing" && this.state !== "active") return;
    const username = this.username;
    if (username == null) return;
    const args: CommandArgument[] = ["ACL", "RENEW", username, "TTL", String(MAX_TEMPORARY_LOGIN_TTL_SECONDS)];

    let renewal: TemporaryLoginRenewal;
    try {
      const response = await executeKeeperCommand(this.target, args);
      if (this.state !== "probing" && this.state !== "active") return;
      renewal = parseTemporaryLoginRenewalResponse(response);
    } catch (error) {
      if (this.state !== "probing" && this.state !== "active") return;
      this.handleRenewError(error);
      return;
    }

    // Refresh any calibration captured during the command (e.g., HTTP Date header).
    const latestSample = getServerClockSample(this.target);
    if (latestSample != null && (this.calibration == null || latestSample.marginMs <= this.calibration.marginMs)) {
      this.calibration = latestSample;
    }

    this.consecutiveFailures = 0;
    this.retryingFailure = false;

    if (renewal.maxExpiresAtMs === null) {
      // Login was issued without MAX: self-renewal does not apply.
      this.state = "disabled";
      this.cancelTimer();
      this.detachListeners();
      return;
    }

    this.state = "active";
    this.lastExpiresAtMs = renewal.expiresAtMs;
    this.lastMaxExpiresAtMs = renewal.maxExpiresAtMs;

    const monoNow = this.nowMonoMs();
    this.calibrateFromRenewalFields(renewal, monoNow);

    // Pure server-clock comparison for MAX drain trigger (never compare with Date.now()).
    if (renewal.expiresAtMs >= renewal.maxExpiresAtMs) {
      const remainingMs = this.estimateRemainingMs(renewal.expiresAtMs, renewal.maxExpiresAtMs, renewal, monoNow);
      const drainTimeoutMs = remainingMs > 0
        ? Math.max(250, Math.floor(remainingMs - Math.min(5_000, remainingMs * 0.2)))
        : undefined;
      this.triggerExpiry("max_lifetime_reached", drainTimeoutMs);
      return;
    }

    const delayMs = this.computeNextDelayMs(renewal.expiresAtMs, renewal.maxExpiresAtMs, renewal, monoNow);
    this.scheduleRenewIn(delayMs, false);
  }

  private handleRenewError(error: unknown): void {
    if (error instanceof RequestNotSentError) {
      this.state = "stopped";
      this.cancelTimer();
      this.detachListeners();
      return;
    }

    if (this.state === "probing") {
      if (isTransientRenewError(error)) {
        this.scheduleRetryBackoff(error);
        return;
      }
      // Permanent refusal during initial probe -> silently disable with zero error and zero retries.
      this.state = "disabled";
      this.cancelTimer();
      this.detachListeners();
      return;
    }

    // State is "active" (self-renewal was previously confirmed).
    if (isPermanentActiveAuthError(error)) {
      this.triggerExpiry("revoked_or_expired", undefined);
      return;
    }
    if (isTransientRenewError(error)) {
      this.scheduleRetryBackoff(error);
      return;
    }
    // Any other non-transient permanent refusal after active also stops renewing safely.
    this.triggerExpiry("revoked_or_expired", undefined);
  }

  private scheduleRetryBackoff(error: unknown): void {
    this.consecutiveFailures += 1;
    const exponent = Math.min(30, this.consecutiveFailures - 1);
    let backoffMs = Math.min(MAX_BACKOFF_MS, INITIAL_BACKOFF_MS * 2 ** exponent);
    if (error instanceof FerricStoreError && error.retryAfterMs != null && error.retryAfterMs > 0) {
      backoffMs = Math.min(MAX_BACKOFF_MS, Math.max(backoffMs, error.retryAfterMs));
    }
    this.scheduleRenewIn(backoffMs, true);
  }

  private scheduleRenewIn(delayMs: number, retryingFailure: boolean): void {
    this.cancelTimer();
    if (this.state !== "probing" && this.state !== "active") return;
    const clampedDelay = Math.max(MIN_DELAY_MS, Math.round(delayMs));
    this.retryingFailure = retryingFailure;
    this.scheduledRenewMonoMs = this.nowMonoMs() + clampedDelay;
    this.timer = this.setTimer(() => {
      this.timer = undefined;
      this.scheduledRenewMonoMs = undefined;
      void this.runRenewAttempt();
    }, clampedDelay);
  }

  private triggerExpiry(reason: LoginExpiringEvent["reason"], drainTimeoutMs: number | undefined): void {
    this.state = "expiring";
    this.cancelTimer();
    this.detachListeners();
    if (this.expiringNotified) return;
    this.expiringNotified = true;

    const event: LoginExpiringEvent = {
      expiresAtMs: this.lastExpiresAtMs,
      maxExpiresAtMs: this.lastMaxExpiresAtMs,
      reason,
      username: this.username ?? ""
    };

    try {
      const drainResult = this.options.onDrain(reason, drainTimeoutMs);
      if (drainResult != null) {
        void Promise.resolve(drainResult).catch(() => undefined);
      }
    } catch {
      // Drain initiation errors are isolated so the callback still runs.
    }

    const callback = this.options.onLoginExpiring;
    if (callback != null) {
      try {
        const result = callback(event);
        if (result != null) {
          this.expiringCallbackPromise = Promise.resolve(result).catch(() => undefined);
        }
      } catch {
        // Isolate synchronous errors in user callback so drain still completes.
      }
    }
  }

  private calibrateFromRenewalFields(renewal: TemporaryLoginRenewal, monoNow: number): void {
    const serverNowMs = renewal.remainingMs != null
      ? renewal.expiresAtMs - renewal.remainingMs
      : (renewal.serverNowMs ?? (
        renewal.ttlMs != null && renewal.maxExpiresAtMs != null && renewal.expiresAtMs < renewal.maxExpiresAtMs
          ? renewal.expiresAtMs - renewal.ttlMs
          : undefined
      ));
    if (serverNowMs == null) return;
    const sample: ServerClockSample = { marginMs: 0, monoMs: monoNow, serverNowMs, source: "server_field" };
    this.calibration = sample;
    recordServerClockSample(this.target, sample);
  }

  private estimateRemainingMs(
    expiresAtMs: number,
    maxExpiresAtMs: number,
    renewal: TemporaryLoginRenewal | undefined,
    monoNow: number
  ): number {
    // Tier 1: Server-supplied explicit fields on this ACL RENEW response.
    if (renewal?.remainingMs != null) return renewal.remainingMs;
    if (renewal?.serverNowMs != null) return expiresAtMs - renewal.serverNowMs;
    if (renewal?.ttlMs != null) return renewal.ttlMs;

    // Tier 2 & 3: Monotonic clock anchored to calibrated server clock offset.
    if (this.calibration != null) {
      const offsetMs = this.calibration.serverNowMs - this.calibration.monoMs;
      return expiresAtMs - (monoNow + offsetMs) - this.calibration.marginMs;
    }

    // Tier 4: Uncalibrated idle native TCP fallback before first Flow claim.
    const wallRem = expiresAtMs - this.nowWallMs();
    if (wallRem > 0 && wallRem <= MAX_VALID_WALL_REMAINING_MS) {
      return wallRem;
    }
    return Math.min(
      UNCALIBRATED_FALLBACK_MAX_MS,
      Math.max(UNCALIBRATED_FALLBACK_MIN_MS, maxExpiresAtMs - expiresAtMs)
    );
  }

  private computeNextDelayMs(
    expiresAtMs: number,
    maxExpiresAtMs: number,
    renewal: TemporaryLoginRenewal | undefined,
    monoNow: number
  ): number {
    const remainingMs = this.estimateRemainingMs(expiresAtMs, maxExpiresAtMs, renewal, monoNow);
    if (remainingMs <= 0) return MIN_DELAY_MS;
    const rawUnit = this.rng();
    const unit = Number.isFinite(rawUnit) ? Math.min(1, Math.max(0, rawUnit)) : 0.5;
    const factor = 0.40 + unit * 0.20;
    let delayMs = remainingMs * factor;
    const headroomMs = maxExpiresAtMs - expiresAtMs;
    if (headroomMs > 0 && headroomMs < delayMs) {
      delayMs = Math.max(MIN_DELAY_MS, Math.min(delayMs, headroomMs));
    } else {
      delayMs = Math.max(MIN_DELAY_MS, delayMs);
    }
    return Math.round(delayMs);
  }
}

async function executeKeeperCommand(
  target: LoginKeeperTarget,
  args: readonly CommandArgument[]
): Promise<unknown> {
  if (target.commandArgs != null) return await target.commandArgs(args);
  if (target.executeCommandArgs != null) return await target.executeCommandArgs(args);
  if (target.executeCommand != null) return await target.executeCommand(...args);
  throw new TypeError("login keeper target cannot execute commands");
}

function walkErrorChain(error: unknown): unknown[] {
  const result: unknown[] = [];
  const queue: unknown[] = [error];
  const seen = new Set<unknown>();
  for (let visited = 0; visited < 16 && queue.length > 0; visited += 1) {
    const current = queue.shift();
    if (current == null || seen.has(current)) continue;
    seen.add(current);
    result.push(current);
    if (current instanceof Error && current.cause != null) queue.push(current.cause);
    if (current instanceof FerricStoreError && current.raw != null) queue.push(current.raw);
  }
  return result;
}

/** @internal Whether an error is a permanent authentication rejection that must never spin reconnect loops. */
export function isPermanentAuthRejection(error: unknown): boolean {
  return walkErrorChain(error).some((current) =>
    (current instanceof HTTPTransportError && (current.statusCode === 401 || current.statusCode === 403)) ||
    (current instanceof Error && /\b(?:WRONGPASS|NOAUTH)\b|invalid username-password pair|user is disabled|unauthenticated/iu.test(current.message))
  );
}

function isPermanentActiveAuthError(error: unknown): boolean {
  const chain = walkErrorChain(error);
  if (chain.some((current) => current instanceof Error && /ACL catalog projection unavailable/iu.test(current.message))) {
    return false;
  }
  return isPermanentAuthRejection(error) ||
    chain.some((current) => current instanceof Error && /ERR no temporary login|\bNOPERM\b/iu.test(current.message));
}

function isTransientRenewError(error: unknown): boolean {
  const chain = walkErrorChain(error);
  if (chain.some((current) => current instanceof Error && /ACL catalog projection unavailable/iu.test(current.message))) {
    return true;
  }
  if (isPermanentAuthRejection(error)) return false;
  for (const current of chain) {
    if (current instanceof InvalidCommandError || current instanceof RequestNotSentError) return false;
    if (
      current instanceof OverloadedError ||
      current instanceof RerouteError ||
      current instanceof ConnectionClosedError ||
      current instanceof RequestTimeoutError
    ) return true;
    if (current instanceof HTTPTransportError) {
      if (current.statusCode === 408 || current.statusCode === 425 || current.statusCode === 429 || (current.statusCode ?? 0) >= 500) return true;
      if (current.retryable != null) return current.retryable;
    }
    if (current instanceof FerricStoreError && current.retryable === true) return true;
    if (current instanceof Error) {
      if (/flow store unavailable|\bBUSY\b|\bREROUTE\b|\bLOADING\b/iu.test(current.message)) return true;
      const code = (current as NodeJS.ErrnoException).code;
      if (typeof code === "string" && /^(?:E[A-Z]+|UND_ERR_[A-Z_]+)$/u.test(code)) return true;
    }
  }
  return false;
}
