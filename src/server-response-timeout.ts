import type { CommandArgument } from "./internal.js";

const commandTimeoutOverrides = new WeakMap<readonly CommandArgument[], number>();

/** @internal Attach an explicit per-command request timeout override without altering wire args. */
export function setCommandTimeoutOverride(args: readonly CommandArgument[], timeoutMs: number): void {
  commandTimeoutOverrides.set(args, timeoutMs);
}

/** @internal Read an explicit per-command request timeout override, if any. */
export function getCommandTimeoutOverride(args: readonly CommandArgument[]): number | undefined {
  return commandTimeoutOverrides.get(args);
}

/** @internal Propagate a timeout override when snapshotting a command argument array. */
export function copyCommandTimeoutOverride(
  source: readonly CommandArgument[],
  target: readonly CommandArgument[]
): void {
  const override = commandTimeoutOverrides.get(source);
  if (override != null) commandTimeoutOverrides.set(target, override);
}

/** Combine the ordinary client deadline with time the server may intentionally block. */
export function serverResponseTimeoutMs(
  requestTimeoutMs: number,
  serverBlockMs: number | undefined,
  minTimeoutMs?: number,
  timeoutOverrideMs?: number
): number | undefined {
  const baseTimeoutMs = timeoutOverrideMs ?? (
    minTimeoutMs == null ? requestTimeoutMs : Math.max(requestTimeoutMs, minTimeoutMs)
  );
  if (serverBlockMs == null) return baseTimeoutMs;
  if (serverBlockMs === 0) return undefined;
  return saturatingAdd(baseTimeoutMs, serverBlockMs);
}

/** Aggregate sequential blocking waits in one ordered batch; zero means unbounded. */
export function combinedServerBlockMs(
  values: readonly (number | undefined)[]
): number | undefined {
  let total: number | undefined;
  for (const value of values) {
    if (value === 0) return 0;
    if (value != null) total = saturatingAdd(total ?? 0, value);
  }
  return total;
}

function saturatingAdd(left: number, right: number): number {
  return Math.min(Number.MAX_SAFE_INTEGER, left + right);
}
