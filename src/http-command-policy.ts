import { Buffer } from "node:buffer";
import { InvalidCommandError } from "./errors.js";

const nativeOnlyCommands = new Set([
  "AUTH",
  "BACKPRESSURE",
  "CLIENT",
  "CLIENT.INFO",
  "CLIENT.SETNAME",
  "COMMAND_EXEC",
  "EVENT",
  "GOAWAY",
  "HELLO",
  "OPTIONS",
  "PIPELINE",
  "QUIT",
  "ROUTE",
  "ROUTE_BATCH",
  "SHARDS",
  "STARTUP",
  "SUBSCRIBE_EVENTS",
  "UNSUBSCRIBE_EVENTS",
  "WINDOW_UPDATE"
]);

const sessionOnlyCommands = new Set([
  "ASKING",
  "AUTH",
  "CLIENT",
  "DISCARD",
  "EXEC",
  "FETCH_OR_COMPUTE",
  "FETCH_OR_COMPUTE_ERROR",
  "FETCH_OR_COMPUTE_RESULT",
  "HELLO",
  "MONITOR",
  "MULTI",
  "PSUBSCRIBE",
  "PSYNC",
  "PUNSUBSCRIBE",
  "QUIT",
  "READONLY",
  "READWRITE",
  "REPLCONF",
  "RESET",
  "SANDBOX",
  "SELECT",
  "SSUBSCRIBE",
  "SUBSCRIBE",
  "SUNSUBSCRIBE",
  "SYNC",
  "UNSUBSCRIBE",
  "UNWATCH",
  "WATCH"
]);

/**
 * Whether a command works over HTTP: `"supported"`, or `"native_only"` when it needs a lasting
 * native connection.
 *
 * @example Pick the transport by the command
 * ```ts
 * const needs: HTTPCommandDisposition = httpCommandDisposition("MULTI");
 * console.log(needs); // "native_only"
 * ```
 */
export type HTTPCommandDisposition = "supported" | "native_only";

/**
 * Tells whether a command can be sent over HTTP.
 *
 * HTTP requests are independent of each other, so everything that belongs to one connection is
 * native only: transactions, subscriptions, `CLIENT …`, `AUTH` and `FETCH_OR_COMPUTE`.
 *
 * @param name - The command's name, in upper or lower case.
 * @returns `"supported"` or `"native_only"`. A name the SDK does not know counts as supported; the
 *   server decides then.
 *
 * @example Check at start-up that the program can use HTTP
 * ```ts
 * const used = ["FLOW.CREATE", "FLOW.CLAIM_DUE", "SUBSCRIBE"];
 * console.log(used.filter((name) => httpCommandDisposition(name) === "native_only")); // ["SUBSCRIBE"]
 * ```
 */
export function httpCommandDisposition(name: string): HTTPCommandDisposition {
  const normalized = name.toUpperCase();
  return nativeOnlyCommands.has(normalized) || sessionOnlyCommands.has(normalized)
    ? "native_only"
    : "supported";
}

export function assertHTTPCommandSupported(name: unknown): void {
  const normalized = normalizedCommandName(name);
  if (normalized == null || normalized === "") throw new TypeError("HTTP command must have a name");
  if (sessionOnlyCommands.has(normalized)) {
    throw new InvalidCommandError(`${normalized} requires a persistent native TCP session`);
  }
  if (nativeOnlyCommands.has(normalized)) {
    throw new InvalidCommandError(`${normalized} is a native TCP transport control command`);
  }
}

function normalizedCommandName(value: unknown): string | undefined {
  if (typeof value === "string") return value.toUpperCase();
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    return Buffer.from(value).toString("utf8").toUpperCase();
  }
  return undefined;
}
