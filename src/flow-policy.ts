import { Buffer } from "node:buffer";
import { field, integer, setOwnValue } from "./internal.js";
import type { FlowStateMode } from "./client-options.js";

/**
 * The largest `expectedGeneration` that {@link FerricStoreClient.installPolicy} takes: 2^53 - 1.
 *
 * @example Check a number from a form
 * ```ts
 * const generation = 7;
 * if (generation > MAX_FLOW_POLICY_GENERATION) throw new RangeError("not a policy generation");
 * ```
 */
export const MAX_FLOW_POLICY_GENERATION = Number.MAX_SAFE_INTEGER;

/**
 * How the wait between two attempts grows: `"none"` tries again at once, `"fixed"` waits the same
 * each time, `"linear"` adds the first wait each time, `"exponential"` doubles it.
 *
 * @example Is this type retried at once?
 * ```ts
 * const kind: FlowPolicyBackoffKind = (await client.policyGet("payment")).retry.backoff.kind;
 * console.log(kind === "none");
 * ```
 */
export type FlowPolicyBackoffKind = "none" | "fixed" | "linear" | "exponential";

/**
 * The waits between attempts, as the server keeps them.
 *
 * @example Show them to an operator
 * ```ts
 * const backoff: FlowPolicyBackoffSnapshot = (await client.policyGet("payment")).retry.backoff;
 * console.log(`from ${backoff.baseMs} ms to ${backoff.maxMs} ms`);
 * ```
 */
export interface FlowPolicyBackoffSnapshot {
  /** How the wait grows. `exponential` unless set. */
  readonly kind: FlowPolicyBackoffKind;
  /** The first wait, in milliseconds. 1,000 unless set. */
  readonly baseMs: number;
  /** The longest wait, in milliseconds. 30,000 unless set. */
  readonly maxMs: number;
  /**
   * How much each wait varies, in percent, so that Flows that failed together do not all come back
   * together. 20 unless set.
   */
  readonly jitterPct: number;
}

/**
 * How failed attempts are repeated, as the server keeps it.
 *
 * @example How often is a payment tried in all?
 * ```ts
 * const retryRule: FlowPolicyRetrySnapshot = (await client.policyGet("payment")).retry;
 * console.log(1 + retryRule.maxRetries);
 * ```
 */
export interface FlowPolicyRetrySnapshot {
  /** How many times a Flow is tried again. 3 unless set. */
  readonly maxRetries: number;
  /** The waits between attempts. */
  readonly backoff: FlowPolicyBackoffSnapshot;
  /** The state a Flow goes to when they are used up. `failed` unless set. */
  readonly exhaustedTo: string;
}

/**
 * How long Flows are kept after they end, as the server keeps it.
 *
 * @example In days
 * ```ts
 * const retention: FlowPolicyRetentionSnapshot = (await client.policyGet("order")).retention;
 * console.log(retention.ttlMs / 86_400_000);
 * ```
 */
export interface FlowPolicyRetentionSnapshot {
  /** The time in milliseconds. 7 days unless set. */
  readonly ttlMs: number;
  /** How many events of a Flow's history are kept. 100,000 unless set. */
  readonly historyMaxEvents: number;
}

/**
 * The rules that hold in one state.
 *
 * @example Which states work one Flow at a time?
 * ```ts
 * const states: Readonly<Record<string, FlowPolicyStateSnapshot>> = (await client.policyGet("order")).states ?? {};
 * console.log(Object.keys(states).filter((name) => states[name]?.mode === "fifo"));
 * ```
 */
export interface FlowPolicyStateSnapshot {
  /** How its Flows are given out. See {@link FlowStateMode}. */
  readonly mode: FlowStateMode;
  /** How long a Flow may take in all, in milliseconds, when there is a limit. */
  readonly maxActiveMs?: number;
  /** How failed attempts in this state are repeated. */
  readonly retry: FlowPolicyRetrySnapshot;
  /** How long Flows are kept that end from here. */
  readonly retention: FlowPolicyRetentionSnapshot;
  /**
   * How many Flows may run at once in this state, when that is limited. In the server's own field
   * names.
   */
  readonly governance?: Readonly<Record<string, unknown>>;
}

/**
 * The rules of a type as the server keeps them, with its defaults filled in.
 *
 * {@link FerricStoreClient.installPolicy} and {@link FerricStoreClient.policyGet} return it.
 *
 * @example Change a policy only if nobody else has
 * ```ts
 * const policy: FlowPolicySnapshot = await client.policyGet("order");
 * await client.installPolicy("order", {
 *   expectedGeneration: policy.generation,
 *   retry: { maxRetries: policy.retry.maxRetries + 2 }
 * });
 * ```
 */
export interface FlowPolicySnapshot {
  /** The type the rules are for. */
  readonly type: string;
  /**
   * Goes up with every change. 0 when no policy was ever set. Give it as `expectedGeneration` to
   * change only what you have read.
   */
  readonly generation: number;
  /** The state you asked for, when it was one. */
  readonly state?: string;
  /** The policy's own version mark, when the server has one. */
  readonly version?: string | number;
  /** How Flows of the asked state are given out. */
  readonly mode?: FlowStateMode;
  /** How long a Flow may take in all, in milliseconds, when there is a limit. */
  readonly maxActiveMs?: number;
  /** How often a Flow may be released before it moves on, when the policy sets it. */
  readonly maxReleases?: number;
  /**
   * S3 archive class name when finished Flows of this type are archived (`ferricstore2 0.2.18+`),
   * or `undefined` / `null` when archiving is not enabled.
   */
  readonly archive?: string | null;
  /** How failed attempts are repeated. */
  readonly retry: FlowPolicyRetrySnapshot;
  /** How long Flows are kept after they end. */
  readonly retention: FlowPolicyRetentionSnapshot;
  /** The attributes that can be listed and counted. */
  readonly indexedAttributes: readonly string[];
  /** The one state fact that is indexed, when there is one. */
  readonly indexedStateMeta?: string;
  /** How many Flows may run at once, when that is limited. In the server's own field names. */
  readonly governance?: Readonly<Record<string, unknown>>;
  /** The rules of single states, by state name. */
  readonly states?: Readonly<Record<string, FlowPolicyStateSnapshot>>;
  /** Original protocol value for forward-compatible fields not yet modeled by the SDK. */
  readonly raw: unknown;
}

export function assertFlowPolicyGeneration(value: unknown): asserts value is number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0) {
    throw new TypeError("expectedGeneration must be a nonnegative safe integer");
  }
}

export function assertMaxReleases(value: unknown): asserts value is number {
  if (typeof value !== "number" || !Number.isInteger(value) || value < 0 || value > 1_000_000) {
    throw new TypeError("maxReleases must be an integer from 0 to 1,000,000");
  }
}

export function flowPolicySnapshotFromResp(value: unknown): FlowPolicySnapshot {
  const policy = requiredRecord(value, "FLOW policy snapshot");
  const maxActiveMs = optionalPositiveInteger(field(policy, "max_active_ms"), "max_active_ms");
  const rawMaxReleases = field(policy, "max_releases");
  const rawArchive = field(policy, "archive");
  const hasArchive = rawArchive !== undefined || Object.hasOwn(policy, "archive");
  const archive = rawArchive === null ? null : optionalText(rawArchive, "archive");
  const state = optionalText(field(policy, "state"), "state");
  const mode = optionalMode(field(policy, "mode"), "mode");
  const version = optionalVersion(field(policy, "version"));
  const indexedStateMeta = optionalText(field(policy, "indexed_state_meta"), "indexed_state_meta");
  const governance = optionalRecord(field(policy, "governance"), "governance");
  const states = optionalStates(field(policy, "states"));

  return {
    type: requiredText(field(policy, "type"), "type"),
    generation: nonNegativeInteger(field(policy, "generation"), "generation"),
    ...(state == null ? {} : { state }),
    ...(version == null ? {} : { version }),
    ...(mode == null ? {} : { mode }),
    ...(maxActiveMs == null ? {} : { maxActiveMs }),
    ...(rawMaxReleases == null ? {} : { maxReleases: nonNegativeInteger(rawMaxReleases, "max_releases") }),
    ...(hasArchive ? { archive } : {}),
    retry: retrySnapshot(field(policy, "retry"), "retry"),
    retention: retentionSnapshot(field(policy, "retention"), "retention"),
    indexedAttributes: stringArray(field(policy, "indexed_attributes"), "indexed_attributes"),
    ...(indexedStateMeta == null ? {} : { indexedStateMeta }),
    ...(governance == null ? {} : { governance }),
    ...(states == null ? {} : { states }),
    raw: value
  };
}

function retrySnapshot(value: unknown, context: string): FlowPolicyRetrySnapshot {
  const retry = requiredRecord(value, `FLOW policy ${context}`);
  const backoff = requiredRecord(field(retry, "backoff"), `FLOW policy ${context}.backoff`);
  return {
    maxRetries: nonNegativeInteger(field(retry, "max_retries"), `${context}.max_retries`),
    backoff: {
      kind: backoffKind(field(backoff, "kind"), `${context}.backoff.kind`),
      baseMs: nonNegativeInteger(field(backoff, "base_ms"), `${context}.backoff.base_ms`),
      maxMs: nonNegativeInteger(field(backoff, "max_ms"), `${context}.backoff.max_ms`),
      jitterPct: nonNegativeInteger(field(backoff, "jitter_pct"), `${context}.backoff.jitter_pct`)
    },
    exhaustedTo: requiredText(field(retry, "exhausted_to"), `${context}.exhausted_to`)
  };
}

function retentionSnapshot(value: unknown, context: string): FlowPolicyRetentionSnapshot {
  const retention = requiredRecord(value, `FLOW policy ${context}`);
  return {
    ttlMs: nonNegativeInteger(field(retention, "ttl_ms"), `${context}.ttl_ms`),
    historyMaxEvents: nonNegativeInteger(
      field(retention, "history_max_events"),
      `${context}.history_max_events`
    )
  };
}

function optionalStates(value: unknown): Readonly<Record<string, FlowPolicyStateSnapshot>> | undefined {
  if (value == null) return undefined;
  const source = requiredRecord(value, "FLOW policy states");
  const result: Record<string, FlowPolicyStateSnapshot> = {};
  for (const [state, raw] of Object.entries(source)) {
    const policy = requiredRecord(raw, `FLOW policy state ${state}`);
    const maxActiveMs = optionalPositiveInteger(
      field(policy, "max_active_ms"),
      `states.${state}.max_active_ms`
    );
    const governance = optionalRecord(field(policy, "governance"), `states.${state}.governance`);
    Object.defineProperty(result, state, {
      configurable: true,
      enumerable: true,
      value: {
        mode: requiredMode(field(policy, "mode"), `states.${state}.mode`),
        ...(maxActiveMs == null ? {} : { maxActiveMs }),
        retry: retrySnapshot(field(policy, "retry"), `states.${state}.retry`),
        retention: retentionSnapshot(field(policy, "retention"), `states.${state}.retention`),
        ...(governance == null ? {} : { governance })
      },
      writable: true
    });
  }
  return result;
}

function requiredRecord(value: unknown, context: string): Record<string, unknown> {
  if (value instanceof Map) {
    const result: Record<string, unknown> = {};
    for (const [key, item] of value.entries()) {
      setOwnValue(result, requiredText(key, `${context} key`), item);
    }
    return result;
  }
  if (
    typeof value === "object"
    && value != null
    && !Array.isArray(value)
    && !Buffer.isBuffer(value)
    && !(value instanceof Uint8Array)
  ) return value as Record<string, unknown>;
  throw new TypeError(`${context} returned an unexpected response`);
}

function optionalRecord(
  value: unknown,
  context: string
): Readonly<Record<string, unknown>> | undefined {
  return value == null ? undefined : requiredRecord(value, `FLOW policy ${context}`);
}

function stringArray(value: unknown, context: string): readonly string[] {
  if (!Array.isArray(value)) {
    throw new TypeError(`FLOW policy ${context} returned an unexpected response`);
  }
  const result = new Array<string>(value.length);
  for (let index = 0; index < value.length; index += 1) {
    if (!Object.hasOwn(value, index)) {
      throw new TypeError(`FLOW policy ${context} returned an unexpected response`);
    }
    result[index] = requiredText(value[index], `${context}[${index}]`);
  }
  return result;
}

function requiredText(value: unknown, context: string): string {
  if (typeof value === "string") return value;
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    return Buffer.from(value).toString("utf8");
  }
  throw new TypeError(`FLOW policy ${context} returned an unexpected response`);
}

function optionalText(value: unknown, context: string): string | undefined {
  return value == null ? undefined : requiredText(value, context);
}

function nonNegativeInteger(value: unknown, context: string): number {
  let parsed: number;
  try {
    parsed = integer(value);
  } catch {
    throw new TypeError(`FLOW policy ${context} returned an unexpected response`);
  }
  if (parsed < 0) throw new TypeError(`FLOW policy ${context} returned an unexpected response`);
  return parsed;
}

function optionalPositiveInteger(value: unknown, context: string): number | undefined {
  if (value == null) return undefined;
  const parsed = nonNegativeInteger(value, context);
  if (parsed === 0) throw new TypeError(`FLOW policy ${context} returned an unexpected response`);
  return parsed;
}

function optionalVersion(value: unknown): string | number | undefined {
  if (value == null) return undefined;
  if (typeof value === "number" || typeof value === "bigint") {
    return nonNegativeInteger(value, "version");
  }
  return requiredText(value, "version");
}

function backoffKind(value: unknown, context: string): FlowPolicyBackoffKind {
  const kind = requiredText(value, context).toLowerCase();
  if (kind === "none" || kind === "fixed" || kind === "linear" || kind === "exponential") {
    return kind;
  }
  throw new TypeError(`FLOW policy ${context} returned an unexpected response`);
}

function requiredMode(value: unknown, context: string): FlowStateMode {
  const mode = requiredText(value, context).toLowerCase();
  if (mode === "fifo" || mode === "parallel") return mode;
  throw new TypeError(`FLOW policy ${context} returned an unexpected response`);
}

function optionalMode(value: unknown, context: string): FlowStateMode | undefined {
  return value == null ? undefined : requiredMode(value, context);
}
