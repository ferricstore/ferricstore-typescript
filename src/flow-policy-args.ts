import type {
  FlowPolicyOptions,
  FlowStateMode,
  FlowStatePolicy,
  FlowStatePolicyLike
} from "./client-options.js";
import { assertFlowPolicyGeneration, assertMaxReleases } from "./flow-policy.js";
import { validatePolicyArchive } from "./flow-archive.js";
import { append, appendBool, setOwnValue, type CommandArgument } from "./internal.js";
import type { RetryPolicy } from "./worker-types.js";

const STATE_POLICY_FIELDS = ["mode", "retry", "retentionTtlMs", "historyMaxEvents", "maxRunning"] as const;

/** Check the options of a policy and return the command that sets it. */
export function installPolicyArgs(type: string, options: FlowPolicyOptions): CommandArgument[] {
  const args: CommandArgument[] = ["FLOW.POLICY.SET", type];
  const expectedGeneration = Object.hasOwn(options, "expectedGeneration")
    ? options.expectedGeneration
    : undefined;
  const replace = Object.hasOwn(options, "replace") ? options.replace : undefined;
  if (expectedGeneration != null) assertFlowPolicyGeneration(expectedGeneration);
  if (replace != null && typeof replace !== "boolean") {
    throw new TypeError("replace must be a boolean");
  }
  append(args, "EXPECTED_GENERATION", expectedGeneration);
  appendBool(args, "REPLACE", replace);
  if (options.indexedAttributes != null) {
    args.push("INDEXED_ATTRIBUTES", JSON.stringify(options.indexedAttributes));
  }
  append(args, "INDEXED_STATE_META", options.indexedStateMeta);
  append(args, "MAX_ACTIVE_MS", options.maxActiveMs);
  if (options.maxReleases != null) assertMaxReleases(options.maxReleases);
  append(args, "MAX_RELEASES", options.maxReleases);
  if (Object.hasOwn(options, "archive") && options.archive !== undefined) {
    const archive = validatePolicyArchive(options.archive);
    args.push("ARCHIVE", archive === null ? "NONE" : archive);
  }

  const { mode, retry, retentionTtlMs, historyMaxEvents, maxRunning, state } = options;
  if (state == null) {
    if (mode != null) throw new TypeError("policy mode requires state");
    if (maxRunning != null) throw new TypeError("policy maxRunning requires state");
  } else {
    args.push("STATE", state);
  }
  appendStatePolicy(args, { mode, retry, retentionTtlMs, historyMaxEvents, maxRunning });
  for (const [name, policy] of Object.entries(options.states ?? {})) {
    if (
      typeof policy === "object"
      && policy != null
      && Object.hasOwn(policy, "archive")
      && (policy as Record<string, unknown>).archive !== undefined
    ) {
      throw new TypeError("policy archive applies to the type only, not to a state");
    }
    args.push("STATE", name);
    appendStatePolicy(args, isFlowStatePolicy(policy) ? policy : { retry: policy });
  }
  assertOneFormTakesAll(options);
  return args;
}

/** Put two sets of state policies together. What `second` names wins. */
export function mergeStatePolicies(
  first: Readonly<Record<string, FlowStatePolicyLike>>,
  second: Readonly<Record<string, FlowStatePolicyLike>> | undefined
): Record<string, FlowStatePolicyLike> {
  const merged: Record<string, FlowStatePolicyLike> = {};
  for (const policies of [first, second ?? {}]) {
    for (const [state, policy] of Object.entries(policies)) {
      const base = Object.hasOwn(merged, state) ? merged[state] : undefined;
      setOwnValue(merged, state, base == null ? policy : { ...asStatePolicy(base), ...asStatePolicy(policy) });
    }
  }
  return merged;
}

function asStatePolicy(policy: FlowStatePolicyLike): FlowStatePolicy {
  return isFlowStatePolicy(policy) ? policy : { retry: policy };
}

function isFlowStatePolicy(policy: FlowStatePolicyLike): policy is FlowStatePolicy {
  return typeof policy === "object" && policy != null
    && STATE_POLICY_FIELDS.some((name) => Object.hasOwn(policy, name));
}

function appendStatePolicy(args: CommandArgument[], policy: FlowStatePolicy): void {
  appendMode(args, policy.mode);
  append(args, "RETENTION_TTL_MS", policy.retentionTtlMs);
  append(args, "HISTORY_MAX_EVENTS", policy.historyMaxEvents);
  if (policy.retry != null) appendRetryPolicy(args, policy.retry);
  if (policy.maxRunning != null) {
    if (!Number.isSafeInteger(policy.maxRunning) || policy.maxRunning < 1) {
      throw new TypeError("policy maxRunning must be a positive integer");
    }
    args.push("GOVERNANCE", { limits: { running: { limit: policy.maxRunning } } });
  }
}

function appendRetryPolicy(args: CommandArgument[], policy: RetryPolicy): void {
  append(args, "MAX_RETRIES", policy.maxRetries);
  append(args, "BACKOFF", policy.backoff);
  append(args, "BASE_MS", policy.baseMs);
  append(args, "MAX_MS", policy.maxMs);
  append(args, "JITTER_PCT", policy.jitterPct);
  append(args, "EXHAUSTED_TO", policy.exhaustedTo);
}

function appendMode(args: CommandArgument[], mode: FlowStateMode | undefined): void {
  if (mode == null) return;
  if (mode !== "fifo" && mode !== "parallel") {
    throw new TypeError("policy mode must be 'fifo' or 'parallel'");
  }
  args.push("MODE", mode.toUpperCase());
}

/** The command has a text form and a map form, and no form takes every option. */
function assertOneFormTakesAll(options: FlowPolicyOptions): void {
  const limitsRunning = options.maxRunning != null || Object.values(options.states ?? {})
    .some((policy) => isFlowStatePolicy(policy) && policy.maxRunning != null);
  const keepsWholeType = options.state == null
    && (options.retentionTtlMs != null || options.historyMaxEvents != null);
  if (limitsRunning && keepsWholeType) {
    throw new TypeError(
      "maxRunning of a state and retentionTtlMs or historyMaxEvents of the type need two calls:"
      + " no server takes them together"
    );
  }
}
