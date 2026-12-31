import type { ClaimDueOptions } from "./client.js";
import { validatePreferenceBounds, workerClaimPreference } from "./claim-preference.js";
import type { WorkerConfig } from "./types.js";
import { workerLeaseMs } from "./worker-internal.js";
import type { StateRegistration } from "./workflow-types.js";
import type { ResolvedWorkflowState } from "./workflow-utilities.js";

/** The server looks at so many pairs of state and partition for one claim. */
const MAX_STATES_TIMES_PARTITIONS = 64;

/** @internal What one claim of a workflow worker asks for. */
export interface WorkflowClaim {
  readonly claimPayload: boolean;
  readonly claimRecord: boolean;
  readonly claimValues?: readonly string[];
  readonly leaseMs: number;
  readonly states: readonly ResolvedWorkflowState[];
  readonly valueMaxBytes?: number;
}

/**
 * @internal The claims a worker makes in turn: one for each state, or a single one for all of them
 * when the server should hold it until there is work. That one brings what any of the handlers
 * needs.
 */
export function workflowClaims(
  states: readonly ResolvedWorkflowState[],
  options: WorkerConfig
): readonly WorkflowClaim[] {
  if (Array.isArray(options.preferStates)) {
    validatePreferenceBounds(
      Array.isArray(options.preferPartitions) ? options.preferPartitions : [],
      options.preferStates,
      undefined,
      states.map((state) => state.stateName)
    );
  }
  const partitions = Math.max(
    1,
    options.partitionKeys?.length ?? 0,
    Array.isArray(options.preferPartitions) ? options.preferPartitions.length : 0
  );
  const combine = options.blockMs != null || options.preferStates != null;
  if (!combine || states.length * partitions > MAX_STATES_TIMES_PARTITIONS) {
    return states.map((state) => claimOf([state], options));
  }
  return [claimOf(states, options)];
}

function claimOf(states: readonly ResolvedWorkflowState[], options: WorkerConfig): WorkflowClaim {
  const registrations = states.map((state) => state.registration);
  const names = [...new Set(registrations.flatMap((each) => each.claimValues ?? []))];
  const values = options.claimValues ?? (names.length === 0 ? undefined : names);
  const valueMaxBytes = options.valueMaxBytes ?? largestValue(registrations);
  return {
    claimPayload: options.claimPayload ?? registrations.some((each) => each.claimPayload),
    claimRecord: options.profile !== "throughput" && registrations.some((each) => each.claimRecord),
    ...(values == null ? {} : { claimValues: values }),
    leaseMs: Math.max(...registrations.map((each) => workerLeaseMs(options, each.leaseMs))),
    states,
    ...(valueMaxBytes == null ? {} : { valueMaxBytes })
  };
}

function largestValue(registrations: readonly StateRegistration[]): number | undefined {
  if (registrations.length === 1) return registrations[0]?.valueMaxBytes;
  let largest = 0;
  for (const { claimValues, valueMaxBytes } of registrations) {
    if (claimValues == null || claimValues.length === 0) continue;
    if (valueMaxBytes == null) return undefined;
    largest = Math.max(largest, valueMaxBytes);
  }
  return largest === 0 ? undefined : largest;
}

/** @internal The options of that claim. */
export function workflowClaimOptions(
  claim: WorkflowClaim,
  options: WorkerConfig,
  worker: string,
  limit: number,
  blockMs: number | undefined,
  poolPartitions?: readonly string[],
  splitClaim = false
): ClaimDueOptions {
  const names = claim.states.map((state) => state.stateName);
  const partitionKey = options.partitionKey == null && options.partitionKeys == null && options.workerPool != null
    ? "ANY"
    : options.partitionKey;
  const partitionKeys = options.partitionKeys;
  const within = partitionKeys ?? (
    partitionKey != null && partitionKey !== "ANY" && partitionKey !== "AUTO"
      ? [partitionKey]
      : undefined
  );
  return {
    blockMs,
    includeState: !claim.claimRecord,
    includeAttributes: options.claimAttributes,
    jobOnly: !claim.claimRecord,
    leaseMs: claim.leaseMs,
    limit,
    nowMs: options.nowMs,
    partitionKey,
    partitionKeys,
    payload: claim.claimPayload,
    priority: options.priority,
    reclaimExpired: options.reclaimExpired,
    reclaimRatio: options.reclaimRatio,
    ...(names.length === 1 ? { state: names[0] } : { states: names }),
    valueMaxBytes: claim.valueMaxBytes,
    values: claim.claimValues == null ? undefined : [...claim.claimValues],
    worker,
    ...workerClaimPreference(options, within, splitClaim ? names : undefined, poolPartitions)
  };
}

/** @internal Whether a claim brings what the handler of a state asks for. */
export function claimBrings(claim: WorkflowClaim, registration: StateRegistration, options: WorkerConfig): boolean {
  const own = claimOf([{ registration, stateName: registration.name }], options);
  return own.claimRecord === claim.claimRecord &&
    own.claimPayload === claim.claimPayload &&
    own.valueMaxBytes === claim.valueMaxBytes &&
    JSON.stringify(own.claimValues ?? []) === JSON.stringify(claim.claimValues ?? []);
}
