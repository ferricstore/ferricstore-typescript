import { transition } from "./outcomes.js";
import type { ClaimedItem, FlowRecord, WorkerConfig } from "./types.js";
import type { StateRegistration } from "./workflow-types.js";
import type { ResolvedWorkflowState } from "./workflow-utilities.js";

/** @internal What a worker does with a claimed Flow. */
export interface WorkflowJobRoute {
  /** Whether the Flow only goes back to its state, for a worker of that state. */
  readonly goesBack: boolean;
  /** What to run for it. */
  readonly registration: StateRegistration;
}

/**
 * @internal Finds what to run for `job`, which a claim for `asked` brought. Such a claim also brings
 * Flows whose lease ran out in any other state, so the state the Flow is in decides. The Flow goes
 * back to it when this worker does not do that state, or when the claim did not bring what the
 * handler of that state asks for.
 */
export function routeWorkflowJob(
  job: FlowRecord | ClaimedItem,
  asked: ResolvedWorkflowState,
  states: readonly ResolvedWorkflowState[],
  options: WorkerConfig
): WorkflowJobRoute {
  const state = job.runState;
  if (typeof state !== "string" || state === "" || state === asked.stateName || asked.stateName === "running") {
    return { goesBack: false, registration: asked.registration };
  }
  const own = states.find((candidate) => candidate.stateName === state)?.registration;
  if (own != null && claimedData(own, options) === claimedData(asked.registration, options)) {
    return { goesBack: false, registration: own };
  }
  return {
    goesBack: true,
    registration: { ...asked.registration, handler: () => transition(state), name: state, returnRecord: false }
  };
}

function claimedData(registration: StateRegistration, options: WorkerConfig): string {
  return JSON.stringify([
    !registration.claimRecord || options.profile === "throughput",
    options.claimPayload ?? registration.claimPayload,
    options.claimValues ?? registration.claimValues ?? [],
    options.valueMaxBytes ?? registration.valueMaxBytes ?? null
  ]);
}
