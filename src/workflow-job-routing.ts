import { transition } from "./outcomes.js";
import type { ClaimedItem, FlowRecord, WorkerConfig } from "./types.js";
import { claimBrings, type WorkflowClaim } from "./workflow-claims.js";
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
 * @internal Finds what to run for `job`, which `claim` brought. Such a claim also brings Flows whose
 * lease ran out in any other state, so the state the Flow is in decides. The Flow goes back to it
 * when this worker does not do that state, or when the claim did not bring what the handler of that
 * state asks for.
 */
export function routeWorkflowJob(
  job: FlowRecord | ClaimedItem,
  claim: WorkflowClaim,
  states: readonly ResolvedWorkflowState[],
  options: WorkerConfig
): WorkflowJobRoute {
  const [first] = claim.states;
  if (first == null) throw new Error("a workflow claim asks for at least one state");
  const state = job.runState;
  if (claim.states.length === 1 && (typeof state !== "string" || state === "" || first.stateName === "running")) {
    return { goesBack: false, registration: first.registration };
  }
  const asked = claim.states.find((candidate) => candidate.stateName === state);
  if (asked != null) return { goesBack: false, registration: asked.registration };
  if (typeof state !== "string" || state === "") {
    throw new Error(`the server did not say in which state Flow ${job.id} is`);
  }
  const own = states.find((candidate) => candidate.stateName === state)?.registration;
  if (own != null && claimBrings(claim, own, options)) {
    return { goesBack: false, registration: own };
  }
  return {
    goesBack: true,
    registration: { ...first.registration, handler: () => transition(state), name: state, returnRecord: false }
  };
}
