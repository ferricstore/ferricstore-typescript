import type { ClaimedItem, FlowRecord } from "./types.js";
import type { Workflow } from "./workflow.js";
import { WorkflowContext } from "./workflow-context.js";

/** @internal Coordinates lease renewal around an atomic lease-rotating write. */
export interface MutationCoordinator {
  /** How long the worker holds the Flow, which is what it renews the lease with. */
  readonly leaseMs: number;
  leaseMsForState?(stateLeaseMs?: number): number;
  pause(): Promise<void>;
  resume(job: ClaimedItem, leaseMs?: number): void;
  updateLeaseMs?(leaseMs: number): void;
}

/** @internal Worker-only context that coordinates lease renewal around durable mutations. */
export class WorkerWorkflowContext extends WorkflowContext {
  constructor(
    workflow: Workflow,
    job: FlowRecord | ClaimedItem,
    stateName: string,
    leaseJob: ClaimedItem,
    mutationCoordinator: MutationCoordinator
  ) {
    super(workflow, job, stateName);
    this.configureWorkerMutation(leaseJob, mutationCoordinator);
  }
}
