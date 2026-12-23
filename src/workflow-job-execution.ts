import type { Workflow } from "./workflow.js";
import {
  complete,
  fail,
  isAlreadyAppliedOutcome,
  isOutcome,
  isReplayedStepResult,
  isWaitForChildrenOutcome,
  retry
} from "./outcomes.js";
import type { ClaimedItem, FlowRecord, WorkerConfig } from "./types.js";
import { LeaseRenewalGuard, workerErrorPayload } from "./worker-internal.js";
import type { WorkflowContext } from "./workflow-context.js";
import { applyWaitForChildren, applyWorkflowOutcome } from "./workflow-outcome-application.js";
import type { StateRegistration } from "./workflow-types.js";
import { WorkerWorkflowContext } from "./workflow-worker-context.js";

/**
 * @internal Execute one workflow handler with lease-safe durable-mutation
 * handoff. Once the handler is done, `settle` tells whether its Flow is still
 * this worker's; a drain may have handed it back. Answers the same.
 */
export async function executeWorkflowJob(
  workflow: Workflow,
  workerOptions: WorkerConfig,
  job: FlowRecord | ClaimedItem,
  registration: StateRegistration,
  guard: LeaseRenewalGuard,
  settle: () => boolean,
  onStoppedRotation?: (rotated: ClaimedItem) => void
): Promise<boolean> {
  guard.assertActive();
  const ctx = new WorkerWorkflowContext(workflow, job, registration.name, guard.job, {
    pause: async () => await guard.pauseForLeaseMutation(),
    resume: (refreshed) => {
      if (guard.resumeWith(refreshed) === "rotated") {
        onStoppedRotation?.(guard.job);
      }
    }
  });
  let value: unknown;
  try {
    value = await registration.handler(ctx);
  } catch (error) {
    if (!settle()) return false;
    await guard.stop();
    if (ctx.hasUncertainMutation) throw asError(error, "durable workflow mutation result is uncertain");
    await applyHandlerError(workflow, workerOptions, ctx, registration, error);
    return true;
  }

  if (!settle()) return false;
  await guard.stop();
  if (ctx.hasUncertainMutation) {
    throw asError(ctx.uncertainMutationFailure, "durable workflow mutation result is uncertain");
  }
  if (isAlreadyAppliedOutcome(value)) {
    ctx.assertAppliedOutcome(value);
    await releaseAppliedMutation(workflow, ctx);
    return true;
  }
  if (isReplayedStepResult(value)) {
    await applyWorkflowOutcome(
      workflow.client,
      ctx,
      complete({ result: value.result }),
      registration.returnRecord
    );
    return true;
  }
  if (isOutcome(value)) {
    await applyWorkflowOutcome(workflow.client, ctx, value, registration.returnRecord);
    return true;
  }
  if (isWaitForChildrenOutcome(value)) {
    await applyWaitForChildren(workflow.client, ctx, value);
    return true;
  }
  if (ctx.hasAppliedMutation) {
    await releaseAppliedMutation(workflow, ctx);
    return true;
  }
  await applyWorkflowOutcome(
    workflow.client,
    ctx,
    complete({ result: value }),
    registration.returnRecord
  );
  return true;
}

function asError(value: unknown, message: string): Error {
  return value instanceof Error ? value : new Error(message, { cause: value });
}

async function releaseAppliedMutation(workflow: Workflow, ctx: WorkflowContext): Promise<void> {
  await workflow.client.transition(ctx.id, {
    fencingToken: ctx.fencingToken,
    fromState: ctx.state,
    leaseToken: ctx.leaseToken,
    partitionKey: ctx.partitionKey,
    toState: ctx.logicalState
  });
}

async function applyHandlerError(
  workflow: Workflow,
  workerOptions: WorkerConfig,
  ctx: WorkflowContext,
  registration: StateRegistration,
  error: unknown
): Promise<void> {
  const policy = workerOptions.exceptionPolicy ?? registration.exceptionPolicy;
  if (policy === "raise") throw error;
  const encodedError = workerErrorPayload(error, workerOptions, workflow.client.codec);
  await applyWorkflowOutcome(
    workflow.client,
    ctx,
    policy === "fail" ? fail({ error: encodedError }) : retry({ error: encodedError }),
    registration.returnRecord
  );
}
