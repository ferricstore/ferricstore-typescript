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
import { LeaseRenewalGuard, workerErrorPayload, workerLeaseMs } from "./worker-internal.js";
import { HandlerFailure, settleOrFail, warnOfWorker } from "./worker-recovery.js";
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
  const baseLeaseMs = guard.leaseMs;
  const ctx = new WorkerWorkflowContext(workflow, job, registration.name, guard.job, {
    leaseMs: baseLeaseMs,
    leaseMsForState: (stateLeaseMs) => workerLeaseMs(workerOptions, stateLeaseMs ?? baseLeaseMs),
    pause: async () => await guard.pauseForLeaseMutation(),
    resume: (refreshed, leaseMs) => {
      if (guard.resumeWith(refreshed, leaseMs) === "rotated") {
        onStoppedRotation?.(guard.job);
      }
    },
    updateLeaseMs: (leaseMs) => guard.updateLeaseMs(leaseMs)
  });
  let failure: { readonly error: unknown } | undefined;
  let value: unknown;
  try {
    value = await registration.handler(ctx);
    if (isAlreadyAppliedOutcome(value) && !ctx.hasEnded && !ctx.hasUncertainMutation) ctx.assertAppliedOutcome(value);
  } catch (error) {
    failure = { error };
  }

  if (!settle()) return false;
  await guard.stop();
  if (ctx.hasEnded) {
    if (failure != null) handlerFailedAfterwards(workerOptions, registration, failure.error);
    return true;
  }
  if (ctx.hasUncertainMutation) {
    throw asError(ctx.uncertainMutationFailure, "durable workflow mutation result is uncertain");
  }
  await settleOrFail(workflow.client, ctx, async () => await (failure == null
    ? applyHandlerValue(workflow, ctx, registration, value)
    : applyHandlerError(workflow, workerOptions, ctx, registration, failure.error)));
  return true;
}

async function applyHandlerValue(
  workflow: Workflow,
  ctx: WorkflowContext,
  registration: StateRegistration,
  value: unknown
): Promise<void> {
  if (isAlreadyAppliedOutcome(value)) {
    await releaseAppliedMutation(workflow, ctx);
  } else if (isReplayedStepResult(value)) {
    await applyWorkflowOutcome(workflow.client, ctx, complete({ result: value.result }), registration.returnRecord);
  } else if (isOutcome(value)) {
    await applyWorkflowOutcome(workflow.client, ctx, value, registration.returnRecord);
  } else if (isWaitForChildrenOutcome(value)) {
    await applyWaitForChildren(workflow.client, ctx, value);
  } else if (ctx.hasAppliedMutation) {
    await releaseAppliedMutation(workflow, ctx);
  } else {
    await applyWorkflowOutcome(workflow.client, ctx, complete({ result: value }), registration.returnRecord);
  }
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

/** The handler threw when it had already ended the Flow by itself, so nothing can be stored. */
function handlerFailedAfterwards(
  workerOptions: WorkerConfig,
  registration: StateRegistration,
  error: unknown
): void {
  if ((workerOptions.exceptionPolicy ?? registration.exceptionPolicy) === "raise") throw new HandlerFailure(error);
  warnOfWorker(workerOptions, "a handler threw after it had ended its Flow", error);
}

async function applyHandlerError(
  workflow: Workflow,
  workerOptions: WorkerConfig,
  ctx: WorkflowContext,
  registration: StateRegistration,
  error: unknown
): Promise<void> {
  const policy = workerOptions.exceptionPolicy ?? registration.exceptionPolicy;
  if (policy === "raise") throw new HandlerFailure(error);
  const encodedError = workerErrorPayload(error, workerOptions, workflow.client.codec);
  await applyWorkflowOutcome(
    workflow.client,
    ctx,
    policy === "fail" ? fail({ error: encodedError }) : retry({ error: encodedError }),
    registration.returnRecord
  );
}
