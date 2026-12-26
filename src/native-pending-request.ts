import { classifyServerError } from "./errors.js";
import type { LongTimer } from "./internal.js";
import type { CompactClaimMode, ProtocolCommand } from "./protocol.js";

export interface PendingRequest {
  readonly compactClaimMode?: CompactClaimMode;
  readonly compactResponseItems?: number;
  discardedResponseBytes?: number;
  discardedResponseFrames?: number;
  readonly hasFlowControlCredit: boolean;
  readonly indefinite: boolean;
  lateResponseTimer?: LongTimer;
  readonly laneId: number;
  readonly opcode: number;
  readonly pipelineClaimModes?: readonly (CompactClaimMode | undefined)[];
  readonly reject: (reason: unknown) => void;
  readonly resolve: (value: unknown) => void;
  timedOut?: boolean;
  readonly waitingLane?: number;
}

/** A sent request's entry: its reply settles it and cancels its timer. */
export function pendingRequest(
  command: ProtocolCommand,
  sent: {
    readonly hasFlowControlCredit: boolean;
    readonly laneId: number;
    readonly timeoutMs: number | undefined;
    readonly timer: LongTimer | undefined;
    readonly waitingLane?: number;
  },
  resolve: (value: unknown) => void,
  reject: (reason: Error) => void
): PendingRequest {
  return {
    ...(command.compactClaimMode == null ? {} : { compactClaimMode: command.compactClaimMode }),
    ...(command.compactResponseItems == null ? {} : { compactResponseItems: command.compactResponseItems }),
    hasFlowControlCredit: sent.hasFlowControlCredit,
    indefinite: sent.timeoutMs == null,
    laneId: sent.laneId,
    opcode: command.opcode,
    ...(command.pipelineClaimModes == null ? {} : { pipelineClaimModes: command.pipelineClaimModes }),
    reject: (reason: unknown) => {
      sent.timer?.cancel();
      reject(reason instanceof Error ? reason : classifyServerError(String(reason), reason));
    },
    resolve: (value: unknown) => {
      sent.timer?.cancel();
      resolve(value);
    },
    ...(sent.waitingLane == null ? {} : { waitingLane: sent.waitingLane })
  };
}
