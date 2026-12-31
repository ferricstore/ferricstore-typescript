import { startupLimits } from "./native-connection.js";
import {
  EMPTY_COMPACT_RESPONSE_OPCODES,
  nativeNegotiation,
  type CompactResponseOpcodes,
  type FlowQueryNegotiation
} from "./native-negotiation.js";
import { UNAUTHENTICATED_MAX_FRAME_BYTES } from "./native-adapter-config.js";
import type { ResolvedNativeCapabilities } from "./native-feature-gates.js";

export interface AppliedNativeCapabilities {
  readonly laneQueue?: number;
  readonly lanes?: number;
  readonly maxResponseBytes?: number;
  readonly pipelineCommands?: number;
}

/** Connection-local HELLO capabilities and pre-auth request-size enforcement. */
export class NativeConnectionCapabilities {
  claimPreference = false;
  claimStatePreference = false;
  workerHeartbeat = false;
  flowArchive = false;
  compactResponseOpcodes: CompactResponseOpcodes = EMPTY_COMPACT_RESPONSE_OPCODES;
  compactPubSubPublish = false;
  compactStreamXAdd = false;
  /** Whether the server sends events. */
  events = false;
  flowQuery?: FlowQueryNegotiation;
  requestFrameBytes: number;
  private negotiatedRequestFrameBytes: number;

  constructor(private readonly configuredRequestFrameBytes: number) {
    this.negotiatedRequestFrameBytes = configuredRequestFrameBytes;
    this.requestFrameBytes = Math.min(configuredRequestFrameBytes, UNAUTHENTICATED_MAX_FRAME_BYTES);
  }

  apply(value: unknown): AppliedNativeCapabilities {
    const limits = startupLimits(value);
    const negotiation = nativeNegotiation(value);
    this.claimPreference = negotiation.claimPreference;
    this.claimStatePreference = negotiation.claimStatePreference;
    this.workerHeartbeat = negotiation.workerHeartbeat;
    this.flowArchive = negotiation.flowArchive;
    this.compactResponseOpcodes = negotiation.compactResponseOpcodes;
    this.compactPubSubPublish = negotiation.compactPubSubPublish;
    this.compactStreamXAdd = negotiation.compactStreamXAdd;
    this.events = negotiation.events;
    this.flowQuery = negotiation.flowQuery;
    if (limits.frameBytes != null) {
      this.negotiatedRequestFrameBytes = Math.min(
        this.configuredRequestFrameBytes,
        limits.frameBytes
      );
      this.requestFrameBytes = Math.min(this.requestFrameBytes, this.negotiatedRequestFrameBytes);
    }
    return {
      ...(limits.laneQueue == null ? {} : { laneQueue: limits.laneQueue }),
      ...(limits.lanes == null ? {} : { lanes: limits.lanes }),
      ...(negotiation.maxResponseBytes == null ? {} : { maxResponseBytes: negotiation.maxResponseBytes }),
      ...(limits.pipelineCommands == null ? {} : { pipelineCommands: limits.pipelineCommands })
    };
  }

  activateAuthenticated(): void {
    this.requestFrameBytes = this.negotiatedRequestFrameBytes;
  }

  featureCapabilities(): ResolvedNativeCapabilities {
    return {
      claimPreference: this.claimPreference,
      claimStatePreference: this.claimStatePreference,
      enforceCapabilities: true,
      flowArchive: this.flowArchive,
      workerHeartbeat: this.workerHeartbeat
    };
  }
}
