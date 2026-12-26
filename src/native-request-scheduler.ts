import { OPCODES, type ProtocolCommand } from "./protocol-constants.js";

const MAX_REQUEST_ID = 0xffff_ffff_ffff_ffffn;

/** The first lane for commands that wait at the server, far from the lanes of all others. */
export const FIRST_WAITING_LANE = 1 << 20;

/** A server allows a connection 1,024 lanes; half of them are plenty for commands that wait. */
const MAX_WAITING_LANES = 512;

/** Maximum automatic data lanes to leave room for waiting lanes within `serverLanes`. */
export function maxDataLanesForServer(serverLanes: number): number {
  const waitingShare = serverLanes >= 2 ? Math.min(MAX_WAITING_LANES, Math.floor(serverLanes / 2)) : 0;
  return Math.max(1, serverLanes - waitingShare);
}

export class NativeRequestScheduler {
  private dataLane = 0;
  private readonly freeWaitingLanes: number[] = [];
  private maxWaitingLanes = MAX_WAITING_LANES;
  private requestId = 0n;
  private waitingLanes = 0;

  nextRequestId(): bigint {
    this.requestId = this.requestId === MAX_REQUEST_ID ? 1n : this.requestId + 1n;
    return this.requestId;
  }

  /** Keep within the number of lanes the server allows a connection. */
  limitLanes(serverLanes: number, protocolLanes = 0): void {
    const remaining = Math.max(0, serverLanes - Math.max(0, protocolLanes));
    this.maxWaitingLanes = Math.min(MAX_WAITING_LANES, Math.floor(serverLanes / 2), remaining);
  }

  assignLane(command: ProtocolCommand, protocolLanes: number): ProtocolCommand {
    if (command.laneId != null) return command;
    if (command.opcode < 0x0100 && command.opcode !== OPCODES.pipeline) {
      return { ...command, laneId: 0 };
    }
    this.dataLane = (this.dataLane % protocolLanes) + 1;
    return { ...command, laneId: this.dataLane };
  }

  /**
   * Take a lane of its own for a command that waits at the server.
   *
   * The server does the commands of a lane one after the other, so a command that waits would hold
   * up all that come after it there. Give the lane back with {@link giveBackWaitingLane} when the
   * answer is there.
   *
   * @returns The lane, or `undefined` for a command that does not wait, and when all are taken.
   */
  takeWaitingLane(command: ProtocolCommand): number | undefined {
    // A push subscription keeps the lane it was opened on: its credits go there too.
    if (command.serverBlockMs == null || command.opcode === OPCODES.flowPushSubscribe) return undefined;
    const free = this.freeWaitingLanes.pop();
    if (free != null) return free;
    if (this.waitingLanes >= this.maxWaitingLanes) return undefined;
    this.waitingLanes += 1;
    return FIRST_WAITING_LANE + this.waitingLanes - 1;
  }

  giveBackWaitingLane(laneId: number): void {
    this.freeWaitingLanes.push(laneId);
  }
}
