import { InvalidCommandError, requestNotSentError } from "./errors.js";
import type { CommandArgument } from "./internal.js";
import {
  buildProtocolCommand,
  encodeRequest,
  type ProtocolCommand
} from "./protocol.js";
import { markUnstorableError } from "./unstorable-error.js";

/** Prepare a command before registering it as pending on a connection. */
export function prepareNativeCommand(
  args: readonly CommandArgument[],
  maxFrameBytes: number,
  claimPreference = false
): ProtocolCommand {
  try {
    return buildProtocolCommand(args, maxFrameBytes, true, claimPreference);
  } catch (error) {
    const wrapped = requestNotSentError(error);
    if (!(error instanceof InvalidCommandError)) markUnstorableError(wrapped);
    throw wrapped;
  }
}

/** Encode a request before it enters the socket write queue. */
export function encodeNativeRequest(
  command: ProtocolCommand,
  requestId: bigint,
  maxFrameBytes: number
): Buffer {
  try {
    return encodeRequest(command, requestId, maxFrameBytes);
  } catch (error) {
    throw markUnstorableError(requestNotSentError(error));
  }
}
