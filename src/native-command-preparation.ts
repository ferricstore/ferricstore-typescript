import { InvalidCommandError, requestNotSentError } from "./errors.js";
import type { CommandArgument } from "./internal.js";
import {
  assertProtocolCommandCapabilities,
  resolveNativeCapabilities,
  type NativeFeatureCapabilities
} from "./native-feature-gates.js";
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
  capabilities: boolean | NativeFeatureCapabilities = false
): ProtocolCommand {
  try {
    return buildProtocolCommand(args, maxFrameBytes, true, capabilities);
  } catch (error) {
    const wrapped = requestNotSentError(error);
    if (!(error instanceof InvalidCommandError)) markUnstorableError(wrapped);
    throw wrapped;
  }
}

/** Validate a pre-built protocol command against negotiated connection capabilities. */
export function prepareNativeProtocolCommand(
  command: ProtocolCommand,
  capabilities: boolean | NativeFeatureCapabilities = false
): ProtocolCommand {
  try {
    assertProtocolCommandCapabilities(command, resolveNativeCapabilities(capabilities));
    return command;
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
