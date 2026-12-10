import { Buffer } from "node:buffer";
import { FerricStoreError, classifyServerError } from "./errors.js";
import { markCompactPipelineDecoded } from "./protocol-compact-collections.js";
import type * as wire from "./protocol-constants.js";
import { protocolErrorMessage } from "./protocol-error-message.js";
import { consumeDecodeItems, readBinary, requireAvailable } from "./protocol-value.js";

export type FlowPushBatchMessage =
  | {
      readonly kind: "jobs";
      readonly subscriptionId: bigint;
      readonly jobs: unknown[];
    }
  | {
      readonly kind: "terminated";
      readonly subscriptionId: bigint;
      readonly status: number;
      readonly error: Error;
    };

export type ClaimJobReader = (
  data: Buffer,
  offset: number,
  mode: wire.CompactClaimMode,
  budget: wire.DecodeValueBudget
) => { readonly value: unknown[]; readonly offset: number };

function tryReadCompactClaimJobs(
  data: Buffer,
  offset: number,
  count: number,
  mode: wire.CompactClaimMode,
  budget: wire.DecodeValueBudget,
  readJob: ClaimJobReader
): { readonly value: unknown[]; readonly offset: number } | null {
  try {
    const values: unknown[] = [];
    for (let index = 0; index < count; index += 1) {
      const read = readJob(data, offset, mode, budget);
      values.push(read.value);
      offset = read.offset;
    }
    return { value: values, offset };
  } catch (error) {
    if (error instanceof FerricStoreError || error instanceof RangeError) return null;
    throw error;
  }
}

export function decodeCompactClaimJobsAt(
  data: Buffer,
  startOffset: number,
  count: number,
  budget: wire.DecodeValueBudget,
  readJob: ClaimJobReader,
  mode?: wire.CompactClaimMode
): unknown[] {
  if (mode != null) {
    const values: unknown[] = [];
    let offset = startOffset;
    for (let index = 0; index < count; index += 1) {
      const read = readJob(data, offset, mode, budget);
      values.push(read.value);
      offset = read.offset;
    }
    if (offset !== data.byteLength) {
      throw new FerricStoreError(`compact claim response did not match expected ${mode} mode`);
    }
    return values;
  }
  for (const candidate of ["stateAttrs", "attrs", "state", "base"] as const) {
    const attemptBudget = { remainingItems: budget.remainingItems };
    const decoded = tryReadCompactClaimJobs(data, startOffset, count, candidate, attemptBudget, readJob);
    if (decoded?.offset === data.byteLength) {
      budget.remainingItems = attemptBudget.remainingItems;
      return decoded.value;
    }
  }
  throw new FerricStoreError("trailing compact claim jobs bytes");
}

function requireCompactContainer(count: number, budget: wire.DecodeValueBudget): void {
  consumeDecodeItems(1 + count, budget);
}

export function decodeCompactCompleteAndClaim(
  data: Buffer,
  budget: wire.DecodeValueBudget,
  readJob: ClaimJobReader,
  mode?: wire.CompactClaimMode
): unknown[] {
  requireAvailable(data, 0, 2);
  let offset = 1;
  const completeKind = data.readUInt8(offset++);
  let completeValue: unknown;
  if (completeKind === 0) {
    requireAvailable(data, offset, 4);
    const count = data.readUInt32BE(offset);
    offset += 4;
    completeValue = count === 0 ? [] : Buffer.from("OK");
  } else if (completeKind === 1) {
    requireAvailable(data, offset, 4);
    const count = data.readUInt32BE(offset);
    offset += 4;
    requireCompactContainer(count, budget);
    const outcomes = new Array<unknown>(count);
    for (let index = 0; index < count; index += 1) {
      requireAvailable(data, offset, 1);
      const itemStatus = data.readUInt8(offset++);
      if (itemStatus === 0) {
        outcomes[index] = Buffer.from("ok");
      } else if (itemStatus === 1) {
        const read = readBinary(data, offset);
        outcomes[index] = [Buffer.from("error"), read.value];
        offset = read.offset;
      } else {
        throw new FerricStoreError(`unknown compact complete item status ${itemStatus}`);
      }
    }
    completeValue = outcomes;
  } else if (completeKind === 2) {
    requireAvailable(data, offset, 2);
    const status = data.readUInt16BE(offset);
    offset += 2;
    const read = readBinary(data, offset);
    offset = read.offset;
    completeValue = classifyServerError(
      protocolErrorMessage(status, read.value),
      read.value,
      undefined,
      status === 4 ? "busy" : "error"
    );
  } else {
    throw new FerricStoreError(`unknown compact complete_and_claim complete kind ${completeKind}`);
  }

  requireAvailable(data, offset, 1);
  const claimKind = data.readUInt8(offset++);
  let claimValue: unknown;
  if (claimKind === 0) {
    requireAvailable(data, offset, 4);
    const count = data.readUInt32BE(offset);
    offset += 4;
    requireCompactContainer(count, budget);
    claimValue = decodeCompactClaimJobsAt(data, offset, count, budget, readJob, mode);
  } else if (claimKind === 1) {
    requireAvailable(data, offset, 2);
    const status = data.readUInt16BE(offset);
    offset += 2;
    const read = readBinary(data, offset);
    offset = read.offset;
    if (offset !== data.byteLength) {
      throw new FerricStoreError("trailing compact complete_and_claim error bytes");
    }
    claimValue = classifyServerError(
      protocolErrorMessage(status, read.value),
      read.value,
      undefined,
      status === 4 ? "busy" : "error"
    );
  } else {
    throw new FerricStoreError(`unknown compact complete_and_claim claim kind ${claimKind}`);
  }
  return markCompactPipelineDecoded([completeValue, claimValue]);
}

export function decodeCompactPushBatch(
  data: Buffer,
  budget: wire.DecodeValueBudget,
  readJob: ClaimJobReader,
  mode?: wire.CompactClaimMode
): FlowPushBatchMessage {
  requireAvailable(data, 0, 10);
  let offset = 1;
  const subscriptionId = data.readBigUInt64BE(offset);
  offset += 8;
  const kind = data.readUInt8(offset++);
  if (kind === 0) {
    requireAvailable(data, offset, 4);
    const count = data.readUInt32BE(offset);
    offset += 4;
    requireCompactContainer(count, budget);
    const jobs = decodeCompactClaimJobsAt(data, offset, count, budget, readJob, mode);
    return { kind: "jobs", subscriptionId, jobs };
  }
  if (kind === 1) {
    requireAvailable(data, offset, 2);
    const status = data.readUInt16BE(offset);
    offset += 2;
    const read = readBinary(data, offset);
    offset = read.offset;
    if (offset !== data.byteLength) {
      throw new FerricStoreError("trailing compact push batch termination bytes");
    }
    const error = classifyServerError(
      protocolErrorMessage(status, read.value),
      read.value,
      undefined,
      status === 4 ? "busy" : "error"
    );
    return { kind: "terminated", subscriptionId, status, error };
  }
  throw new FerricStoreError(`unknown compact flow push batch kind ${kind}`);
}
