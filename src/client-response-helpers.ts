import { FerricStoreError, mapException } from "./errors.js";
import { unwrapPipelineResponse } from "./protocol.js";

export function isRecordLike(value: unknown): boolean {
  return typeof value === "object" && value != null && !Buffer.isBuffer(value) &&
    !(value instanceof Uint8Array) && !Array.isArray(value);
}

export function requiredArrayResponse(value: unknown, command: string): unknown[] {
  if (!Array.isArray(value)) {
    throw new FerricStoreError(`${command} returned an invalid response`, { raw: value });
  }
  return value;
}

export function isCompactClaimTuple(value: unknown): value is unknown[] {
  if (!Array.isArray(value) || value.length < 4) return false;
  const tuple = value as unknown[];
  const id = tuple[0];
  const leaseToken = tuple[2];
  const fencingToken = tuple[3];
  return (
    (typeof id === "string" || Buffer.isBuffer(id) || id instanceof Uint8Array) &&
    (typeof leaseToken === "string" || Buffer.isBuffer(leaseToken) || leaseToken instanceof Uint8Array) &&
    (typeof fencingToken === "number" || typeof fencingToken === "bigint" || typeof fencingToken === "string")
  );
}

/** @internal */
export function completeJobsResultError(value: unknown, expectedCount: number): Error | undefined {
  try {
    return completeJobsResults(value, expectedCount).find((result): result is Error => result instanceof Error);
  } catch (error) {
    return errorFromUnknown(error);
  }
}

/** @internal What became of each Flow. Throws when the request as a whole was refused. */
export function completeJobsResults(
  value: unknown,
  expectedCount: number,
  command = "FLOW.COMPLETE_MANY"
): unknown[] {
  if (value instanceof Error) throw errorFromUnknown(value);
  if (completionOk(value)) return Array.from({ length: expectedCount }, () => value);
  if (!Array.isArray(value)) {
    throw new FerricStoreError(`${command} returned an unexpected response`, { raw: value });
  }
  const results = unwrapPipelineResponse(value, { throwOnItemError: false });
  if (results.length !== expectedCount) {
    throw new FerricStoreError(
      `${command} returned ${results.length} items; expected ${expectedCount}`,
      { raw: value }
    );
  }
  return results.map((result) => {
    if (result instanceof Error) return errorFromUnknown(result);
    if (completionOk(result)) return result;
    return new FerricStoreError(`${command} returned an unexpected per-item result`, { raw: result });
  });
}

export function completionOk(value: unknown): boolean {
  if (value === true || value === 1) return true;
  if (typeof value === "string") return value.toUpperCase() === "OK";
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) {
    return Buffer.from(value).toString("utf8").toUpperCase() === "OK";
  }
  return false;
}

export function errorFromUnknown(error: unknown): Error {
  const mapped = mapException(error);
  return mapped instanceof Error ? mapped : new Error(String(error));
}

export function throwMapped(error: unknown): never {
  const mapped = mapException(error);
  throw mapped instanceof Error ? mapped : error;
}
