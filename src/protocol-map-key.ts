import { isUtf8, type Buffer } from "node:buffer";
import { FerricStoreError } from "./errors.js";
import { setOwnValue } from "./protocol-core.js";

/** Set one entry of a map whose keys must differ. */
export function setProtocolMapEntry<T>(
  target: Record<string, T>,
  encodedKey: Buffer | string,
  value: T
): void {
  const key = protocolMapKey(encodedKey);
  if (Object.hasOwn(target, key)) {
    throw new FerricStoreError(`native protocol response contains duplicate map key ${JSON.stringify(key)}`);
  }
  setOwnValue(target, key, value);
}

/**
 * Set one entry of a map, and keep the first of two equal keys.
 *
 * When a governance refusal encodes `code` twice, the first entry carries the specific reason and
 * the second carries a general `error`.
 */
export function setFirstProtocolMapEntry<T>(
  target: Record<string, T>,
  encodedKey: Buffer | string,
  value: T
): void {
  const key = protocolMapKey(encodedKey);
  if (!Object.hasOwn(target, key)) setOwnValue(target, key, value);
}

/** Decode a wire map key without replacement-character collisions. */
function protocolMapKey(encodedKey: Buffer | string): string {
  if (typeof encodedKey === "string" && !encodedKey.isWellFormed()) {
    throw new FerricStoreError("native protocol map key must be valid UTF-8");
  }
  if (typeof encodedKey !== "string" && !isUtf8(encodedKey)) {
    throw new FerricStoreError("native protocol map key must be valid UTF-8");
  }
  return typeof encodedKey === "string" ? encodedKey : encodedKey.toString("utf8");
}
