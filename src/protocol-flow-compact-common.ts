import type { Buffer } from "node:buffer";
import * as core from "./protocol-core.js";

export function compactManyRequestTag(
  value: unknown,
  regularTag: number,
  okOnSuccessTag: number
): number | undefined {
  const mode = value == null ? "" : core.asText(value).toUpperCase();
  if (mode === "") return regularTag;
  return mode === "OK_ON_SUCCESS" ? okOnSuccessTag : undefined;
}

export function compactListEncodedLength(values: readonly unknown[], label: string): number {
  let bytes = 0;
  for (let index = 0; index < values.length; index += 1) {
    if (!Object.hasOwn(values, index)) throw new TypeError(`${label} values must be dense`);
    bytes += core.compactBinaryEncodedLength(values[index]);
  }
  return bytes;
}

export function writeCompactBinaryList(out: Buffer, offset: number, values: readonly unknown[]): number {
  for (const value of values) {
    offset = core.writeBinaryValue(out, offset, value, core.compactBinaryByteLength(value));
  }
  return offset;
}
