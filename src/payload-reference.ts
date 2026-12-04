import { field, integer, text } from "./internal.js";

/** Where a record's payload is, its size, and whether the read left it out. */
export interface PayloadReference {
  payloadRef?: string;
  payloadSize?: number;
  payloadOmitted?: boolean;
}

/** A record's payload reference, size and omission, as far as it reported them. */
export function payloadReference(value: unknown): PayloadReference {
  const ref = field(value, "payload_ref");
  const size = field(value, "payload_size");
  const omitted = field(value, "payload_omitted");
  return {
    ...(ref == null || ref === "" ? {} : { payloadRef: responseText(ref, "FLOW record payload_ref") }),
    ...(size == null ? {} : { payloadSize: integer(size) }),
    ...(omitted == null ? {} : { payloadOmitted: responseFlag(omitted) })
  };
}

function responseText(value: unknown, context: string): string {
  if (typeof value !== "string" && !Buffer.isBuffer(value) && !(value instanceof Uint8Array)) {
    throw new TypeError(`${context} returned an unexpected response`);
  }
  return text(value);
}

function responseFlag(value: unknown): boolean {
  if (typeof value === "boolean") return value;
  if (typeof value === "number") return value !== 0;
  return (typeof value === "string" || Buffer.isBuffer(value)) && text(value) === "true";
}
