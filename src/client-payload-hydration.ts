import { type ValueReader, valueMGetEntries } from "./client-values.js";
import type { FlowRecord } from "./types.js";

/**
 * Fills the payloads a read left out because they exceed the inline limit
 * (64 KiB), reading them by reference in one `FLOW.VALUE.MGET`. A caller that
 * declined payloads or capped them with `payloadMaxBytes` keeps the omission.
 *
 * @internal
 */
export async function hydrateOmittedPayloads(
  client: ValueReader,
  records: readonly FlowRecord[],
  options: { readonly payload?: boolean; readonly payloadMaxBytes?: number }
): Promise<void> {
  if (options.payload === false || options.payloadMaxBytes != null) return;
  const omitted: FlowRecord[] = [];
  const refs: string[] = [];
  let maxBytes = 0;
  for (const record of records) {
    if (record.payloadOmitted !== true || record.payloadRef == null || record.payload !== undefined) continue;
    omitted.push(record);
    refs.push(record.payloadRef);
    maxBytes = Math.max(maxBytes, record.payloadSize ?? 0);
  }
  if (refs.length === 0) return;
  // An explicit limit: a server may otherwise apply its inline limit here too.
  const entries = await valueMGetEntries(client, refs, maxBytes > 0 ? { maxBytes } : {});
  omitted.forEach((record, index) => {
    const entry = entries[index];
    if (entry?.found === true) record.payload = entry.value;
  });
}

/** `record` with the payload its caller sent, when the record left it out. */
export function withSentPayload(record: FlowRecord, payload: unknown): FlowRecord {
  if (record.payloadOmitted === true && record.payload === undefined && payload !== undefined) {
    record.payload = payload;
  }
  return record;
}
