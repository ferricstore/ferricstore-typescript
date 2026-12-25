import { Buffer } from "node:buffer";
import type { Codec } from "./codecs.js";
import type { CommandArgument } from "./internal.js";

/** What reading values by reference needs of a client. */
export interface ValueReader {
  readonly codec: Codec;
  commandArgs(args: readonly CommandArgument[]): Promise<unknown>;
}
import { FerricStoreError } from "./errors.js";
import { append } from "./internal.js";

interface ValueMGetEntry {
  readonly found: boolean;
  /** Whether `value` says only how large the stored value is. */
  readonly omitted?: boolean;
  readonly value?: unknown;
}

/** @internal The limit of a read without a limit. No server stores a value of 1 GiB. */
export const WHOLE_VALUE_BYTES = 1_073_741_824;

/** @internal Reads stored values, whole when `maxBytes` is not given. */
export async function valueMGetEntries(
  client: ValueReader,
  refs: readonly string[],
  options: { readonly maxBytes?: number } = {}
): Promise<ValueMGetEntry[]> {
  const refCount = refs.length;
  if (refCount === 0) {
    return [];
  }
  const args = new Array<CommandArgument>(1 + refCount);
  args[0] = "FLOW.VALUE.MGET";
  for (let index = 0; index < refCount; index += 1) {
    if (!Object.hasOwn(refs, index)) {
      throw new TypeError("FLOW.VALUE.MGET refs must be dense");
    }
    args[index + 1] = refs[index];
  }
  // ferricstore2 answers only the size of a value over 64 KiB when no limit is sent.
  append(args, "MAX_BYTES", options.maxBytes ?? WHOLE_VALUE_BYTES);
  const response = await client.commandArgs(args);
  if (!Array.isArray(response)) {
    throw new FerricStoreError("FLOW.VALUE.MGET returned an invalid response", { raw: response });
  }
  if (response.length !== refCount) {
    throw new FerricStoreError(
      `FLOW.VALUE.MGET response length ${response.length} did not match request length ${refCount}`,
      { raw: response }
    );
  }
  const entries = new Array<ValueMGetEntry>(response.length);
  for (let index = 0; index < response.length; index += 1) {
    if (!Object.hasOwn(response, index)) {
      throw new FerricStoreError(`FLOW.VALUE.MGET response item ${index} is missing`, {
        raw: response
      });
    }
    const item: unknown = response[index];
    if (item == null) {
      entries[index] = { found: false };
    } else if (Buffer.isBuffer(item)) {
      entries[index] = { found: true, value: client.codec.decode(item) };
    } else if (item instanceof Uint8Array) {
      entries[index] = { found: true, value: client.codec.decode(Buffer.from(item)) };
    } else if (typeof item === "string") {
      entries[index] = { found: true, value: client.codec.decode(Buffer.from(item)) };
    } else {
      entries[index] = { found: true, omitted: true, value: item };
    }
  }
  return entries;
}
