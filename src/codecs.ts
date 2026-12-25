import { setOwnValue } from "./internal.js";

/**
 * Turns your values into bytes for the server and back.
 *
 * Give one to the client as `codec`. It is used for payloads, results, errors and named values of
 * Flows, and for the values of the stores. Programs that share data must use the same format. Write
 * your own for compression, encryption or another serializer.
 *
 * @typeParam T - The values it can encode.
 *
 * @example Encrypt every value before it leaves the process
 * ```ts
 * const encrypted: Codec = {
 *   encode: (value) => encrypt(Buffer.from(JSON.stringify(value ?? null))),
 *   decode: (bytes) => bytes == null ? null : JSON.parse(decrypt(bytes).toString("utf8"))
 * };
 * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: encrypted });
 * ```
 */
export interface Codec<T = unknown> {
  /**
   * Turns one value into the bytes the server stores.
   *
   * @param value - Your value. It must also accept `null` and `undefined`.
   * @returns The bytes.
   * @throws `TypeError`, by custom, when the value cannot be encoded. The command is then not sent.
   *
   * @example What the JSON codec makes of an order
   * ```ts
   * console.log(new JsonCodec().encode({ total: 12.5 }).toString()); // {"total":12.5}
   * ```
   */
  encode(value: T | null | undefined): Buffer;
  /**
   * Turns stored bytes back into a value.
   *
   * @param value - The bytes, or `null` or `undefined` when there is no value.
   * @returns The value, `null` when there is none.
   *
   * @example Read an order back
   * ```ts
   * console.log(new JsonCodec().decode(Buffer.from('{"total":12.5}'))); // { total: 12.5 }
   * ```
   */
  decode(value: Buffer | null | undefined): T | null;
}

/**
 * Keeps bytes and text as they are. This is what a client uses when you choose nothing.
 *
 * Text is stored as UTF-8 and comes back as a `Buffer`, because the server does not know which of
 * the two you gave it. Use {@link JsonCodec} to store objects and numbers.
 *
 * @example Store an image as it is
 * ```ts
 * import { readFile } from "node:fs/promises";
 *
 * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388"); // RawCodec
 * await client.kv.set("avatar:42", await readFile("avatar.png"));
 * const image = await client.kv.get("avatar:42") as Buffer;
 * ```
 */
export class RawCodec implements Codec<Buffer | string | Uint8Array | null> {
  /**
   * Returns the bytes of a value unchanged, or the UTF-8 bytes of a text.
   *
   * @param value - Bytes or text. `null` and `undefined` become an empty value.
   * @returns The bytes.
   * @throws `TypeError` for a number, an object or anything else.
   *
   * @example Text becomes UTF-8
   * ```ts
   * console.log(new RawCodec().encode("Grüße").length); // 7
   * ```
   */
  encode(value: Buffer | string | Uint8Array | null | undefined): Buffer {
    if (value == null) {
      return Buffer.alloc(0);
    }
    if (Buffer.isBuffer(value)) {
      return value;
    }
    if (value instanceof Uint8Array) {
      return Buffer.from(value);
    }
    if (typeof value === "string") {
      return Buffer.from(value);
    }
    throw new TypeError("RawCodec accepts Buffer, Uint8Array, string, null, or undefined");
  }

  /**
   * Returns the stored bytes unchanged.
   *
   * @param value - The stored bytes.
   * @returns The same `Buffer`, or `null` when there is no value.
   *
   * @example Turn them into text yourself
   * ```ts
   * console.log(new RawCodec().decode(Buffer.from("hello"))?.toString()); // "hello"
   * ```
   */
  decode(value: Buffer | null | undefined): Buffer | null {
    return value ?? null;
  }
}

/**
 * Stores values as JSON, so objects, arrays, numbers and booleans come back as they were.
 *
 * JSON has no dates, `Buffer`s or `bigint`: a `Date` comes back as text, a `bigint` throws. A value
 * that another program stored as plain text cannot be read with this codec.
 *
 * @typeParam T - The type of the values. It is not checked at run time.
 *
 * @example Give a Flow an object as its payload
 * ```ts
 * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", { codec: new JsonCodec() });
 * await client.create("order-1001", { type: "order", payload: { items: 3, total: 41.5 }, partitionKey: "customer-42" });
 * ```
 */
export class JsonCodec<T = unknown> implements Codec<T> {
  /**
   * Turns a value into JSON text.
   *
   * The keys of objects are sorted, so that equal objects give equal bytes whatever the order in
   * which they were filled: the server refuses to make a Flow again with another payload.
   *
   * @param value - Anything `JSON.stringify` takes. `undefined` becomes `null`.
   * @returns The UTF-8 bytes of the text.
   * @throws `TypeError` for a `bigint` or an object that refers to itself.
   *
   * @example The stored text
   * ```ts
   * console.log(new JsonCodec().encode([1, 2]).toString()); // [1,2]
   * ```
   */
  encode(value: T | null | undefined): Buffer {
    return Buffer.from(JSON.stringify(value ?? null, sortingKeys()));
  }

  /**
   * Parses stored JSON text.
   *
   * @param value - The stored bytes.
   * @returns The value, or `null` when there is none.
   * @throws `SyntaxError` when the bytes are not JSON, for example because another codec wrote
   *   them.
   *
   * @example Read a stored list
   * ```ts
   * console.log(new JsonCodec<number[]>().decode(Buffer.from("[1,2]"))?.length); // 2
   * ```
   */
  decode(value: Buffer | null | undefined): T | null {
    if (value == null) {
      return null;
    }
    return JSON.parse(value.toString("utf8")) as T;
  }
}

/** Make the function that hands `JSON.stringify` each object with its keys in order. */
function sortingKeys(): (key: string, value: unknown) => unknown {
  // The same object gets the same copy, so that `JSON.stringify` still sees one that contains itself.
  const copies = new WeakMap<object, Record<string, unknown>>();
  return (_key, value) => {
    if (typeof value !== "object" || value == null || Array.isArray(value) || value instanceof String) {
      return value;
    }
    const known = copies.get(value);
    if (known != null) return known;
    const keys = Object.keys(value);
    if (keys.every((key, index) => index === 0 || (keys[index - 1] ?? "") < key)) return value;
    const sorted: Record<string, unknown> = {};
    copies.set(value, sorted);
    for (const key of keys.sort()) setOwnValue(sorted, key, (value as Record<string, unknown>)[key]);
    return sorted;
  };
}
