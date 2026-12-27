import type { Codec } from "./codecs.js";
import { binaryBooleanResponse, integerReply, type CommandArgument } from "./internal.js";
import {
  decodeHashFlatPairs,
  decodeHashRecord,
  decodeScanTuple,
  textToken
} from "./store-decoders.js";
import {
  arrayOrRest,
  commandArgs,
  concatArgs,
  decode,
  encode,
  getexOptions,
  keyValueArgs,
  mapArray,
  mapArrayResponse,
  number,
  requireNonEmpty,
  scanOptions,
  string
} from "./store-utilities.js";

export { KeyValueStore } from "./store-key-value.js";
export { GeoStore } from "./store-geo.js";
export { ListStore } from "./store-list.js";
export { BitmapStore, HyperLogLogStore, SortedSetStore, StreamStore } from "./store-extra-collections.js";
export { SetStore } from "./store-set.js";

/**
 * What the key-value classes need from a client: a codec and a way to send a command.
 * {@link FerricStoreClient} is one; implement it yourself to test your code without a server.
 *
 * @example Test a cache helper with a fake
 * ```ts
 * const fake: StoreCommandClient = {
 *   codec: new JsonCodec(),
 *   command: async (name) => name === "GET" ? Buffer.from('{"celsius":19}') : "OK"
 * };
 * const kv = new KeyValueStore(fake);
 * ```
 */
export interface StoreCommandClient {
  /** Turns values into bytes and back. The store classes use it for every value and member. */
  readonly codec: Codec;
  /**
   * Sends one command, with its arguments given one by one.
   *
   * @param args - The command name, then its arguments, already encoded.
   * @returns The reply of the server, not decoded.
   *
   * @example
   * ```ts
   * await client.command("SET", "greeting", "hello");
   * ```
   */
  command(...args: CommandArgument[]): Promise<unknown>;
  /**
   * Sends one command, with its arguments in one array. Optional: when present, the stores use it
   * for long argument lists, which JavaScript cannot spread safely.
   *
   * @param args - The command name, then its arguments, already encoded.
   * @returns The reply of the server, not decoded.
   *
   * @example
   * ```ts
   * await client.commandArgs(["DEL", ...expiredSessionKeys]);
   * ```
   */
  commandArgs?(args: readonly CommandArgument[]): Promise<unknown>;
}

/**
 * A whole number from the server: a `number` when JavaScript can hold it exactly, a `bigint` above
 * 2^53.
 *
 * Comparisons such as `reply > 10` work with both. Convert with `Number(reply)` before mixing it
 * with other numbers.
 */
export type IntegerReply = number | bigint;

/**
 * One page of {@link HashStore.hscan}: the cursor for the next page, then field, value, field,
 * value.
 *
 * @typeParam T - The type of the stored values.
 */
export type HashScanResult<T = unknown> = [cursor: string, entries: (string | T | null)[]];

/**
 * One page of {@link SetStore.sscan}: the cursor for the next page, then the members.
 *
 * @typeParam T - The type of the stored members.
 */
export type SetScanResult<T = unknown> = [cursor: string, members: (T | null)[]];

/**
 * One page of {@link SortedSetStore.zscan}: the cursor for the next page, then member, score,
 * member, score. Scores are text.
 *
 * @typeParam T - The type of the stored members.
 */
export type SortedSetScanResult<T = unknown> = [cursor: string, entries: (T | null | string)[]];

/**
 * When a value is written and when it expires, for {@link KeyValueStore.set}.
 *
 * Use at most one condition (`nx`, `xx`) and at most one expiry (`ex`, `px`, `exat`, `pxat`,
 * `keepTtl`).
 *
 * @example Take a one-minute lead on a task, only if nobody has it
 * ```ts
 * const options: SetOptions = { nx: true, px: 60_000 };
 * const lead = await client.kv.set("leader:nightly-report", "worker-3", options);
 * ```
 */
export type SetOptions = {
  /** Return the old value instead of whether it was written. Default: false. */
  get?: boolean;
} & (
  | {
      /** Write only when the key does not exist yet. Not together with `xx`. */
      nx?: boolean;
      /** Write only when the key already exists. Not together with `nx`. */
      xx?: false;
    }
  | {
      /** Write only when the key does not exist yet. Not together with `xx`. */
      nx?: false;
      /** Write only when the key already exists. Not together with `nx`. */
      xx?: boolean;
    }
) & (
  | {
      /** Expire after this many seconds, more than 0. Only one expiry option may be set. */
      ex?: never;
      /** Expire after this many milliseconds, more than 0. Only one expiry option may be set. */
      px?: never;
      /** Expire at this Unix time in seconds. Only one expiry option may be set. */
      exat?: never;
      /**
       * Expire at this Unix time in milliseconds, as `Date.now()` gives it. Only one expiry option
       * may be set.
       */
      pxat?: never;
      /** Keep the expiry the key already has. Without it, a plain write removes the expiry. */
      keepTtl?: boolean;
    }
  | {
      /** Expire after this many seconds, more than 0. Only one expiry option may be set. */
      ex?: number;
      /** Expire after this many milliseconds, more than 0. Only one expiry option may be set. */
      px?: never;
      /** Expire at this Unix time in seconds. Only one expiry option may be set. */
      exat?: never;
      /**
       * Expire at this Unix time in milliseconds, as `Date.now()` gives it. Only one expiry option
       * may be set.
       */
      pxat?: never;
      /** Keep the expiry the key already has. Without it, a plain write removes the expiry. */
      keepTtl?: false;
    }
  | {
      /** Expire after this many seconds, more than 0. Only one expiry option may be set. */
      ex?: never;
      /** Expire after this many milliseconds, more than 0. Only one expiry option may be set. */
      px?: number;
      /** Expire at this Unix time in seconds. Only one expiry option may be set. */
      exat?: never;
      /**
       * Expire at this Unix time in milliseconds, as `Date.now()` gives it. Only one expiry option
       * may be set.
       */
      pxat?: never;
      /** Keep the expiry the key already has. Without it, a plain write removes the expiry. */
      keepTtl?: false;
    }
  | {
      /** Expire after this many seconds, more than 0. Only one expiry option may be set. */
      ex?: never;
      /** Expire after this many milliseconds, more than 0. Only one expiry option may be set. */
      px?: never;
      /** Expire at this Unix time in seconds. Only one expiry option may be set. */
      exat?: number;
      /**
       * Expire at this Unix time in milliseconds, as `Date.now()` gives it. Only one expiry option
       * may be set.
       */
      pxat?: never;
      /** Keep the expiry the key already has. Without it, a plain write removes the expiry. */
      keepTtl?: false;
    }
  | {
      /** Expire after this many seconds, more than 0. Only one expiry option may be set. */
      ex?: never;
      /** Expire after this many milliseconds, more than 0. Only one expiry option may be set. */
      px?: never;
      /** Expire at this Unix time in seconds. Only one expiry option may be set. */
      exat?: never;
      /**
       * Expire at this Unix time in milliseconds, as `Date.now()` gives it. Only one expiry option
       * may be set.
       */
      pxat?: number;
      /** Keep the expiry the key already has. Without it, a plain write removes the expiry. */
      keepTtl?: false;
    }
);

/**
 * How reading a value changes its expiry, for {@link KeyValueStore.getex} and
 * {@link HashStore.hgetex}. Set at most one; an empty object leaves the expiry alone.
 *
 * @example Extend a session by 30 minutes each time it is read
 * ```ts
 * const slide: GetExOptions = { ex: 1800 };
 * await client.kv.getex("session:9f2c", slide);
 * ```
 */
export type GetExOptions =
  | {
      /** Expire after this many seconds from now. */
      ex?: never;
      /** Expire after this many milliseconds from now. */
      px?: never;
      /** Expire at this Unix time in seconds. */
      exat?: never;
      /** Expire at this Unix time in milliseconds, as `Date.now()` gives it. */
      pxat?: never;
      /** Set to `true` to remove the expiry, so the value stays. */
      persist?: false;
    }
  | {
      /** Expire after this many seconds from now. */
      ex: number;
      /** Expire after this many milliseconds from now. */
      px?: never;
      /** Expire at this Unix time in seconds. */
      exat?: never;
      /** Expire at this Unix time in milliseconds, as `Date.now()` gives it. */
      pxat?: never;
      /** Set to `true` to remove the expiry, so the value stays. */
      persist?: false;
    }
  | {
      /** Expire after this many seconds from now. */
      ex?: never;
      /** Expire after this many milliseconds from now. */
      px: number;
      /** Expire at this Unix time in seconds. */
      exat?: never;
      /** Expire at this Unix time in milliseconds, as `Date.now()` gives it. */
      pxat?: never;
      /** Set to `true` to remove the expiry, so the value stays. */
      persist?: false;
    }
  | {
      /** Expire after this many seconds from now. */
      ex?: never;
      /** Expire after this many milliseconds from now. */
      px?: never;
      /** Expire at this Unix time in seconds. */
      exat: number;
      /** Expire at this Unix time in milliseconds, as `Date.now()` gives it. */
      pxat?: never;
      /** Set to `true` to remove the expiry, so the value stays. */
      persist?: false;
    }
  | {
      /** Expire after this many seconds from now. */
      ex?: never;
      /** Expire after this many milliseconds from now. */
      px?: never;
      /** Expire at this Unix time in seconds. */
      exat?: never;
      /** Expire at this Unix time in milliseconds, as `Date.now()` gives it. */
      pxat: number;
      /** Set to `true` to remove the expiry, so the value stays. */
      persist?: false;
    }
  | {
      /** Expire after this many seconds from now. */
      ex?: never;
      /** Expire after this many milliseconds from now. */
      px?: never;
      /** Expire at this Unix time in seconds. */
      exat?: never;
      /** Expire at this Unix time in milliseconds, as `Date.now()` gives it. */
      pxat?: never;
      /** Set to `true` to remove the expiry, so the value stays. */
      persist: true;
    };

/**
 * Filters and page size for {@link KeyValueStore.scan}.
 *
 * @example Walk only the hashes of one customer
 * ```ts
 * const options: ScanOptions = { count: 200, match: "customer:7:*", type: "hash" };
 * const [cursor, keys] = await client.kv.scan("0", options);
 * ```
 */
export interface ScanOptions {
  /**
   * Return only names that match this glob, such as `session:*`. Filtering happens after a page is
   * read, so a page may be empty.
   */
  match?: string;
  /** How many items the server looks at per page. A hint, not a limit; 10 when left out. */
  count?: number;
  /** Return only keys of this type: `string`, `hash`, `list`, `set`, `zset` or `stream`. */
  type?: string;
}

/**
 * Filter and page size for scanning inside one hash, set or sorted set: {@link ScanOptions} without
 * `type`.
 *
 * @example Find the shipping fields of a large order
 * ```ts
 * const options: CollectionScanOptions = { count: 100, match: "shipping_*" };
 * const [cursor, entries] = await client.hash.hscan("order:1001", "0", options);
 * ```
 */
export type CollectionScanOptions = Omit<ScanOptions, "type">;

/**
 * When a new expiry replaces the old one: `"NX"` only if the key has none, `"XX"` only if it has
 * one, `"GT"` only if the new one is later, `"LT"` only if it is earlier.
 *
 * @example Extend a deadline, never shorten it
 * ```ts
 * const later: ExpiryCondition = "GT";
 * await client.kv.expire("trial:user-42", 7 * 86_400, later);
 * ```
 */
export type ExpiryCondition = "NX" | "XX" | "GT" | "LT";

/**
 * One member and its score, for {@link SortedSetStore.zadd}.
 *
 * @example
 * ```ts
 * const player: ZAddMember = { member: "ada", score: 4_250 };
 * await client.zset.zadd("highscores", [player]);
 * ```
 */
export interface ZAddMember {
  /**
   * The number the set is sorted by. Stored as a 64-bit float, so whole numbers are exact up to
   * 2^53.
   */
  score: number;
  /** The member, encoded with the client's codec. Two equal members are the same entry. */
  member: unknown;
}

/**
 * Which members {@link SortedSetStore.zadd} may add or change.
 *
 * @example Keep each player's best score only
 * ```ts
 * const best: ZAddOptions = { gt: true };
 * await client.zset.zadd("highscores", [{ member: "ada", score: 4_100 }], best);
 * ```
 */
export type ZAddOptions = {
  /** Count changed scores too, not only new members, in the returned number. Default: false. */
  ch?: boolean;
} & (
  | {
      /** Only add new members; never change a score. Not together with `xx`, `gt` or `lt`. */
      nx?: boolean;
      /** Only change members that exist; never add one. Not together with `nx`. */
      xx?: false;
      /**
       * Change a score only when the new one is higher. New members are still added. Not together
       * with `lt` or `nx`.
       */
      gt?: false;
      /**
       * Change a score only when the new one is lower. New members are still added. Not together
       * with `gt` or `nx`.
       */
      lt?: false;
    }
  | ({
      /** Only add new members; never change a score. Not together with `xx`, `gt` or `lt`. */
      nx?: false;
      /** Only change members that exist; never add one. Not together with `nx`. */
      xx?: boolean;
    } & (
    | {
        /**
         * Change a score only when the new one is higher. New members are still added. Not together
         * with `lt` or `nx`.
         */
        gt?: boolean;
        /**
         * Change a score only when the new one is lower. New members are still added. Not together
         * with `gt` or `nx`.
         */
        lt?: false;
      }
    | {
        /**
         * Change a score only when the new one is higher. New members are still added. Not together
         * with `lt` or `nx`.
         */
        gt?: false;
        /**
         * Change a score only when the new one is lower. New members are still added. Not together
         * with `gt` or `nx`.
         */
        lt?: boolean;
      }
  ))
);

/**
 * Which part of a score range to return, for paging through {@link SortedSetStore.zrangebyscore}.
 *
 * @example The second page of 20
 * ```ts
 * const limit: RangeLimit = { count: 20, offset: 20 };
 * await client.zset.zrangebyscore("invoices-by-amount", 100, "+inf", { limit });
 * ```
 */
export interface RangeLimit {
  /** How many matches to skip. */
  offset: number;
  /** How many matches to return at most. A negative number returns all that are left. */
  count: number;
}

/**
 * A stream and the place to read from, for {@link StreamStore.xread} and
 * {@link StreamStore.xreadgroup}.
 *
 * @example Read two event logs from where we stopped
 * ```ts
 * const streams: XReadStream[] = [
 *   { id: "1767225600000-0", key: "events:orders" },
 *   { id: "0", key: "events:refunds" }
 * ];
 * await client.stream.xread(streams, { count: 100 });
 * ```
 */
export interface XReadStream {
  /** The key of the stream. */
  key: string;
  /**
   * Return entries after this ID. `"0"` is the beginning and `"$"` only what comes next. In a
   * consumer group, `">"` means entries nobody has received.
   */
  id: string;
}

/**
 * A place to store with {@link GeoStore.geoadd}.
 *
 * @example
 * ```ts
 * const shop: GeoMember = { latitude: 38.7223, longitude: -9.1393, member: "shop-lisbon" };
 * await client.geo.geoadd("shops", [shop]);
 * ```
 */
export interface GeoMember {
  /**
   * East-west position in degrees, from -180 to 180. Note that it comes before latitude in the
   * command.
   */
  longitude: number;
  /** North-south position in degrees, from -85.05 to 85.05. Places closer to the poles are refused. */
  latitude: number;
  /** What is at this place, encoded with the client's codec. */
  member: unknown;
}

/**
 * Which places {@link GeoStore.geoadd} may add or move.
 *
 * @example Move couriers that are on duty, without adding others
 * ```ts
 * const options: GeoAddOptions = { ch: true, xx: true };
 * const moved = await client.geo.geoadd(
 *   "couriers", [{ latitude: 38.71, longitude: -9.14, member: "courier-3" }], options
 * );
 * ```
 */
export type GeoAddOptions = {
  /** Count moved members too, not only new ones, in the returned number. Default: false. */
  ch?: boolean;
} & (
  | {
      /** Only add new members; never move one. Not together with `xx`. */
      nx?: boolean;
      /** Only move members that exist; never add one. Not together with `nx`. */
      xx?: false;
    }
  | {
      /** Only add new members; never move one. Not together with `xx`. */
      nx?: false;
      /** Only move members that exist; never add one. Not together with `nx`. */
      xx?: boolean;
    }
);

/**
 * Records with named fields under one key: a user profile, a shopping cart, an order. Reach it as
 * `client.hash`.
 *
 * Each field is stored on its own, so changing one does not rewrite or race with the others, and a
 * field can have its own expiry. Use {@link KeyValueStore} when you always read and write the
 * record as a whole.
 *
 * Field names are text. Field values go through the client's codec.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Keep a shopping cart
 * ```ts
 * await client.hash.hset("cart:user-42", { "sku-17": 1, "sku-88": 2 });
 * await client.hash.hincrby("cart:user-42", "sku-88", 1);
 * const cart = await client.hash.hgetall<number>("cart:user-42"); // { "sku-17": 1, "sku-88": 3 }
 * ```
 */
export class HashStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.hash`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Writes one or more fields of a record, and leaves its other fields alone.
   *
   * @param key - The record. It is created when it does not exist.
   * @param entries - Fields and values, as an object or as pairs. At least one.
   * @returns How many fields are new. Fields that existed are overwritten and not counted.
   * @throws `TypeError` when there are no entries.
   * @throws {@link FerricStoreError} when the key holds another data type.
   *
   * @example Change the plan of a customer
   * ```ts
   * await client.hash.hset("customer:7", { plan: "pro", seats: 12 });
   * ```
   */
  async hset(key: string, entries: Record<string, unknown> | [string, unknown][]): Promise<number> {
    return number(await commandArgs(this.client, keyValueArgs(["HSET", key], this.client.codec, entries)));
  }

  /**
   * Reads one field of a record.
   *
   * @typeParam T - The type you stored. It is not checked at run time.
   * @param key - The record.
   * @param field - The field name.
   * @returns The decoded value, or `null` when the record or the field does not exist.
   *
   * @example Read the plan of a customer
   * ```ts
   * const plan = await client.hash.hget<string>("customer:7", "plan") ?? "free";
   * ```
   */
  async hget<T = unknown>(key: string, field: string): Promise<T | null> {
    return decode<T>(this.client.codec, await this.client.command("HGET", key, field));
  }

  /**
   * Deletes the fields of an array from a record. The record itself goes away with its last field.
   *
   * @param key - The record.
   * @param fields - At least one field name.
   * @returns How many of the fields existed.
   * @throws `TypeError` when the array is empty.
   *
   * @example Remove items that are no longer sold
   * ```ts
   * await client.hash.hdel("cart:user-42", discontinuedSkus);
   * ```
   */
  hdel(key: string, fields: readonly string[]): Promise<number>;
  /**
   * Deletes the fields you name from a record. The record itself goes away with its last field.
   *
   * @param key - The record.
   * @param field - The first field name.
   * @param fields - More field names.
   * @returns How many of the fields existed.
   *
   * @example Take an item out of a cart
   * ```ts
   * await client.hash.hdel("cart:user-42", "sku-17");
   * ```
   */
  hdel(key: string, field: string, ...fields: string[]): Promise<number>;
  async hdel(key: string, ...fieldsOrArray: (string | readonly string[])[]): Promise<number> {
    const fields = requireNonEmpty(arrayOrRest<string>(fieldsOrArray), "HDEL", "field");
    return number(await commandArgs(this.client, concatArgs(["HDEL", key], fields)));
  }

  /**
   * Reads several fields of a record in one call.
   *
   * @typeParam T - The type stored in every field. It is not checked at run time.
   * @param key - The record.
   * @param fields - At least one field name.
   * @returns One item per field, in the same order, with `null` for a field that does not exist.
   * @throws `TypeError` when the array is empty.
   *
   * @example Read what a page header needs
   * ```ts
   * const [name, plan] = await client.hash.hmget<string>("customer:7", ["name", "plan"]);
   * ```
   */
  async hmget<T = unknown>(key: string, fields: string[]): Promise<(T | null)[]> {
    requireNonEmpty(fields, "HMGET", "field");
    const fieldCount = fields.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["HMGET", key], fields)),
      fieldCount,
      "HMGET",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Reads a whole record as an object.
   *
   * It sends every field, so for a record with thousands of fields use {@link HashStore.hscan} or
   * {@link HashStore.hmget}.
   *
   * @typeParam T - The type stored in every field. It is not checked at run time.
   * @param key - The record.
   * @returns The fields and their values; an empty object when the record does not exist.
   *
   * @example Show a cart
   * ```ts
   * const cart = await client.hash.hgetall<number>("cart:user-42");
   * for (const [sku, quantity] of Object.entries(cart)) console.log(sku, quantity);
   * ```
   */
  async hgetall<T = unknown>(key: string): Promise<Record<string, T | null>> {
    return decodeHashRecord<T>(this.client.codec, await this.client.command("HGETALL", key));
  }

  /**
   * Tells whether a record has a field, without reading the value.
   *
   * @param key - The record.
   * @param field - The field name.
   * @returns `true` when the field exists.
   *
   * @example Check whether a feature was turned on for a customer
   * ```ts
   * const enabled = await client.hash.hexists("features:customer-7", "beta-editor");
   * ```
   */
  async hexists(key: string, field: string): Promise<boolean> {
    return binaryBooleanResponse(await this.client.command("HEXISTS", key, field));
  }

  /**
   * Lists the field names of a record.
   *
   * @param key - The record.
   * @returns The names; empty when the record does not exist.
   *
   * @example List the products in a cart
   * ```ts
   * const skus = await client.hash.hkeys("cart:user-42");
   * ```
   */
  async hkeys(key: string): Promise<string[]> {
    return mapArray(await this.client.command("HKEYS", key), "HKEYS", textToken);
  }

  /**
   * Lists the values of a record, without the field names.
   *
   * @typeParam T - The type stored in every field. It is not checked at run time.
   * @param key - The record.
   * @returns The values; empty when the record does not exist.
   *
   * @example Count the items in a cart
   * ```ts
   * const quantities = await client.hash.hvals<number>("cart:user-42");
   * const items = quantities.reduce<number>((sum, quantity) => sum + (quantity ?? 0), 0);
   * ```
   */
  async hvals<T = unknown>(key: string): Promise<(T | null)[]> {
    return mapArray(
      await this.client.command("HVALS", key),
      "HVALS",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Counts the fields of a record.
   *
   * @param key - The record.
   * @returns The number of fields; 0 when the record does not exist.
   *
   * @example Show a badge on the cart icon
   * ```ts
   * const differentProducts = await client.hash.hlen("cart:user-42");
   * ```
   */
  async hlen(key: string): Promise<number> {
    return number(await this.client.command("HLEN", key));
  }

  /**
   * Adds a whole number to one field and returns the new value. No update is lost when many callers
   * count at once.
   *
   * @param key - The record. It is created when it does not exist.
   * @param field - The counter field. It starts at 0.
   * @param increment - How much to add; negative subtracts.
   * @returns The value after the change.
   * @throws {@link FerricStoreError} when the field holds something that is not an integer.
   *
   * @example Count deliveries per courier in one record
   * ```ts
   * await client.hash.hincrby("deliveries:2026-03-01", "courier-3", 1);
   * ```
   */
  async hincrby(key: string, field: string, increment: number | bigint): Promise<IntegerReply> {
    return integerReply(await this.client.command("HINCRBY", key, field, increment));
  }

  /**
   * Adds a decimal number to one field and returns the new value as text, so that no digit is lost.
   *
   * @param key - The record. It is created when it does not exist.
   * @param field - The field to change. It starts at 0.
   * @param increment - How much to add; negative subtracts.
   * @returns The new value as a decimal string.
   *
   * @example Add up machine hours
   * ```ts
   * const hours = Number(await client.hash.hincrbyfloat("gpu-hours:2026-03", "team-vision", 1.25));
   * ```
   */
  async hincrbyfloat(key: string, field: string, increment: number): Promise<string> {
    return string(await this.client.command("HINCRBYFLOAT", key, field, increment));
  }

  /**
   * Writes a field only when the record does not have it yet.
   *
   * @param key - The record. It is created when it does not exist.
   * @param field - The field name.
   * @param value - The value.
   * @returns `true` when written, `false` when the field existed and was left alone.
   *
   * @example Remember the first time a customer paid
   * ```ts
   * await client.hash.hsetnx("customer:7", "first_payment_at", new Date().toISOString());
   * ```
   */
  async hsetnx(key: string, field: string, value: unknown): Promise<boolean> {
    return binaryBooleanResponse(await this.client.command("HSETNX", key, field, encode(this.client.codec, value)));
  }

  /**
   * Returns the size of a field's value in bytes, without sending it.
   *
   * @param key - The record.
   * @param field - The field name.
   * @returns The encoded size, or 0 when the field does not exist.
   *
   * @example Avoid loading a very long note
   * ```ts
   * const tooLong = await client.hash.hstrlen("customer:7", "notes") > 100_000;
   * ```
   */
  async hstrlen(key: string, field: string): Promise<number> {
    return number(await this.client.command("HSTRLEN", key, field));
  }

  /**
   * Picks one random field name of a record.
   *
   * @param key - The record.
   * @returns A field name, or `null` when the record does not exist.
   *
   * @example Pick a tip of the day
   * ```ts
   * const tip = await client.hash.hrandfield("tips");
   * ```
   */
  hrandfield(key: string): Promise<string | null>;
  /**
   * Picks several random field names of a record.
   *
   * @param key - The record.
   * @param count - How many. A positive number never repeats a field and returns at most all of
   *   them; a negative one returns exactly that many and may repeat.
   * @param withValues - Left out or `false`: names only.
   * @returns The names; empty when the record does not exist.
   *
   * @example Pick three quiz questions
   * ```ts
   * const questions = await client.hash.hrandfield("quiz:geography", 3);
   * ```
   */
  hrandfield(key: string, count: number, withValues?: false): Promise<string[]>;
  /**
   * Picks several random fields of a record, with their values.
   *
   * @typeParam T - The type stored in every field. It is not checked at run time.
   * @param key - The record.
   * @param count - How many. A positive number never repeats a field; a negative one may.
   * @param withValues - `true` to get the values too.
   * @returns A flat list: name, value, name, value.
   *
   * @example Pick a question with its answer
   * ```ts
   * const [question, answer] = await client.hash.hrandfield<string>("quiz:geography", 1, true);
   * ```
   */
  hrandfield<T = unknown>(
    key: string,
    count: number,
    withValues: true
  ): Promise<(string | T | null)[]>;
  /**
   * Picks several random fields, with or without values, when you only know which at run time.
   *
   * @typeParam T - The type stored in every field. It is not checked at run time.
   * @param key - The record.
   * @param count - How many. A positive number never repeats a field; a negative one may.
   * @param withValues - `true` returns name, value, name, value; `false` returns names.
   * @returns The names, or the flat list of names and values.
   *
   * @example
   * ```ts
   * const picked = await client.hash.hrandfield("quiz:geography", 3, showAnswers);
   * ```
   */
  hrandfield<T = unknown>(
    key: string,
    count: number,
    withValues: boolean
  ): Promise<string[] | (string | T | null)[]>;
  async hrandfield(key: string, count?: number, withValues = false): Promise<unknown> {
    if (withValues && count == null) {
      throw new TypeError("HRANDFIELD WITHVALUES requires a count");
    }
    const args: CommandArgument[] = ["HRANDFIELD", key];
    if (count != null) args.push(count);
    if (withValues) args.push("WITHVALUES");
    const response = await commandArgs(this.client, args);
    if (count == null) return response == null ? null : textToken(response);
    if (withValues) return decodeHashFlatPairs(this.client.codec, response);
    return mapArray(response, "HRANDFIELD", textToken);
  }

  /**
   * Walks the fields of a large record page by page.
   *
   * Start with cursor `"0"` and pass back the cursor you get until it is `"0"` again. The cursor is
   * a position in the field list, so fields added or removed meanwhile can be missed or seen twice.
   *
   * @typeParam T - The type stored in every field. It is not checked at run time.
   * @param key - The record.
   * @param cursor - `"0"` to begin, then the cursor of the last page.
   * @param options - Filter field names by `match`; page size hint in `count`, 10 when left out.
   * @returns The next cursor and a flat list of name, value, name, value.
   *
   * @example Export the settings of a large tenant
   * ```ts
   * let cursor = "0";
   * do {
   *   const [next, entries] = await client.hash.hscan("settings:tenant-7", cursor, { count: 200 });
   *   for (let i = 0; i < entries.length; i += 2) console.log(entries[i], entries[i + 1]);
   *   cursor = next;
   * } while (cursor !== "0");
   * ```
   */
  async hscan<T = unknown>(
    key: string,
    cursor: string | number,
    options: CollectionScanOptions = {}
  ): Promise<HashScanResult<T>> {
    return decodeScanTuple(
      await this.client.command("HSCAN", key, cursor, ...scanOptions(options, "HSCAN")),
      (items) => decodeHashFlatPairs<T>(this.client.codec, items)
    );
  }

  /**
   * Makes single fields of a record disappear after a number of seconds. The rest of the record
   * stays.
   *
   * @param key - The record.
   * @param seconds - Lifetime from now, in seconds.
   * @param fields - At least one field name.
   * @returns One number per field: 1 when the expiry was set, -2 when the field does not exist.
   * @throws `TypeError` when the array is empty.
   *
   * @example Hold a cart item for fifteen minutes
   * ```ts
   * await client.hash.hexpire("cart:user-42", 900, ["concert-ticket-12A"]);
   * ```
   */
  async hexpire(key: string, seconds: number, fields: string[]): Promise<number[]> {
    requireNonEmpty(fields, "HEXPIRE", "field");
    const fieldCount = fields.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["HEXPIRE", key, seconds, "FIELDS", fieldCount], fields)),
      fieldCount,
      "HEXPIRE",
      number
    );
  }

  /**
   * Tells how many seconds single fields have left.
   *
   * @param key - The record.
   * @param fields - At least one field name.
   * @returns One number per field: the seconds left, -1 when it never expires, -2 when it does not
   *   exist.
   * @throws `TypeError` when the array is empty.
   *
   * @example Show how long a ticket is still held
   * ```ts
   * const [seconds] = await client.hash.httl("cart:user-42", ["concert-ticket-12A"]);
   * ```
   */
  async httl(key: string, fields: string[]): Promise<IntegerReply[]> {
    requireNonEmpty(fields, "HTTL", "field");
    const fieldCount = fields.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["HTTL", key, "FIELDS", fieldCount], fields)),
      fieldCount,
      "HTTL",
      integerReply
    );
  }

  /**
   * Removes the expiry of single fields, so they stay.
   *
   * @param key - The record.
   * @param fields - At least one field name.
   * @returns One number per field: 1 when an expiry was removed, -1 when it had none, -2 when it
   *   does not exist.
   * @throws `TypeError` when the array is empty.
   *
   * @example Keep the ticket after payment
   * ```ts
   * await client.hash.hpersist("cart:user-42", ["concert-ticket-12A"]);
   * ```
   */
  async hpersist(key: string, fields: string[]): Promise<number[]> {
    requireNonEmpty(fields, "HPERSIST", "field");
    const fieldCount = fields.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["HPERSIST", key, "FIELDS", fieldCount], fields)),
      fieldCount,
      "HPERSIST",
      number
    );
  }

  /**
   * Makes single fields disappear after a number of milliseconds. Like {@link HashStore.hexpire},
   * with a finer unit.
   *
   * @param key - The record.
   * @param milliseconds - Lifetime from now, in milliseconds.
   * @param fields - At least one field name.
   * @returns One number per field: 1 when the expiry was set, -2 when the field does not exist.
   * @throws `TypeError` when the array is empty.
   *
   * @example Show a user as typing for a moment
   * ```ts
   * await client.hash.hset("chat:5:typing", { "user-42": true });
   * await client.hash.hpexpire("chat:5:typing", 1_500, ["user-42"]);
   * ```
   */
  async hpexpire(key: string, milliseconds: number, fields: string[]): Promise<number[]> {
    requireNonEmpty(fields, "HPEXPIRE", "field");
    const fieldCount = fields.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["HPEXPIRE", key, milliseconds, "FIELDS", fieldCount], fields)),
      fieldCount,
      "HPEXPIRE",
      number
    );
  }

  /**
   * Tells how many milliseconds single fields have left.
   *
   * @param key - The record.
   * @param fields - At least one field name.
   * @returns One number per field: the milliseconds left, -1 when it never expires, -2 when it does
   *   not exist.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * const [left] = await client.hash.hpttl("chat:5:typing", ["user-42"]);
   * ```
   */
  async hpttl(key: string, fields: string[]): Promise<IntegerReply[]> {
    requireNonEmpty(fields, "HPTTL", "field");
    const fieldCount = fields.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["HPTTL", key, "FIELDS", fieldCount], fields)),
      fieldCount,
      "HPTTL",
      integerReply
    );
  }

  /**
   * Tells at what moment single fields expire, in seconds since 1970.
   *
   * @param key - The record.
   * @param fields - At least one field name.
   * @returns One number per field: the Unix time in seconds, -1 when it never expires, -2 when it
   *   does not exist.
   * @throws `TypeError` when the array is empty.
   *
   * @example Print until when a ticket is held
   * ```ts
   * const [until] = await client.hash.hexpiretime("cart:user-42", ["concert-ticket-12A"]);
   * if (until != null && until > 0) console.log(new Date(Number(until) * 1000).toLocaleTimeString());
   * ```
   */
  async hexpiretime(key: string, fields: string[]): Promise<IntegerReply[]> {
    requireNonEmpty(fields, "HEXPIRETIME", "field");
    const fieldCount = fields.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["HEXPIRETIME", key, "FIELDS", fieldCount], fields)),
      fieldCount,
      "HEXPIRETIME",
      integerReply
    );
  }

  /**
   * Reads fields and deletes them in one atomic step, so only one caller gets them.
   *
   * @typeParam T - The type stored in every field. It is not checked at run time.
   * @param key - The record.
   * @param fields - At least one field name.
   * @returns One item per field, in the same order, with `null` for a field that did not exist.
   * @throws `TypeError` when the array is empty.
   *
   * @example Take the pending message of a user
   * ```ts
   * const [message] = await client.hash.hgetdel<string>("pending-notices", ["user-42"]);
   * if (message != null) await sendEmail("user-42", message);
   * ```
   */
  async hgetdel<T = unknown>(key: string, fields: string[]): Promise<(T | null)[]> {
    requireNonEmpty(fields, "HGETDEL", "field");
    const fieldCount = fields.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["HGETDEL", key, "FIELDS", fieldCount], fields)),
      fieldCount,
      "HGETDEL",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Reads fields and changes when they expire, in one atomic step.
   *
   * @typeParam T - The type stored in every field. It is not checked at run time.
   * @param key - The record.
   * @param fields - At least one field name.
   * @param options - The new expiry, or `persist: true` to remove it. Left out: the expiry stays.
   * @returns One item per field, in the same order, with `null` for a field that does not exist.
   * @throws `TypeError` when the array is empty, or more than one expiry option is given.
   *
   * @example Keep a held ticket while the buyer is still on the page
   * ```ts
   * await client.hash.hgetex("cart:user-42", ["concert-ticket-12A"], { ex: 900 });
   * ```
   */
  async hgetex<T = unknown>(key: string, fields: string[], options: GetExOptions = {}): Promise<(T | null)[]> {
    requireNonEmpty(fields, "HGETEX", "field");
    const fieldCount = fields.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(
        ["HGETEX", key],
        getexOptions(options),
        ["FIELDS", fieldCount],
        fields
      )),
      fieldCount,
      "HGETEX",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Writes fields that expire after a number of seconds, in one atomic step.
   *
   * @param key - The record. It is created when it does not exist.
   * @param seconds - Lifetime of these fields, in seconds, more than 0.
   * @param entries - Fields and values, as an object or as pairs. At least one.
   * @returns How many fields are new.
   * @throws `TypeError` when there are no entries.
   *
   * @example Cache the exchange rates of one bank for a minute
   * ```ts
   * await client.hash.hsetex("rates:bank-3", 60, { EUR: 1.0, USD: 1.08 });
   * ```
   */
  async hsetex(key: string, seconds: number, entries: Record<string, unknown> | [string, unknown][]): Promise<number> {
    return number(await commandArgs(this.client, keyValueArgs(["HSETEX", key, seconds], this.client.codec, entries)));
  }
}
