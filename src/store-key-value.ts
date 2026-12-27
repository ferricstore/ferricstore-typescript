import { binaryBooleanResponse, integerReply, okResponse, textResponse } from "./internal.js";
import { decodeScanTuple } from "./store-decoders.js";
import {
  arrayOrRest,
  commandArgs,
  concatArgs,
  decode,
  denseArray,
  denseArrayResponse,
  encode,
  getexOptions,
  keyValueArgs,
  mapArray,
  mapArrayResponse,
  number,
  requireNonEmpty,
  scanOptions,
  setOptions,
  string
} from "./store-utilities.js";
import type {
  ExpiryCondition,
  GetExOptions,
  IntegerReply,
  ScanOptions,
  SetOptions,
  StoreCommandClient
} from "./store.js";
import { assertKeyValueCommandSharesSlot } from "./key-slot-validation.js";

/**
 * Single values under a key: sessions, cached pages, counters, feature flags. Reach it as
 * `client.kv`.
 *
 * Every write is durable before the call returns, and each command is atomic on its own. Values go
 * through the client's codec, so a client made with {@link JsonCodec} stores and returns objects.
 * Use {@link HashStore} when you change one field of a record at a time, and Flows when the value
 * stands for work that has to be finished.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Keep a login session for one hour
 * ```ts
 * await client.kv.set("session:9f2c", { userId: "user-42" }, { ex: 3600 });
 * const session = await client.kv.get<{ userId: string }>("session:9f2c");
 * if (session == null) console.log("ask the user to sign in again");
 * ```
 */
export class KeyValueStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.kv`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Reads the value of a key.
   *
   * @typeParam T - The type you stored. It is not checked at run time.
   * @param key - The key to read.
   * @returns The decoded value, or `null` when the key does not exist, has expired, or holds
   *   another data type such as a hash. {@link KeyValueStore.type} tells which.
   *
   * @example Serve a cached product page
   * ```ts
   * const cached = await client.kv.get<string>("page:product:17");
   * const html = cached ?? await renderProductPage(17);
   * ```
   */
  async get<T = unknown>(key: string): Promise<T | null> {
    return decode<T>(this.client.codec, await this.client.command("GET", key));
  }

  /**
   * Stores a value under a key, replacing what was there and, unless you pass `keepTtl`, its
   * expiry.
   *
   * One call can also set the expiry, write only when the key is missing (`nx`) or present (`xx`),
   * and return the old value (`get`). Prefer that over two commands, which another caller can get
   * between.
   *
   * @param key - The key to write.
   * @param value - The value, encoded with the client's codec.
   * @param options - Expiry and condition. Left out: write always, never expire.
   * @returns `"OK"` or `true` when written, `false` or `null` when an `nx` or `xx` condition did
   *   not hold; test it as true or false. With `get`, the old decoded value, or `null` when there
   *   was none.
   * @throws `TypeError` when `nx` and `xx`, or two expiry options, are given together.
   *
   * @example Send a reminder e-mail once a day, however many servers try
   * ```ts
   * const first = await client.kv.set("reminder:user-42:2026-03-01", "sent", { ex: 86_400, nx: true });
   * if (first) await sendEmail("user-42", "Your trial ends tomorrow");
   * ```
   */
  async set(key: string, value: unknown, options: SetOptions = {}): Promise<unknown> {
    const serializedOptions = setOptions(options);
    const get = serializedOptions.includes("GET");
    const response = await this.client.command("SET", key, encode(this.client.codec, value), ...serializedOptions);
    return get ? decode(this.client.codec, response) : response;
  }

  /**
   * Deletes keys of any type, all at once from one array.
   *
   * @param keys - At least one key. The keys may live on different shards; the client then asks
   *   each shard, so the whole call is not atomic.
   * @returns How many of the keys existed.
   * @throws `TypeError` when the array is empty.
   *
   * @example Sign a user out on every device
   * ```ts
   * const sessions = await client.sets.smembers<string>("sessions:user-42");
   * if (sessions.length > 0) await client.kv.del(sessions.map((id) => `session:${id}`));
   * ```
   */
  del(keys: readonly string[]): Promise<number>;
  /**
   * Deletes the keys you name, of any type.
   *
   * @param key - The first key.
   * @param keys - More keys. They may live on different shards; the client then asks each shard, so
   *   the whole call is not atomic.
   * @returns How many of the keys existed; 0 when there was nothing to delete.
   *
   * @example Drop a cached page after an edit
   * ```ts
   * await client.kv.del("page:product:17", "page:product:17:mobile");
   * ```
   */
  del(key: string, ...keys: string[]): Promise<number>;
  async del(...keysOrArray: (string | readonly string[])[]): Promise<number> {
    const keys = requireNonEmpty(arrayOrRest<string>(keysOrArray), "DEL", "key");
    return number(await commandArgs(this.client, concatArgs(["DEL"], keys)));
  }

  /**
   * Counts how many of the keys in an array exist, without reading their values.
   *
   * @param keys - At least one key. A key named twice counts twice.
   * @returns The number of keys that exist, from 0 to `keys.length`.
   * @throws `TypeError` when the array is empty.
   *
   * @example Check that every part of an upload arrived
   * ```ts
   * const parts = [1, 2, 3].map((part) => `upload:88:part:${part}`);
   * const complete = await client.kv.exists(parts) === parts.length;
   * ```
   */
  exists(keys: readonly string[]): Promise<number>;
  /**
   * Tells whether a key exists, or counts how many of several do, without reading the values.
   *
   * @param key - The first key.
   * @param keys - More keys. A key named twice counts twice.
   * @returns The number of keys that exist. For one key that is 1 or 0.
   *
   * @example Refuse a used coupon
   * ```ts
   * if (await client.kv.exists("coupon-used:SPRING24") > 0) {
   *   throw new Error("This coupon was already used");
   * }
   * ```
   */
  exists(key: string, ...keys: string[]): Promise<number>;
  async exists(...keysOrArray: (string | readonly string[])[]): Promise<number> {
    const keys = requireNonEmpty(arrayOrRest<string>(keysOrArray), "EXISTS", "key");
    return number(await commandArgs(this.client, concatArgs(["EXISTS"], keys)));
  }

  /**
   * Reads many keys in one call, which is much faster than a `get` for each.
   *
   * @typeParam T - The type you stored in every key. It is not checked at run time.
   * @param keys - At least one key. They may live on different shards; the client then asks each
   *   shard, so the values are not one snapshot.
   * @returns One item per key, in the same order, with `null` for a key that does not exist.
   * @throws `TypeError` when the array is empty.
   *
   * @example Load the products of a shopping cart
   * ```ts
   * const ids = ["17", "23", "42"];
   * const products = await client.kv.mget<{ price: number }>(ids.map((id) => `product:${id}`));
   * const total = products.reduce((sum, product) => sum + (product?.price ?? 0), 0);
   * ```
   */
  async mget<T = unknown>(keys: string[]): Promise<(T | null)[]> {
    requireNonEmpty(keys, "MGET", "key");
    const keyCount = keys.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["MGET"], keys)),
      keyCount,
      "MGET",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Writes several keys as one atomic step: readers see all of the new values or none of them.
   *
   * All keys must live on one shard. Give them the same hash tag, the part in braces, as in
   * `{user:42}:cart`. Existing values and their expiry are replaced.
   *
   * @param entries - Keys and values, as an object or as pairs. At least one.
   * @returns `true` when written.
   * @throws `TypeError` when the keys do not share a shard, or there are none. Nothing is written.
   *
   * @example Change a user's e-mail and mark it unverified together
   * ```ts
   * await client.kv.mset({
   *   "{user:42}:email": "ada@example.com",
   *   "{user:42}:email-verified": false
   * });
   * ```
   */
  async mset(entries: Record<string, unknown> | [string, unknown][]): Promise<boolean> {
    const args = keyValueArgs(["MSET"], this.client.codec, entries);
    assertKeyValueCommandSharesSlot(args, "MSET");
    return okResponse(await commandArgs(this.client, args));
  }

  /**
   * Writes several keys only when none of them exists, as one atomic step.
   *
   * All keys must live on one shard: give them the same hash tag, as in `{seat:12A}:holder`.
   *
   * @param entries - Keys and values, as an object or as pairs. At least one.
   * @returns `true` when all were written, `false` when at least one key existed and nothing
   *   changed.
   * @throws `TypeError` when the keys do not share a shard, or there are none.
   *
   * @example Reserve a seat with its price, or not at all
   * ```ts
   * const reserved = await client.kv.msetnx({
   *   "{seat:12A}:holder": "passenger-7",
   *   "{seat:12A}:price": 129
   * });
   * if (!reserved) console.log("someone else took seat 12A");
   * ```
   */
  async msetnx(entries: Record<string, unknown> | [string, unknown][]): Promise<boolean> {
    const args = keyValueArgs(["MSETNX"], this.client.codec, entries);
    assertKeyValueCommandSharesSlot(args, "MSETNX");
    return binaryBooleanResponse(await commandArgs(this.client, args));
  }

  /**
   * Adds one to a counter and returns the new value. No update is lost when many callers count at
   * once.
   *
   * A key that does not exist starts at 0. The value must be a whole number, so do not write the
   * key with a codec that adds quotes.
   *
   * @param key - The counter.
   * @returns The value after the change.
   * @throws {@link FerricStoreError} when the key holds something that is not an integer.
   *
   * @example Count page views per day
   * ```ts
   * const views = await client.kv.incr("views:product:17:2026-03-01");
   * ```
   */
  async incr(key: string): Promise<IntegerReply> {
    return integerReply(await this.client.command("INCR", key));
  }

  /**
   * Subtracts one from a counter and returns the new value.
   *
   * The result can go below zero; the server does not stop there. A key that does not exist starts
   * at 0.
   *
   * @param key - The counter.
   * @returns The value after the change.
   * @throws {@link FerricStoreError} when the key holds something that is not an integer.
   *
   * @example Take one item out of stock
   * ```ts
   * const left = await client.kv.decr("stock:sku-88");
   * if (left < 0) await client.kv.incr("stock:sku-88"); // sold out: put it back
   * ```
   */
  async decr(key: string): Promise<IntegerReply> {
    return integerReply(await this.client.command("DECR", key));
  }

  /**
   * Adds a whole number to a counter and returns the new value.
   *
   * @param key - The counter. It starts at 0 when it does not exist.
   * @param increment - How much to add. Negative numbers subtract. Use a `bigint` above 2^53.
   * @returns The value after the change; a `bigint` when it is outside the safe integer range.
   * @throws {@link FerricStoreError} when the key holds something that is not an integer.
   *
   * @example Add up the bytes a customer uploaded
   * ```ts
   * const used = await client.kv.incrby("usage:customer-7:bytes", 48_120);
   * ```
   */
  async incrby(key: string, increment: number | bigint): Promise<IntegerReply> {
    return integerReply(await this.client.command("INCRBY", key, increment));
  }

  /**
   * Subtracts a whole number from a counter and returns the new value.
   *
   * @param key - The counter. It starts at 0 when it does not exist.
   * @param decrement - How much to subtract. Use a `bigint` above 2^53.
   * @returns The value after the change; it can be negative.
   * @throws {@link FerricStoreError} when the key holds something that is not an integer.
   *
   * @example Spend loyalty points
   * ```ts
   * const points = await client.kv.decrby("points:user-42", 250);
   * ```
   */
  async decrby(key: string, decrement: number | bigint): Promise<IntegerReply> {
    return integerReply(await this.client.command("DECRBY", key, decrement));
  }

  /**
   * Adds a decimal number to a value and returns the new value as text.
   *
   * The result is a string so that no digit is lost on the way. For money, prefer
   * {@link KeyValueStore.incrby} on cents: decimal fractions are rounded.
   *
   * @param key - The value to change. It starts at 0 when it does not exist.
   * @param increment - How much to add; negative subtracts. Infinity and NaN are refused.
   * @returns The new value as a decimal string.
   *
   * @example Add up the kilometres a van drove
   * ```ts
   * const km = Number(await client.kv.incrbyfloat("distance:van-3", 12.7));
   * ```
   */
  async incrbyfloat(key: string, increment: number): Promise<string> {
    return string(await this.client.command("INCRBYFLOAT", key, increment));
  }

  /**
   * Adds bytes to the end of a value and returns the new length.
   *
   * The value is encoded with the client's codec first. With {@link JsonCodec} the pieces are
   * separate JSON texts, which cannot be read back as one value, so use this with {@link RawCodec}.
   *
   * @param key - The value to extend. It is created when it does not exist.
   * @param value - What to add.
   * @returns The length after the change, in bytes.
   *
   * @example Collect the output of a build
   * ```ts
   * await client.kv.append("build:311:log", "compiling 48 files\n");
   * ```
   */
  async append(key: string, value: unknown): Promise<number> {
    return number(await this.client.command("APPEND", key, encode(this.client.codec, value)));
  }

  /**
   * Returns the size of a stored value in bytes, without sending the value.
   *
   * @param key - The key to measure.
   * @returns The encoded size, or 0 when the key does not exist.
   *
   * @example Read a report only when it is small enough to show
   * ```ts
   * const bytes = await client.kv.strlen("report:2026-02");
   * if (bytes > 5_000_000) console.log("offer a download instead");
   * ```
   */
  async strlen(key: string): Promise<number> {
    return number(await this.client.command("STRLEN", key));
  }

  /**
   * Replaces a value and returns the old one, as one atomic step.
   *
   * The expiry is removed. To set one in the same step, use {@link KeyValueStore.set} with
   * `get: true`.
   *
   * @typeParam T - The type of the old value. It is not checked at run time.
   * @param key - The key to replace.
   * @param value - The new value.
   * @returns The old value, or `null` when there was none.
   *
   * @example Read a counter and start a new period
   * ```ts
   * const signups = await client.kv.getset<number>("signups:this-hour", 0);
   * ```
   */
  async getset<T = unknown>(key: string, value: unknown): Promise<T | null> {
    return decode<T>(this.client.codec, await this.client.command("GETSET", key, encode(this.client.codec, value)));
  }

  /**
   * Reads a value and deletes it in one atomic step, so only one caller gets it.
   *
   * @typeParam T - The type of the value. It is not checked at run time.
   * @param key - The key to take.
   * @returns The value, or `null` when the key does not exist.
   *
   * @example Accept a password-reset link once
   * ```ts
   * const userId = await client.kv.getdel<string>("reset-token:71ac");
   * if (userId == null) throw new Error("This link was already used or has expired");
   * ```
   */
  async getdel<T = unknown>(key: string): Promise<T | null> {
    return decode<T>(this.client.codec, await this.client.command("GETDEL", key));
  }

  /**
   * Reads a value and changes when it expires, in one atomic step.
   *
   * @typeParam T - The type of the value. It is not checked at run time.
   * @param key - The key to read.
   * @param options - The new expiry, or `persist: true` to remove it. Left out: the expiry stays,
   *   and this is a `get`.
   * @returns The value, or `null` when the key does not exist.
   * @throws `TypeError` when more than one expiry option is given.
   *
   * @example Keep a session alive while it is used
   * ```ts
   * const session = await client.kv.getex<{ userId: string }>("session:9f2c", { ex: 1800 });
   * ```
   */
  async getex<T = unknown>(key: string, options: GetExOptions = {}): Promise<T | null> {
    return decode<T>(this.client.codec, await this.client.command("GETEX", key, ...getexOptions(options)));
  }

  /**
   * Writes a value only when the key does not exist yet.
   *
   * There is no expiry here. When the key should go away by itself, use {@link KeyValueStore.set}
   * with `nx` and `ex` together.
   *
   * @param key - The key to create.
   * @param value - The value.
   * @returns `true` when written, `false` when the key existed and was left alone.
   *
   * @example Record who signed up first with a name
   * ```ts
   * const free = await client.kv.setnx("username:ada", "user-42");
   * ```
   */
  async setnx(key: string, value: unknown): Promise<boolean> {
    return binaryBooleanResponse(await this.client.command("SETNX", key, encode(this.client.codec, value)));
  }

  /**
   * Stores a value that expires after a number of seconds, in one atomic step.
   *
   * @param key - The key to write.
   * @param seconds - Lifetime in seconds, more than 0.
   * @param value - The value.
   * @returns `true` when written.
   *
   * @example Cache a weather report for ten minutes
   * ```ts
   * await client.kv.setex("weather:lisbon", 600, { celsius: 19 });
   * ```
   */
  async setex(key: string, seconds: number, value: unknown): Promise<boolean> {
    return okResponse(await this.client.command("SETEX", key, seconds, encode(this.client.codec, value)));
  }

  /**
   * Stores a value that expires after a number of milliseconds. Use it for lifetimes under a
   * second; otherwise {@link KeyValueStore.setex} reads better.
   *
   * @param key - The key to write.
   * @param milliseconds - Lifetime in milliseconds, more than 0.
   * @param value - The value.
   * @returns `true` when written.
   *
   * @example Ignore a second click on the same button
   * ```ts
   * await client.kv.psetex("click:order-31", 750, "handled");
   * ```
   */
  async psetex(key: string, milliseconds: number, value: unknown): Promise<boolean> {
    return okResponse(await this.client.command("PSETEX", key, milliseconds, encode(this.client.codec, value)));
  }

  /**
   * Reads part of a value by byte position, so you need not fetch a large one whole.
   *
   * The bytes come back as the server sent them and are not decoded with the codec: a part of a
   * JSON text is not JSON.
   *
   * @param key - The key to read.
   * @param start - First byte, counted from 0. Negative counts from the end.
   * @param end - Last byte, included. `-1` is the last one.
   * @returns The bytes, usually a `Buffer`; empty when the key does not exist or the range is
   *   outside the value.
   *
   * @example Look at the header of a stored image
   * ```ts
   * const header = await client.kv.getrange("image:88", 0, 7);
   * ```
   */
  async getrange(key: string, start: number, end: number): Promise<Buffer | string | unknown> {
    return await this.client.command("GETRANGE", key, start, end);
  }

  /**
   * Overwrites bytes inside a value, starting at a position.
   *
   * Bytes between the old end and `offset` become zero. The value is encoded with the client's
   * codec, so use this with {@link RawCodec}.
   *
   * @param key - The value to change. It is created when it does not exist.
   * @param offset - First byte to overwrite, counted from 0.
   * @param value - The new bytes.
   * @returns The length of the value after the change, in bytes.
   *
   * @example Update one fixed-width slot of a record
   * ```ts
   * await client.kv.setrange("sensor:7:record", 16, "0042");
   * ```
   */
  async setrange(key: string, offset: number, value: unknown): Promise<number> {
    return number(await this.client.command("SETRANGE", key, offset, encode(this.client.codec, value)));
  }

  /**
   * Makes a key of any type disappear after a number of seconds.
   *
   * @param key - The key.
   * @param seconds - Lifetime from now, in seconds. A negative number deletes the key at once.
   * @param condition - Change the expiry only when it holds; see {@link ExpiryCondition}. Left out:
   *   always.
   * @returns `true` when the expiry was set, `false` when the key does not exist or the condition
   *   did not hold.
   *
   * @example Forget an abandoned cart after a week
   * ```ts
   * await client.hash.hset("cart:user-42", { "sku-88": 2 });
   * await client.kv.expire("cart:user-42", 7 * 86_400);
   * ```
   */
  async expire(key: string, seconds: number, condition?: ExpiryCondition): Promise<boolean> {
    return binaryBooleanResponse(
      await this.client.command("EXPIRE", key, seconds, ...(condition == null ? [] : [condition]))
    );
  }

  /**
   * Makes a key of any type disappear after a number of milliseconds.
   *
   * @param key - The key.
   * @param milliseconds - Lifetime from now, in milliseconds.
   * @param condition - Change the expiry only when it holds; see {@link ExpiryCondition}. Left out:
   *   always.
   * @returns `true` when the expiry was set, `false` when the key does not exist or the condition
   *   did not hold.
   *
   * @example Keep a typing indicator for one and a half seconds
   * ```ts
   * await client.kv.pexpire("typing:chat-5:user-42", 1_500);
   * ```
   */
  async pexpire(key: string, milliseconds: number, condition?: ExpiryCondition): Promise<boolean> {
    return binaryBooleanResponse(
      await this.client.command("PEXPIRE", key, milliseconds, ...(condition == null ? [] : [condition]))
    );
  }

  /**
   * Makes a key disappear at a moment you choose, given in seconds since 1970.
   *
   * @param key - The key.
   * @param unixSeconds - The moment, as a Unix time in seconds. Use {@link KeyValueStore.pexpireat}
   *   for `Date.now()`, which is in milliseconds.
   * @param condition - Change the expiry only when it holds; see {@link ExpiryCondition}. Left out:
   *   always.
   * @returns `true` when the expiry was set, `false` when the key does not exist or the condition
   *   did not hold.
   *
   * @example End an offer at midnight
   * ```ts
   * const midnight = new Date("2026-03-02T00:00:00Z").getTime() / 1000;
   * await client.kv.expireat("offer:spring", midnight);
   * ```
   */
  async expireat(key: string, unixSeconds: number, condition?: ExpiryCondition): Promise<boolean> {
    return binaryBooleanResponse(
      await this.client.command("EXPIREAT", key, unixSeconds, ...(condition == null ? [] : [condition]))
    );
  }

  /**
   * Makes a key disappear at a moment you choose, given in milliseconds since 1970.
   *
   * @param key - The key.
   * @param unixMilliseconds - The moment, on the same scale as `Date.now()`.
   * @param condition - Change the expiry only when it holds; see {@link ExpiryCondition}. Left out:
   *   always.
   * @returns `true` when the expiry was set, `false` when the key does not exist or the condition
   *   did not hold.
   *
   * @example Let several keys of one job expire at the same instant
   * ```ts
   * const deadline = Date.now() + 60_000;
   * await client.kv.pexpireat("job:31:input", deadline);
   * await client.kv.pexpireat("job:31:status", deadline);
   * ```
   */
  async pexpireat(key: string, unixMilliseconds: number, condition?: ExpiryCondition): Promise<boolean> {
    return binaryBooleanResponse(
      await this.client.command("PEXPIREAT", key, unixMilliseconds, ...(condition == null ? [] : [condition]))
    );
  }

  /**
   * Tells how many seconds a key has left.
   *
   * @param key - The key.
   * @returns The seconds left, -1 when the key never expires, and -2 when it does not exist.
   *
   * @example Tell a user when to try again
   * ```ts
   * const seconds = await client.kv.ttl("login-blocked:user-42");
   * if (seconds > 0) console.log(`Try again in ${seconds} seconds`);
   * ```
   */
  async ttl(key: string): Promise<IntegerReply> {
    return integerReply(await this.client.command("TTL", key));
  }

  /**
   * Tells how many milliseconds a key has left.
   *
   * @param key - The key.
   * @returns The milliseconds left, -1 when the key never expires, and -2 when it does not exist.
   *
   * @example Refresh a cached value shortly before it ends
   * ```ts
   * if (await client.kv.pttl("rates:eur") < 5_000) await refreshExchangeRates();
   * ```
   */
  async pttl(key: string): Promise<IntegerReply> {
    return integerReply(await this.client.command("PTTL", key));
  }

  /**
   * Removes the expiry of a key, so it stays until it is deleted.
   *
   * @param key - The key.
   * @returns `true` when an expiry was removed, `false` when the key had none or does not exist.
   *
   * @example Keep a draft after the user saved it
   * ```ts
   * await client.kv.persist("draft:article-12");
   * ```
   */
  async persist(key: string): Promise<boolean> {
    return binaryBooleanResponse(await this.client.command("PERSIST", key));
  }

  /**
   * Tells at what moment a key expires, in seconds since 1970.
   *
   * @param key - The key.
   * @returns The Unix time in seconds, -1 when the key never expires, and -2 when it does not
   *   exist.
   *
   * @example Show when a download link ends
   * ```ts
   * const until = await client.kv.expiretime("download:88");
   * if (until > 0) console.log(new Date(Number(until) * 1000).toISOString());
   * ```
   */
  async expiretime(key: string): Promise<IntegerReply> {
    return integerReply(await this.client.command("EXPIRETIME", key));
  }

  /**
   * Tells at what moment a key expires, in milliseconds since 1970.
   *
   * @param key - The key.
   * @returns The moment on the scale of `Date.now()`, -1 when the key never expires, and -2 when it
   *   does not exist.
   *
   * @example Copy the expiry of one key to another
   * ```ts
   * const until = await client.kv.pexpiretime("job:31:input");
   * if (until > 0) await client.kv.pexpireat("job:31:output", Number(until));
   * ```
   */
  async pexpiretime(key: string): Promise<IntegerReply> {
    return integerReply(await this.client.command("PEXPIRETIME", key));
  }

  /**
   * Names the kind of data a key holds.
   *
   * @param key - The key.
   * @returns `"string"`, `"hash"`, `"list"`, `"set"`, `"zset"` or `"stream"`, and `"none"` when the
   *   key does not exist.
   *
   * @example Find out why a command answered with a type error
   * ```ts
   * console.log(await client.kv.type("cart:user-42")); // "hash": use client.hash
   * ```
   */
  async type(key: string): Promise<string> {
    return string(await this.client.command("TYPE", key));
  }

  /**
   * Deletes the keys of an array. On FerricStore this is the same as {@link KeyValueStore.del}:
   * both give the disk space back later, in the background.
   *
   * @param keys - At least one key. Keys on different shards are deleted shard by shard, not
   *   atomically.
   * @returns How many of the keys existed.
   * @throws `TypeError` when the array is empty.
   *
   * @example Remove the parts of a finished upload
   * ```ts
   * await client.kv.unlink([1, 2, 3].map((part) => `upload:88:part:${part}`));
   * ```
   */
  unlink(keys: readonly string[]): Promise<number>;
  /**
   * Deletes the keys you name. On FerricStore this is the same as {@link KeyValueStore.del}: both
   * give the disk space back later, in the background.
   *
   * @param key - The first key.
   * @param keys - More keys. Keys on different shards are deleted shard by shard, not atomically.
   * @returns How many of the keys existed.
   *
   * @example Remove an old export
   * ```ts
   * await client.kv.unlink("export:2025-q4");
   * ```
   */
  unlink(key: string, ...keys: string[]): Promise<number>;
  async unlink(...keysOrArray: (string | readonly string[])[]): Promise<number> {
    const keys = requireNonEmpty(arrayOrRest<string>(keysOrArray), "UNLINK", "key");
    return number(await commandArgs(this.client, concatArgs(["UNLINK"], keys)));
  }

  /**
   * Moves a key of any type to another name, with its expiry, replacing what the new name held.
   *
   * Both keys must live on one shard: give them the same hash tag, the part in braces.
   *
   * @param key - The key to move.
   * @param newKey - Its new name.
   * @returns `true` when moved.
   * @throws {@link FerricStoreError} when `key` does not exist, or the keys are on different
   *   shards.
   *
   * @example Publish a page that was prepared under another key
   * ```ts
   * await client.kv.set("{page:home}:next", "<h1>Spring sale</h1>");
   * await client.kv.rename("{page:home}:next", "{page:home}:live");
   * ```
   */
  async rename(key: string, newKey: string): Promise<boolean> {
    return okResponse(await this.client.command("RENAME", key, newKey));
  }

  /**
   * Moves a key to another name only when that name is free. Both keys must live on one shard; see
   * {@link KeyValueStore.rename}.
   *
   * @param key - The key to move.
   * @param newKey - Its new name.
   * @returns `true` when moved, `false` when `newKey` already exists.
   * @throws {@link FerricStoreError} when `key` does not exist, or the keys are on different
   *   shards.
   *
   * @example Archive a report without replacing an older archive
   * ```ts
   * const archived = await client.kv.renamenx("{report:7}:current", "{report:7}:archived");
   * ```
   */
  async renamenx(key: string, newKey: string): Promise<boolean> {
    return binaryBooleanResponse(await this.client.command("RENAMENX", key, newKey));
  }

  /**
   * Copies a key of any type, with its expiry, to another name.
   *
   * Both keys must live on one shard: give them the same hash tag, the part in braces.
   *
   * @param source - The key to copy from.
   * @param destination - The key to write.
   * @param options - `replace: true` overwrites an existing destination. Left out: an existing
   *   destination is kept.
   * @returns `true` when copied, `false` when the destination exists and `replace` is not set.
   * @throws {@link FerricStoreError} when the keys are on different shards.
   *
   * @example Start a new template from an old one
   * ```ts
   * await client.kv.copy("{template:1}:body", "{template:1}:body-draft", { replace: true });
   * ```
   */
  async copy(source: string, destination: string, options: { replace?: boolean } = {}): Promise<boolean> {
    const replace = Object.hasOwn(options, "replace") && options.replace === true;
    return binaryBooleanResponse(
      await this.client.command("COPY", source, destination, ...(replace ? ["REPLACE"] : []))
    );
  }

  /**
   * Returns some key of the store. Useful to look at an unknown data set, not to pick work: use
   * {@link SetStore.spop} for that.
   *
   * @returns A key name, or `null` when the store is empty.
   *
   * @example Sample what lives in a store
   * ```ts
   * const key = await client.kv.randomkey();
   * if (key != null) console.log(key, await client.kv.type(key));
   * ```
   */
  async randomkey(): Promise<string | null> {
    const response = await this.client.command("RANDOMKEY");
    return response == null ? null : string(response);
  }

  /**
   * Lists every key that matches a pattern, in one answer.
   *
   * This walks the whole key space and holds the full list in memory. In production use
   * {@link KeyValueStore.scan}. A pattern of the form `prefix:*` uses an index and costs only the
   * keys that match.
   *
   * @param pattern - A glob: `*` for any text, `?` for one character.
   * @returns The matching key names, in no useful order.
   *
   * @example List the sessions of a small test store
   * ```ts
   * const sessions = await client.kv.keys("session:*");
   * ```
   */
  async keys(pattern: string): Promise<string[]> {
    return mapArray(
      await this.client.command("KEYS", pattern),
      "KEYS",
      (key) => textResponse(key, "KEYS")
    );
  }

  /**
   * Walks the keys of the store page by page, without blocking it.
   *
   * Start with cursor `"0"` and pass back the cursor you get until it is `"0"` again. Treat the
   * cursor as opaque text. Keys created or deleted while you scan can be missed.
   *
   * @param cursor - `"0"` to begin, then the cursor of the last page.
   * @param options - Filter by `match` or `type`, and a page size hint in `count`.
   * @returns The next cursor and the keys of this page. A page may be empty before the end.
   *
   * @example Delete every key of a closed account
   * ```ts
   * let cursor = "0";
   * do {
   *   const [next, keys] = await client.kv.scan(cursor, { count: 500, match: "account:77:*" });
   *   if (keys.length > 0) await client.kv.del(keys);
   *   cursor = next;
   * } while (cursor !== "0");
   * ```
   */
  async scan(cursor: string | number, options: ScanOptions = {}): Promise<[string, string[]]> {
    return decodeScanTuple(
      await this.client.command("SCAN", cursor, ...scanOptions(options)),
      (items) => mapArray(items, "SCAN", (key) => textResponse(key, "SCAN"))
    );
  }

  /**
   * Counts the keys of the store. A hash, list or set counts as one key.
   *
   * @returns The number of keys, without the ones the server keeps for itself.
   *
   * @example Watch the growth of a store
   * ```ts
   * console.log(`${await client.kv.dbsize()} keys`);
   * ```
   */
  async dbsize(): Promise<number> {
    return number(await this.client.command("DBSIZE"));
  }

  /**
   * Deletes every key of the store. There is no undo, so keep it out of production code.
   *
   * @param mode - `"ASYNC"` and `"SYNC"` are both accepted and do the same on FerricStore: the call
   *   returns when the keys are gone.
   * @returns `true` when done.
   *
   * @example Empty a test store before each test
   * ```ts
   * await client.kv.flushdb();
   * ```
   */
  async flushdb(mode?: "ASYNC" | "SYNC"): Promise<boolean> {
    return okResponse(await this.client.command("FLUSHDB", ...(mode == null ? [] : [mode])));
  }

  /**
   * Deletes every key of the store. FerricStore has one database, so this is the same as
   * {@link KeyValueStore.flushdb}.
   *
   * @param mode - `"ASYNC"` and `"SYNC"` are both accepted and do the same on FerricStore.
   * @returns `true` when done.
   *
   * @example Reset a development server
   * ```ts
   * if (process.env.NODE_ENV === "development") await client.kv.flushall();
   * ```
   */
  async flushall(mode?: "ASYNC" | "SYNC"): Promise<boolean> {
    return okResponse(await this.client.command("FLUSHALL", ...(mode == null ? [] : [mode])));
  }

  /**
   * Tells how the server describes the storage of a key, for debugging.
   *
   * @param key - The key.
   * @returns `"int"` for a whole number, `"embstr"` for other values up to 44 bytes, `"raw"` for
   *   longer ones, `"hashtable"`, `"quicklist"`, `"skiplist"` or `"stream"`, and `null` when there
   *   is no such key. These names describe the data type, not the real disk layout.
   *
   * @example Check whether a value counts as short
   * ```ts
   * const encoding = await client.kv.objectEncoding("greeting"); // "embstr"
   * ```
   */
  async objectEncoding(key: string): Promise<string | null> {
    const response = await this.client.command("OBJECT", "ENCODING", key);
    return response == null ? null : string(response);
  }

  /**
   * Returns the server's own help text for the OBJECT commands.
   *
   * @returns Lines of text, for a person to read.
   *
   * @example Print the help in a console tool
   * ```ts
   * console.log((await client.kv.objectHelp()).join("\n"));
   * ```
   */
  async objectHelp(): Promise<unknown[]> {
    return denseArray(await this.client.command("OBJECT", "HELP"), "OBJECT HELP");
  }

  /**
   * Tells how often a key was used lately, on the server's own scale.
   *
   * @param key - The key.
   * @returns A usage counter that also falls with time. Compare it between keys; the number means
   *   nothing alone.
   * @throws `TypeError` when the key does not exist. Check with {@link KeyValueStore.exists} first.
   *
   * @example Compare two cached pages
   * ```ts
   * const home = await client.kv.objectFreq("page:home");
   * const about = await client.kv.objectFreq("page:about");
   * ```
   */
  async objectFreq(key: string): Promise<number> {
    return number(await this.client.command("OBJECT", "FREQ", key));
  }

  /**
   * Tells for how many seconds a key has not been used.
   *
   * @param key - The key.
   * @returns The idle time in seconds. It is estimated from the usage counter, not measured
   *   exactly.
   * @throws `TypeError` when the key does not exist. Check with {@link KeyValueStore.exists} first.
   *
   * @example Find an export nobody reads
   * ```ts
   * if (await client.kv.objectIdleTime("export:2025-q4") > 30 * 86_400) {
   *   await client.kv.del("export:2025-q4");
   * }
   * ```
   */
  async objectIdleTime(key: string): Promise<number> {
    return number(await this.client.command("OBJECT", "IDLETIME", key));
  }

  /**
   * Returns 1 for every key that exists. It is there for tools that expect the command.
   *
   * @param key - The key.
   * @returns Always 1 on FerricStore.
   * @throws `TypeError` when the key does not exist. Check with {@link KeyValueStore.exists} first.
   *
   * @example Satisfy a monitoring tool
   * ```ts
   * const references = await client.kv.objectRefcount("session:9f2c"); // 1
   * ```
   */
  async objectRefcount(key: string): Promise<number> {
    return number(await this.client.command("OBJECT", "REFCOUNT", key));
  }

  /**
   * Returns 0 at once on FerricStore. A write is already durable when its own call returns, so
   * there is nothing to wait for.
   *
   * It exists for code written against other servers.
   *
   * @param numReplicas - Ignored.
   * @param timeoutMs - Ignored.
   * @returns Always 0.
   *
   * @example Keep ported code working
   * ```ts
   * await client.kv.set("order:1001", "paid"); // already durable here
   * await client.kv.wait(1, 100); // 0
   * ```
   */
  async wait(numReplicas: number, timeoutMs: number): Promise<number> {
    return number(await this.client.command("WAIT", numReplicas, timeoutMs));
  }

  /**
   * Returns `[0, 0]` at once on FerricStore. A write is already durable when its own call returns.
   *
   * It exists for code written against other servers.
   *
   * @param numLocal - Ignored.
   * @param numReplicas - Ignored.
   * @param timeoutMs - Ignored.
   * @returns Always `[0, 0]`.
   *
   * @example Keep ported code working
   * ```ts
   * const [local, replicas] = await client.kv.waitAof(1, 0, 100); // 0, 0
   * ```
   */
  async waitAof(
    numLocal: number,
    numReplicas: number,
    timeoutMs: number
  ): Promise<[IntegerReply, IntegerReply]> {
    const response = denseArrayResponse(
      await this.client.command("WAITAOF", numLocal, numReplicas, timeoutMs),
      2,
      "WAITAOF"
    );
    return [integerReply(response[0]), integerReply(response[1])];
  }

  /**
   * Estimates how much memory a key takes, value and bookkeeping together.
   *
   * @param key - The key.
   * @returns The size in bytes, or `null` when the key does not exist.
   *
   * @example Find the large carts
   * ```ts
   * const bytes = await client.kv.memoryUsage("cart:user-42");
   * if (bytes != null && bytes > 1_000_000) console.log("this cart is unusually large");
   * ```
   */
  async memoryUsage(key: string): Promise<number | null> {
    const response = await this.client.command("MEMORY", "USAGE", key);
    return response == null ? null : number(response);
  }
}
