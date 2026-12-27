import { binaryBooleanResponse, booleanResponse } from "./internal.js";
import { decodeScanTuple } from "./store-decoders.js";
import type { CollectionScanOptions, SetScanResult, StoreCommandClient } from "./store.js";
import {
  binaryInteger,
  commandArgs,
  concatArgs,
  decode,
  encode,
  encodedArgs,
  mapArray,
  mapArrayResponse,
  number,
  requireNonEmpty,
  scanOptions
} from "./store-utilities.js";

/**
 * Unordered groups without duplicates: tags, permissions, who has seen what. Reach it as
 * `client.sets`.
 *
 * Asking whether something is a member takes the same time for ten members or ten million. Use
 * {@link SortedSetStore} when members need an order, and {@link BloomFilterStore} or
 * {@link HyperLogLogStore} when a small error is fine and memory matters.
 *
 * Members go through the client's codec and are compared on their encoded bytes.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Count each visitor once
 * ```ts
 * await client.sets.sadd("visitors:2026-03-01", "user-42", "user-7", "user-42");
 * const visitors = await client.sets.scard("visitors:2026-03-01"); // 2
 * ```
 */
export class SetStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.sets`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Adds members to a set. A member that is already there stays once.
   *
   * @param key - The set. It is created when it does not exist.
   * @param member - The first member to add.
   * @param members - More members.
   * @returns How many members are new.
   *
   * @example Handle each webhook once
   * ```ts
   * const isNew = await client.sets.sadd("webhooks-seen", webhook.id) === 1;
   * if (isNew) await handleWebhook(webhook);
   * ```
   */
  sadd(key: string, member: unknown, ...members: unknown[]): Promise<number>;
  sadd(key: string, ...members: unknown[]): Promise<number> {
    return this.saddMany(key, members);
  }

  /**
   * Adds the members of an array to a set.
   *
   * Use this instead of spreading a long array into {@link SetStore.sadd}.
   *
   * @param key - The set. It is created when it does not exist.
   * @param members - At least one member.
   * @returns How many members are new.
   * @throws `TypeError` when the array is empty.
   *
   * @example Give a role all of its permissions
   * ```ts
   * await client.sets.saddMany("role:editor:permissions", ["article:write", "article:publish"]);
   * ```
   */
  async saddMany(key: string, members: readonly unknown[]): Promise<number> {
    return number(await commandArgs(this.client, encodedArgs(["SADD", key], this.client.codec, members)));
  }

  /**
   * Removes members from a set. The set itself goes away with its last member.
   *
   * @param key - The set.
   * @param member - The first member to remove.
   * @param members - More members.
   * @returns How many of them were in the set.
   *
   * @example Take a permission away
   * ```ts
   * await client.sets.srem("role:editor:permissions", "article:publish");
   * ```
   */
  srem(key: string, member: unknown, ...members: unknown[]): Promise<number>;
  srem(key: string, ...members: unknown[]): Promise<number> {
    return this.sremMany(key, members);
  }

  /**
   * Removes the members of an array from a set.
   *
   * @param key - The set.
   * @param members - At least one member.
   * @returns How many of them were in the set.
   * @throws `TypeError` when the array is empty.
   *
   * @example End several sessions of a user
   * ```ts
   * await client.sets.sremMany("sessions:user-42", expiredSessionKeys);
   * ```
   */
  async sremMany(key: string, members: readonly unknown[]): Promise<number> {
    return number(await commandArgs(this.client, encodedArgs(["SREM", key], this.client.codec, members)));
  }

  /**
   * Reads all members of a set.
   *
   * It sends the whole set. For one with thousands of members use {@link SetStore.sscan}.
   *
   * @typeParam T - The type of the members. It is not checked at run time.
   * @param key - The set.
   * @returns The members in no useful order; empty when the set does not exist.
   *
   * @example Load the permissions of a role
   * ```ts
   * const permissions = await client.sets.smembers<string>("role:editor:permissions");
   * ```
   */
  async smembers<T = unknown>(key: string): Promise<(T | null)[]> {
    return mapArray(
      await this.client.command("SMEMBERS", key),
      "SMEMBERS",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Tells whether a value is in a set.
   *
   * @param key - The set.
   * @param member - The value to look for.
   * @returns `true` when it is a member, `false` when it is not or the set does not exist.
   *
   * @example Check a permission
   * ```ts
   * if (!await client.sets.sismember("role:editor:permissions", "article:publish")) {
   *   throw new Error("You may not publish articles");
   * }
   * ```
   */
  async sismember(key: string, member: unknown): Promise<boolean> {
    const response = await this.client.command("SISMEMBER", key, encode(this.client.codec, member));
    if (response == null) throw new TypeError("SISMEMBER returned an invalid boolean response");
    return booleanResponse(response);
  }

  /**
   * Tells for several values at once whether they are in a set.
   *
   * @param key - The set.
   * @param members - At least one value.
   * @returns One number per value, in the same order: 1 for a member, 0 otherwise.
   * @throws `TypeError` when the array is empty.
   *
   * @example Mark the articles a user has read
   * ```ts
   * const read = await client.sets.smismember("read:user-42", ["article-1", "article-2"]);
   * ```
   */
  async smismember(key: string, members: unknown[]): Promise<number[]> {
    const memberCount = members.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedArgs(["SMISMEMBER", key], this.client.codec, members)),
      memberCount,
      "SMISMEMBER",
      binaryInteger
    );
  }

  /**
   * Counts the members of a set.
   *
   * @param key - The set.
   * @returns The number of members; 0 when the set does not exist.
   *
   * @example Show how many people like a photo
   * ```ts
   * const likes = await client.sets.scard("likes:photo-88");
   * ```
   */
  async scard(key: string): Promise<number> {
    return number(await this.client.command("SCARD", key));
  }

  /**
   * Picks random members and leaves them in the set.
   *
   * @typeParam T - The type of the members. It is not checked at run time.
   * @param key - The set.
   * @param count - Return an array of this many. A positive number never repeats a member and
   *   returns at most all of them; a negative one returns exactly that many and may repeat. Left
   *   out: one member, not in an array.
   * @returns The member or the array; `null` or an empty array when the set does not exist.
   *
   * @example Suggest three articles
   * ```ts
   * const suggestions = await client.sets.srandmember<string>("articles:popular", 3);
   * ```
   */
  async srandmember<T = unknown>(key: string, count?: number): Promise<T | (T | null)[] | null> {
    const response = await this.client.command("SRANDMEMBER", key, ...(count == null ? [] : [count]));
    return Array.isArray(response)
      ? mapArray(response, "SRANDMEMBER", (item) => decode<T>(this.client.codec, item))
      : decode<T>(this.client.codec, response);
  }

  /**
   * Takes random members out of a set.
   *
   * @typeParam T - The type of the members. It is not checked at run time.
   * @param key - The set.
   * @param count - Take up to this many and return an array. Left out: one member, not in an array.
   * @returns The member or the array; `null` or an empty array when the set does not exist.
   *
   * @example Draw a winner who cannot win twice
   * ```ts
   * const winner = await client.sets.spop<string>("raffle:tickets");
   * ```
   */
  async spop<T = unknown>(key: string, count?: number): Promise<T | (T | null)[] | null> {
    const response = await this.client.command("SPOP", key, ...(count == null ? [] : [count]));
    return Array.isArray(response)
      ? mapArray(response, "SPOP", (item) => decode<T>(this.client.codec, item))
      : decode<T>(this.client.codec, response);
  }

  /**
   * Returns the members of the first set that are in none of the others.
   *
   * The server loads all the sets to compare them, so this costs as much as they are large.
   *
   * @typeParam T - The type of the members. It is not checked at run time.
   * @param keys - At least one set. The first is the one to subtract from.
   * @returns The remaining members.
   * @throws `TypeError` when the array is empty.
   *
   * @example Find who has not read the notice
   * ```ts
   * const missing = await client.sets.sdiff<string>(["team:berlin", "read:notice-4"]);
   * ```
   */
  async sdiff<T = unknown>(keys: string[]): Promise<(T | null)[]> {
    requireNonEmpty(keys, "SDIFF", "key");
    return mapArray(
      await commandArgs(this.client, concatArgs(["SDIFF"], keys)),
      "SDIFF",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Returns the members that are in all of the sets.
   *
   * The server loads all the sets to compare them, so this costs as much as they are large. To
   * learn only how many there are, use {@link SetStore.sintercard}.
   *
   * @typeParam T - The type of the members. It is not checked at run time.
   * @param keys - At least one set.
   * @returns The shared members.
   * @throws `TypeError` when the array is empty.
   *
   * @example Find photos with both tags
   * ```ts
   * const photos = await client.sets.sinter<string>(["tag:beach", "tag:sunset"]);
   * ```
   */
  async sinter<T = unknown>(keys: string[]): Promise<(T | null)[]> {
    requireNonEmpty(keys, "SINTER", "key");
    return mapArray(
      await commandArgs(this.client, concatArgs(["SINTER"], keys)),
      "SINTER",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Returns the members that are in at least one of the sets, each once.
   *
   * @typeParam T - The type of the members. It is not checked at run time.
   * @param keys - At least one set.
   * @returns The combined members.
   * @throws `TypeError` when the array is empty.
   *
   * @example Collect the permissions of a user with two roles
   * ```ts
   * const permissions = await client.sets.sunion<string>([
   *   "role:editor:permissions", "role:reviewer:permissions"
   * ]);
   * ```
   */
  async sunion<T = unknown>(keys: string[]): Promise<(T | null)[]> {
    requireNonEmpty(keys, "SUNION", "key");
    return mapArray(
      await commandArgs(this.client, concatArgs(["SUNION"], keys)),
      "SUNION",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Writes the members of the first set that are in none of the others to a new set.
   *
   * All sets must live on one shard: give them the same hash tag, the part in braces.
   *
   * @param destination - The set to write. What it held is replaced.
   * @param keys - At least one set. The first is the one to subtract from.
   * @returns How many members were written.
   * @throws {@link FerricStoreError} when the sets are on different shards.
   *
   * @example Save who still has to read the notice
   * ```ts
   * await client.sets.sdiffstore("{notice-4}:missing", ["{notice-4}:team", "{notice-4}:read"]);
   * ```
   */
  async sdiffstore(destination: string, keys: string[]): Promise<number> {
    requireNonEmpty(keys, "SDIFFSTORE", "key");
    return number(await commandArgs(this.client, concatArgs(["SDIFFSTORE", destination], keys)));
  }

  /**
   * Writes the members that are in all of the sets to a new set.
   *
   * All sets must live on one shard: give them the same hash tag.
   *
   * @param destination - The set to write. What it held is replaced.
   * @param keys - At least one set.
   * @returns How many members were written.
   * @throws {@link FerricStoreError} when the sets are on different shards.
   *
   * @example Save the result of a filter for paging through it
   * ```ts
   * const found = await client.sets.sinterstore("{photos}:result-9", ["{photos}:beach", "{photos}:sunset"]);
   * await client.kv.expire("{photos}:result-9", 300);
   * ```
   */
  async sinterstore(destination: string, keys: string[]): Promise<number> {
    requireNonEmpty(keys, "SINTERSTORE", "key");
    return number(await commandArgs(this.client, concatArgs(["SINTERSTORE", destination], keys)));
  }

  /**
   * Writes the members that are in at least one of the sets to a new set.
   *
   * All sets must live on one shard: give them the same hash tag.
   *
   * @param destination - The set to write. What it held is replaced.
   * @param keys - At least one set.
   * @returns How many members were written.
   * @throws {@link FerricStoreError} when the sets are on different shards.
   *
   * @example Build the week's visitors from the days
   * ```ts
   * const days = ["mon", "tue", "wed"].map((day) => `{visitors}:${day}`);
   * const thisWeek = await client.sets.sunionstore("{visitors}:week", days);
   * ```
   */
  async sunionstore(destination: string, keys: string[]): Promise<number> {
    requireNonEmpty(keys, "SUNIONSTORE", "key");
    return number(await commandArgs(this.client, concatArgs(["SUNIONSTORE", destination], keys)));
  }

  /**
   * Counts the members that are in all of the sets, without sending them.
   *
   * @param keys - At least one set.
   * @param limit - Stop counting here. Left out: count all.
   * @returns The number of shared members, at most `limit`.
   * @throws `TypeError` when the array is empty.
   *
   * @example Ask whether two people have ten friends in common
   * ```ts
   * const enough = await client.sets.sintercard(["friends:ada", "friends:lin"], 10) >= 10;
   * ```
   */
  async sintercard(keys: string[], limit?: number): Promise<number> {
    requireNonEmpty(keys, "SINTERCARD", "key");
    return number(await commandArgs(this.client, concatArgs(
      ["SINTERCARD", keys.length],
      keys,
      limit == null ? [] : ["LIMIT", limit]
    )));
  }

  /**
   * Moves a member from one set to another as one atomic step, so it is always in exactly one of
   * them.
   *
   * Both sets must live on one shard: give them the same hash tag.
   *
   * @param source - The set to take from.
   * @param destination - The set to add to.
   * @param member - The member to move.
   * @returns `true` when moved, `false` when it was not in the source.
   * @throws {@link FerricStoreError} when the sets are on different shards.
   *
   * @example Put a machine into maintenance
   * ```ts
   * await client.sets.smove("{machines}:active", "{machines}:maintenance", "gpu-3");
   * ```
   */
  async smove(source: string, destination: string, member: unknown): Promise<boolean> {
    return binaryBooleanResponse(
      await this.client.command("SMOVE", source, destination, encode(this.client.codec, member))
    );
  }

  /**
   * Walks the members of a large set page by page.
   *
   * Start with cursor `"0"` and pass back the cursor you get until it is `"0"` again. Members added
   * or removed meanwhile can be missed or seen twice.
   *
   * @typeParam T - The type of the members. It is not checked at run time.
   * @param key - The set.
   * @param cursor - `"0"` to begin, then the cursor of the last page.
   * @param options - Filter by `match`; page size hint in `count`, 10 when left out.
   * @returns The next cursor and the members of this page.
   *
   * @example Send a notice to every subscriber
   * ```ts
   * let cursor = "0";
   * do {
   *   const [next, users] = await client.sets.sscan<string>("subscribers", cursor, { count: 500 });
   *   for (const user of users) await sendEmail(String(user), "New prices from April");
   *   cursor = next;
   * } while (cursor !== "0");
   * ```
   */
  async sscan<T = unknown>(
    key: string,
    cursor: string | number,
    options: CollectionScanOptions = {}
  ): Promise<SetScanResult<T>> {
    return decodeScanTuple(
      await this.client.command("SSCAN", key, cursor, ...scanOptions(options, "SSCAN")),
      (items) => mapArray(items, "SSCAN", (item) => decode<T>(this.client.codec, item))
    );
  }
}
