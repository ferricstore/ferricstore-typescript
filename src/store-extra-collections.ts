import { integerReply, okResponse, type CommandArgument } from "./internal.js";
import {
  decodeScanTuple,
  decodeSortedSetMembers,
  decodeStreamEntries,
  decodeStreamReads
} from "./store-decoders.js";
import {
  appendXReadStreams,
  arrayOrRest,
  commandArgs,
  concatArgs,
  decode,
  encode,
  encodedArgs,
  keyValueArgs,
  mapArray,
  mapArrayResponse,
  number,
  ownOption,
  rangeScoreOptions,
  requireNonEmpty,
  scanOptions,
  string,
  zaddOptions
} from "./store-utilities.js";
import type {
  IntegerReply,
  RangeLimit,
  CollectionScanOptions,
  SortedSetScanResult,
  StoreCommandClient,
  XReadStream,
  ZAddMember,
  ZAddOptions
} from "./store.js";

/**
 * Members ordered by a number: rankings, prices, due times. Reach it as `client.zset`.
 *
 * A member is there once, with one score; members with the same score are ordered by name. Scores
 * come back as text so that no digit is lost.
 *
 * For a range the server reads and sorts the whole set, so keep one set below a few hundred
 * thousand members.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example A leaderboard
 * ```ts
 * await client.zset.zadd("highscores", [{ member: "ada", score: 4_250 }, { member: "lin", score: 3_900 }]);
 * const topTen = await client.zset.zrevrange("highscores", 0, 9, { withScores: true });
 * ```
 */
export class SortedSetStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.zset`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Adds members with a score, or changes the score of members that are there.
   *
   * @param key - The sorted set. It is created when it does not exist.
   * @param members - At least one member with its score.
   * @param options - Add only, change only, or raise and lower only; see {@link ZAddOptions}.
   * @returns How many members are new; with `ch`, new and changed ones.
   * @throws `TypeError` when the array is empty or the options contradict each other.
   *
   * @example Plan reminders by the time they are due
   * ```ts
   * await client.zset.zadd("reminders", [{ member: "invoice-88", score: Date.now() + 86_400_000 }]);
   * ```
   */
  async zadd(key: string, members: ZAddMember[], options: ZAddOptions = {}): Promise<number> {
    requireNonEmpty(members, "ZADD", "member");
    const args: CommandArgument[] = ["ZADD", key, ...zaddOptions(options)];
    for (let index = 0; index < members.length; index += 1) {
      if (!Object.hasOwn(members, index)) throw new TypeError("ZADD members must be dense");
      const member = members[index];
      if (member == null) throw new TypeError("ZADD members must contain member objects");
      if (!Object.hasOwn(member, "score") || !Object.hasOwn(member, "member")) {
        throw new TypeError("ZADD members require own score and member fields");
      }
      args.push(member.score, encode(this.client.codec, member.member));
    }
    return number(await commandArgs(this.client, args));
  }

  /**
   * Reads the score of a member.
   *
   * @param key - The sorted set.
   * @param member - The member.
   * @returns The score as text, or `null` when it is not in the set.
   *
   * @example Show a player's points
   * ```ts
   * const points = Number(await client.zset.zscore("highscores", "ada") ?? 0);
   * ```
   */
  async zscore(key: string, member: unknown): Promise<string | null> {
    const response = await this.client.command("ZSCORE", key, encode(this.client.codec, member));
    return response == null ? null : string(response);
  }

  /**
   * Tells the place of a member, counted from the lowest score.
   *
   * @param key - The sorted set.
   * @param member - The member.
   * @returns The place, 0 for the lowest score, or `null` when it is not in the set.
   *
   * @example How many offers are cheaper than this one
   * ```ts
   * const cheaper = await client.zset.zrank("offers-by-price", "offer-31");
   * ```
   */
  async zrank(key: string, member: unknown): Promise<number | null> {
    const response = await this.client.command("ZRANK", key, encode(this.client.codec, member));
    return response == null ? null : number(response);
  }

  /**
   * Tells the place of a member, counted from the highest score.
   *
   * @param key - The sorted set.
   * @param member - The member.
   * @returns The place, 0 for the highest score, or `null` when it is not in the set.
   *
   * @example Show a player's rank
   * ```ts
   * const place = await client.zset.zrevrank("highscores", "lin");
   * if (place != null) console.log(`You are number ${place + 1}`);
   * ```
   */
  async zrevrank(key: string, member: unknown): Promise<number | null> {
    const response = await this.client.command("ZREVRANK", key, encode(this.client.codec, member));
    return response == null ? null : number(response);
  }

  /**
   * Reads members by their place, lowest score first.
   *
   * @param key - The sorted set.
   * @param start - First place, counted from 0. Negative counts from the end.
   * @param stop - Last place, included. `-1` is the last one.
   * @param options - `withScores` adds the score after each member. Default: false.
   * @returns The members; with `withScores`, a flat list of member, score, member, score.
   *
   * @example The three cheapest offers
   * ```ts
   * const cheapest = await client.zset.zrange("offers-by-price", 0, 2);
   * ```
   */
  async zrange(key: string, start: number, stop: number, options: { withScores?: boolean } = {}): Promise<unknown[]> {
    const withScores = ownOption(options, "withScores") === true;
    return decodeSortedSetMembers(
      this.client.codec,
      await this.client.command("ZRANGE", key, start, stop, ...(withScores ? ["WITHSCORES"] : [])),
      withScores
    );
  }

  /**
   * Reads members by their place, highest score first.
   *
   * @param key - The sorted set.
   * @param start - First place, counted from 0 at the highest score.
   * @param stop - Last place, included. `-1` is the lowest score.
   * @param options - `withScores` adds the score after each member. Default: false.
   * @returns The members; with `withScores`, a flat list of member, score, member, score.
   *
   * @example The top ten
   * ```ts
   * const topTen = await client.zset.zrevrange("highscores", 0, 9, { withScores: true });
   * ```
   */
  async zrevrange(key: string, start: number, stop: number, options: { withScores?: boolean } = {}): Promise<unknown[]> {
    const withScores = ownOption(options, "withScores") === true;
    return decodeSortedSetMembers(
      this.client.codec,
      await this.client.command("ZREVRANGE", key, start, stop, ...(withScores ? ["WITHSCORES"] : [])),
      withScores
    );
  }

  /**
   * Counts the members of a sorted set.
   *
   * @param key - The sorted set.
   * @returns The number of members; 0 when the set does not exist.
   *
   * @example
   * ```ts
   * const players = await client.zset.zcard("highscores");
   * ```
   */
  async zcard(key: string): Promise<number> {
    return number(await this.client.command("ZCARD", key));
  }

  /**
   * Removes members from a sorted set.
   *
   * @param key - The sorted set.
   * @param member - The first member to remove.
   * @param members - More members.
   * @returns How many of them were in the set.
   *
   * @example Cancel a reminder
   * ```ts
   * await client.zset.zrem("reminders", "invoice-88");
   * ```
   */
  zrem(key: string, member: unknown, ...members: unknown[]): Promise<number>;
  zrem(key: string, ...members: unknown[]): Promise<number> {
    return this.zremMany(key, members);
  }

  /**
   * Removes the members of an array from a sorted set.
   *
   * @param key - The sorted set.
   * @param members - At least one member.
   * @returns How many of them were in the set.
   * @throws `TypeError` when the array is empty.
   *
   * @example Drop offers that ended
   * ```ts
   * await client.zset.zremMany("offers-by-price", ["offer-31", "offer-32"]);
   * ```
   */
  async zremMany(key: string, members: readonly unknown[]): Promise<number> {
    return number(await commandArgs(this.client, encodedArgs(["ZREM", key], this.client.codec, members)));
  }

  /**
   * Adds to the score of a member and returns the new score. No update is lost when many callers
   * add at once.
   *
   * @param key - The sorted set. It is created when it does not exist.
   * @param increment - How much to add; negative subtracts.
   * @param member - The member. It starts at 0 when it is new.
   * @returns The new score as text.
   *
   * @example Give a player points
   * ```ts
   * const total = Number(await client.zset.zincrby("highscores", 150, "ada"));
   * ```
   */
  async zincrby(key: string, increment: number, member: unknown): Promise<string> {
    return string(await this.client.command("ZINCRBY", key, increment, encode(this.client.codec, member)));
  }

  /**
   * Counts the members with a score in a range, without sending them.
   *
   * @param key - The sorted set.
   * @param min - The lowest score, included. `"-inf"` for no limit; a `(` in front, as in `"(100"`,
   *   leaves the value itself out.
   * @param max - The highest score, included. `"+inf"` for no limit; `(` works here too.
   * @returns The number of members in the range.
   *
   * @example Count reminders that are due
   * ```ts
   * const due = await client.zset.zcount("reminders", "-inf", Date.now());
   * ```
   */
  async zcount(key: string, min: string | number, max: string | number): Promise<number> {
    return number(await this.client.command("ZCOUNT", key, min, max));
  }

  /**
   * Takes the members with the lowest scores out of the set.
   *
   * @param key - The sorted set.
   * @param count - Take up to this many. Left out: one.
   * @returns A flat list of member, score, member, score; empty when the set does not exist.
   *
   * @example Take the next job by priority
   * ```ts
   * const [job, priority] = await client.zset.zpopmin("jobs-by-priority");
   * ```
   */
  async zpopmin(key: string, count?: number): Promise<unknown[]> {
    return decodeSortedSetMembers(this.client.codec, await this.client.command("ZPOPMIN", key, ...(count == null ? [] : [count])), true);
  }

  /**
   * Takes the members with the highest scores out of the set.
   *
   * @param key - The sorted set.
   * @param count - Take up to this many. Left out: one.
   * @returns A flat list of member, score, member, score; empty when the set does not exist.
   *
   * @example Accept the highest bid
   * ```ts
   * const [bidder, amount] = await client.zset.zpopmax("bids:painting-7");
   * ```
   */
  async zpopmax(key: string, count?: number): Promise<unknown[]> {
    return decodeSortedSetMembers(this.client.codec, await this.client.command("ZPOPMAX", key, ...(count == null ? [] : [count])), true);
  }

  /**
   * Picks one random member and leaves it in the set.
   *
   * @typeParam T - The type of the member. It is not checked at run time.
   * @param key - The sorted set.
   * @returns The member, or `null` when the set does not exist.
   *
   * @example
   * ```ts
   * const player = await client.zset.zrandmember<string>("highscores");
   * ```
   */
  zrandmember<T = unknown>(key: string): Promise<T | null>;
  /**
   * Picks several random members and leaves them in the set.
   *
   * @typeParam T - The type of the members. It is not checked at run time.
   * @param key - The sorted set.
   * @param count - How many. A positive number never repeats a member; a negative one may.
   * @param withScores - Left out or `false`: members only.
   * @returns The members; empty when the set does not exist.
   *
   * @example Invite three players to a survey
   * ```ts
   * const invited = await client.zset.zrandmember<string>("highscores", 3);
   * ```
   */
  zrandmember<T = unknown>(key: string, count: number, withScores?: false): Promise<(T | null)[]>;
  /**
   * Picks several random members with their scores.
   *
   * @param key - The sorted set.
   * @param count - How many. A positive number never repeats a member; a negative one may.
   * @param withScores - `true` to add the score after each member.
   * @returns A flat list of member, score, member, score.
   *
   * @example
   * ```ts
   * const sample = await client.zset.zrandmember("highscores", 3, true);
   * ```
   */
  zrandmember(key: string, count: number, withScores: boolean): Promise<unknown[]>;
  async zrandmember(key: string, count?: number, withScores = false): Promise<unknown> {
    if (withScores && count == null) throw new TypeError("ZRANDMEMBER WITHSCORES requires a count");
    const args: CommandArgument[] = ["ZRANDMEMBER", key];
    if (count != null) args.push(count);
    if (withScores) args.push("WITHSCORES");
    const response = await commandArgs(this.client, args);
    if (count == null) return decode(this.client.codec, response);
    if (withScores) return decodeSortedSetMembers(this.client.codec, response, true);
    return mapArray(response, "ZRANDMEMBER", (item) => decode(this.client.codec, item));
  }

  /**
   * Reads the scores of several members in one call.
   *
   * @param key - The sorted set.
   * @param members - At least one member.
   * @returns One score per member, as text and in the same order, with `null` for a member that is
   *   not in the set.
   * @throws `TypeError` when the array is empty.
   *
   * @example Compare two players
   * ```ts
   * const [ada, lin] = await client.zset.zmscore("highscores", ["ada", "lin"]);
   * ```
   */
  async zmscore(key: string, members: unknown[]): Promise<(string | null)[]> {
    const memberCount = members.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedArgs(["ZMSCORE", key], this.client.codec, members)),
      memberCount,
      "ZMSCORE",
      (score) => score == null ? null : string(score)
    );
  }

  /**
   * Reads the members with a score in a range, lowest first.
   *
   * @param key - The sorted set.
   * @param min - The lowest score, included. `"-inf"` for no limit; `"(100"` leaves 100 itself out.
   * @param max - The highest score, included. `"+inf"` for no limit; `(` works here too.
   * @param options - `withScores` adds the score after each member; `limit` returns one page.
   * @returns The members; with `withScores`, a flat list of member, score, member, score.
   *
   * @example Send the reminders that are due
   * ```ts
   * const due = await client.zset.zrangebyscore("reminders", "-inf", Date.now(), {
   *   limit: { count: 100, offset: 0 }
   * });
   * ```
   */
  async zrangebyscore(
    key: string,
    min: string | number,
    max: string | number,
    options: { withScores?: boolean; limit?: RangeLimit } = {}
  ): Promise<unknown[]> {
    const withScores = ownOption(options, "withScores") === true;
    return decodeSortedSetMembers(
      this.client.codec,
      await this.client.command("ZRANGEBYSCORE", key, min, max, ...rangeScoreOptions(options, withScores)),
      withScores
    );
  }

  /**
   * Reads the members with a score in a range, highest first. Note that the highest bound comes
   * first here.
   *
   * @param key - The sorted set.
   * @param max - The highest score, included. `"+inf"` for no limit; `"(100"` leaves 100 itself
   *   out.
   * @param min - The lowest score, included. `"-inf"` for no limit.
   * @param options - `withScores` adds the score after each member; `limit` returns one page.
   * @returns The members; with `withScores`, a flat list of member, score, member, score.
   *
   * @example The most expensive offers below 500
   * ```ts
   * const offers = await client.zset.zrevrangebyscore("offers-by-price", "(500", 0, {
   *   limit: { count: 10, offset: 0 }
   * });
   * ```
   */
  async zrevrangebyscore(
    key: string,
    max: string | number,
    min: string | number,
    options: { withScores?: boolean; limit?: RangeLimit } = {}
  ): Promise<unknown[]> {
    const withScores = ownOption(options, "withScores") === true;
    return decodeSortedSetMembers(
      this.client.codec,
      await this.client.command("ZREVRANGEBYSCORE", key, max, min, ...rangeScoreOptions(options, withScores)),
      withScores
    );
  }

  /**
   * Walks a large sorted set page by page, in no useful order.
   *
   * Start with cursor `"0"` and pass back the cursor you get until it is `"0"` again. Members added
   * or removed meanwhile can be missed or seen twice.
   *
   * @typeParam T - The type of the members. It is not checked at run time.
   * @param key - The sorted set.
   * @param cursor - `"0"` to begin, then the cursor of the last page.
   * @param options - Filter by `match`; page size hint in `count`, 10 when left out.
   * @returns The next cursor and a flat list of member, score, member, score.
   *
   * @example Find the players of one club
   * ```ts
   * const [cursor, entries] = await client.zset.zscan("highscores", "0", { match: "*club-7*" });
   * ```
   */
  async zscan<T = unknown>(
    key: string,
    cursor: string | number,
    options: CollectionScanOptions = {}
  ): Promise<SortedSetScanResult<T>> {
    return decodeScanTuple(
      await this.client.command("ZSCAN", key, cursor, ...scanOptions(options, "ZSCAN")),
      (items) => decodeSortedSetMembers<T>(this.client.codec, items, true)
    );
  }
}

/**
 * Append-only logs that keep their entries: order events, audit trails, sensor readings. Reach it
 * as `client.stream`.
 *
 * Unlike Pub/Sub, a reader that was offline can continue where it stopped. A consumer group shares
 * the entries among several readers and remembers which ones are not acknowledged.
 *
 * Use Flows ({@link QueueClient}) instead when an entry is a job that needs retries, a lease or a
 * history.
 *
 * Field values go through the client's codec. Entry IDs look like `1767225600000-0`: a time in
 * milliseconds and a counter.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Record what happens to orders and read it back
 * ```ts
 * await client.stream.xadd("events:orders", "*", { order: "1001", type: "paid" });
 * const firstTen = await client.stream.xrange("events:orders", "-", "+", 10);
 * ```
 */
export class StreamStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.stream`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Adds an entry at the end of a stream.
   *
   * @param key - The stream. It is created when it does not exist.
   * @param id - `"*"` lets the server choose the next ID, which is what you nearly always want. An
   *   ID of your own must be higher than the last one.
   * @param fields - Fields and values, as an object or as pairs. At least one.
   * @returns The ID of the entry as the server sent it, usually a `Buffer`. Use `String(id)`.
   * @throws {@link FerricStoreError} when your own ID is not higher than the last one.
   *
   * @example Log a refund
   * ```ts
   * const id = await client.stream.xadd("events:orders", "*", { order: "1001", type: "refunded" });
   * console.log(String(id));
   * ```
   */
  async xadd(key: string, id: string, fields: Record<string, unknown> | [string, unknown][]): Promise<unknown> {
    return await commandArgs(this.client, keyValueArgs(["XADD", key, id], this.client.codec, fields));
  }

  /**
   * Counts the entries of a stream.
   *
   * @param key - The stream.
   * @returns The number of entries; 0 when the stream does not exist.
   *
   * @example
   * ```ts
   * const events = await client.stream.xlen("events:orders");
   * ```
   */
  async xlen(key: string): Promise<number> {
    return number(await this.client.command("XLEN", key));
  }

  /**
   * Reads entries between two IDs, oldest first.
   *
   * @param key - The stream.
   * @param start - First ID, included. `"-"`, the default, is the beginning. A time in milliseconds
   *   works too.
   * @param end - Last ID, included. `"+"`, the default, is the end.
   * @param count - Return at most this many. Left out: all of them.
   * @returns One `[id, [field, value, …]]` per entry; empty when there are none.
   *
   * @example Read the events of the last hour
   * ```ts
   * const lastHour = await client.stream.xrange("events:orders", String(Date.now() - 3_600_000));
   * ```
   */
  async xrange(key: string, start = "-", end = "+", count?: number): Promise<unknown[]> {
    return decodeStreamEntries(this.client.codec, await this.client.command("XRANGE", key, start, end, ...(count == null ? [] : ["COUNT", count])));
  }

  /**
   * Reads entries between two IDs, newest first. Note that the end comes first here.
   *
   * @param key - The stream.
   * @param end - Newest ID, included. `"+"`, the default, is the end.
   * @param start - Oldest ID, included. `"-"`, the default, is the beginning.
   * @param count - Return at most this many. Left out: all of them.
   * @returns One `[id, [field, value, …]]` per entry; empty when there are none.
   *
   * @example Show the latest event
   * ```ts
   * const [latest] = await client.stream.xrevrange("events:orders", "+", "-", 1);
   * ```
   */
  async xrevrange(key: string, end = "+", start = "-", count?: number): Promise<unknown[]> {
    return decodeStreamEntries(this.client.codec, await this.client.command("XREVRANGE", key, end, start, ...(count == null ? [] : ["COUNT", count])));
  }

  /**
   * Reads what came after a given ID in one or more streams, and can wait for it.
   *
   * Every reader gets every entry. To share entries among workers use
   * {@link StreamStore.xreadgroup}.
   *
   * @param streams - At least one stream, each with the last ID you have seen.
   * @param options - `count` limits the entries per stream. `blockMs` waits this many milliseconds
   *   for new ones; 0 waits without end. The connection is busy meanwhile, so give a waiting loop
   *   its own client. Left out: return at once.
   * @returns One `[key, entries]` per stream that has entries. Without new ones: an empty list, or
   *   `null` after waiting in vain.
   *
   * @example Follow a stream from now on
   * ```ts
   * const news = await client.stream.xread([{ id: "$", key: "events:orders" }], { blockMs: 5_000 });
   * ```
   */
  async xread(streams: XReadStream[], options: { count?: number; blockMs?: number } = {}): Promise<unknown> {
    const args: CommandArgument[] = ["XREAD"];
    const count = ownOption(options, "count");
    const blockMs = ownOption(options, "blockMs");
    if (count != null) args.push("COUNT", count);
    if (blockMs != null) args.push("BLOCK", blockMs);
    appendXReadStreams(args, streams);
    return decodeStreamReads(this.client.codec, await commandArgs(this.client, args));
  }

  /**
   * Removes the oldest entries, by number or by age.
   *
   * @param key - The stream.
   * @param strategy - `"MAXLEN"` keeps the newest `threshold` entries; `"MINID"` removes entries
   *   with an ID below it.
   * @param threshold - The number to keep, or the lowest ID to keep.
   * @param approximate - Accepted for other servers; FerricStore always trims exactly.
   * @returns How many entries were removed.
   *
   * @example Keep thirty days of events
   * ```ts
   * await client.stream.xtrim("events:orders", "MINID", Date.now() - 30 * 86_400_000);
   * ```
   */
  async xtrim(key: string, strategy: "MAXLEN" | "MINID", threshold: string | number, approximate = false): Promise<number> {
    return number(await this.client.command("XTRIM", key, strategy, ...(approximate ? ["~"] : []), threshold));
  }

  /**
   * Removes the entries with the IDs of an array.
   *
   * @param key - The stream.
   * @param ids - At least one entry ID.
   * @returns How many entries were removed.
   * @throws `TypeError` when the array is empty.
   *
   * @example Erase the events of one customer
   * ```ts
   * await client.stream.xdel("events:orders", idsOfCustomer);
   * ```
   */
  xdel(key: string, ids: readonly string[]): Promise<number>;
  /**
   * Removes the entries you name.
   *
   * @param key - The stream.
   * @param id - The first entry ID.
   * @param ids - More entry IDs.
   * @returns How many entries were removed.
   *
   * @example Remove an entry written by mistake
   * ```ts
   * await client.stream.xdel("events:orders", "1767225600000-0");
   * ```
   */
  xdel(key: string, id: string, ...ids: string[]): Promise<number>;
  async xdel(key: string, ...idsOrArray: (string | readonly string[])[]): Promise<number> {
    const ids = requireNonEmpty(arrayOrRest<string>(idsOrArray), "XDEL", "id");
    return number(await commandArgs(this.client, concatArgs(["XDEL", key], ids)));
  }

  /**
   * Describes a stream: its length, first and last entry, last ID and number of consumer groups.
   *
   * @param key - The stream.
   * @returns An object with `length`, `groups`, `first-entry`, `last-entry` and
   *   `last-generated-id`. Text and values in it are raw bytes, not decoded.
   * @throws {@link FerricStoreError} when the stream does not exist.
   *
   * @example Check that a stream is being read
   * ```ts
   * const info = await client.stream.xinfoStream("events:orders") as { groups: number; length: number };
   * ```
   */
  async xinfoStream(key: string): Promise<unknown> {
    return await this.client.command("XINFO", "STREAM", key);
  }

  /**
   * Creates a consumer group, so that several workers share the entries of a stream.
   *
   * @param key - The stream.
   * @param group - A name for the group.
   * @param id - Where the group starts: `"0"` with all existing entries, `"$"` with new ones only.
   * @param mkstream - Create the stream when it does not exist. Default: false.
   * @returns `true` when created.
   * @throws {@link FerricStoreError} when the group exists already (the message begins with
   *   `BUSYGROUP`), or the stream does not and `mkstream` is false. An existing group is usually
   *   fine: catch it and go on.
   *
   * @example Create the group when the service starts
   * ```ts
   * try {
   *   await client.stream.xgroupCreate("events:orders", "invoicing", "0", true);
   * } catch (error) {
   *   if (!String(error).includes("BUSYGROUP")) throw error; // it was created earlier
   * }
   * ```
   */
  async xgroupCreate(key: string, group: string, id: string, mkstream = false): Promise<boolean> {
    return okResponse(await this.client.command("XGROUP", "CREATE", key, group, id, ...(mkstream ? ["MKSTREAM"] : [])));
  }

  /**
   * Reads entries for one worker of a consumer group. Each entry goes to one worker only.
   *
   * An entry stays pending until {@link StreamStore.xack}. After a crash, the same consumer reads
   * its pending entries again with ID `"0"`.
   *
   * @param group - The consumer group.
   * @param consumer - The name of this worker, unique in the group and the same after a restart.
   * @param streams - At least one stream. ID `">"` asks for entries nobody received yet, `"0"` for
   *   this consumer's pending ones.
   * @param options - `count` limits the entries per stream. `blockMs` waits this many milliseconds
   *   for new ones. `noack` counts entries as acknowledged at once.
   * @returns One `[key, entries]` per stream that has entries. Without new ones: an empty list, or
   *   `null` after waiting in vain.
   *
   * @example Write invoices, two workers side by side
   * ```ts
   * const batch = await client.stream.xreadgroup("invoicing", "worker-1", [{ id: ">", key: "events:orders" }], {
   *   blockMs: 5_000,
   *   count: 10
   * });
   * ```
   */
  async xreadgroup(group: string, consumer: string, streams: XReadStream[], options: { count?: number; blockMs?: number; noack?: boolean } = {}): Promise<unknown> {
    const args: CommandArgument[] = ["XREADGROUP", "GROUP", group, consumer];
    const count = ownOption(options, "count");
    const blockMs = ownOption(options, "blockMs");
    const noack = ownOption(options, "noack");
    if (count != null) args.push("COUNT", count);
    if (blockMs != null) args.push("BLOCK", blockMs);
    if (noack === true) args.push("NOACK");
    appendXReadStreams(args, streams);
    return decodeStreamReads(this.client.codec, await commandArgs(this.client, args));
  }

  /**
   * Marks the entries of an array as done for a consumer group.
   *
   * @param key - The stream.
   * @param group - The consumer group.
   * @param ids - At least one entry ID.
   * @returns How many entries were pending and now are not.
   * @throws `TypeError` when the array is empty.
   *
   * @example Acknowledge a batch after saving it
   * ```ts
   * await client.stream.xack("events:orders", "invoicing", processedIds);
   * ```
   */
  xack(key: string, group: string, ids: readonly string[]): Promise<number>;
  /**
   * Marks the entries you name as done for a consumer group, so they are not given out again.
   *
   * Call it after the work is finished, not before.
   *
   * @param key - The stream.
   * @param group - The consumer group.
   * @param id - The first entry ID.
   * @param ids - More entry IDs.
   * @returns How many entries were pending and now are not.
   *
   * @example
   * ```ts
   * await client.stream.xack("events:orders", "invoicing", "1767225600000-0");
   * ```
   */
  xack(key: string, group: string, id: string, ...ids: string[]): Promise<number>;
  async xack(key: string, group: string, ...idsOrArray: (string | readonly string[])[]): Promise<number> {
    const ids = requireNonEmpty(arrayOrRest<string>(idsOrArray), "XACK", "id");
    return number(await commandArgs(this.client, concatArgs(["XACK", key, group], ids)));
  }
}

/**
 * Millions of yes/no flags in very little memory, one bit each. Reach it as `client.bitmap`.
 *
 * Good for flags numbered from 0, such as "user number 4 712 was active today": ten million users
 * take 1.2 MB. For names instead of numbers use {@link SetStore} or {@link BloomFilterStore}.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Count active users per day
 * ```ts
 * await client.bitmap.setbit("{active}:2026-03-01", 4_712, 1);
 * const activeToday = await client.bitmap.bitcount("{active}:2026-03-01");
 * ```
 */
export class BitmapStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.bitmap`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Sets one flag to 0 or 1.
   *
   * The value grows to hold the highest position, so one very large number takes memory for all
   * numbers below it.
   *
   * @param key - The bitmap. It is created when it does not exist.
   * @param offset - The position, counted from 0.
   * @param value - 1 for yes, 0 for no.
   * @returns What the flag was before, 0 or 1.
   *
   * @example Note that a user logged in, and learn whether it is the first time today
   * ```ts
   * const firstToday = await client.bitmap.setbit("{active}:2026-03-01", 4_712, 1) === 0;
   * ```
   */
  async setbit(key: string, offset: number, value: 0 | 1): Promise<number> {
    return number(await this.client.command("SETBIT", key, offset, value));
  }

  /**
   * Reads one flag.
   *
   * @param key - The bitmap.
   * @param offset - The position, counted from 0.
   * @returns 0 or 1; 0 when the flag was never set or the bitmap does not exist.
   *
   * @example Was this user active?
   * ```ts
   * const active = await client.bitmap.getbit("{active}:2026-03-01", 4_712) === 1;
   * ```
   */
  async getbit(key: string, offset: number): Promise<number> {
    return number(await this.client.command("GETBIT", key, offset));
  }

  /**
   * Counts the flags that are 1.
   *
   * @param key - The bitmap.
   * @returns The number of set flags; 0 when the bitmap does not exist.
   *
   * @example
   * ```ts
   * const activeToday = await client.bitmap.bitcount("{active}:2026-03-01");
   * ```
   */
  bitcount(key: string): Promise<number>;
  /**
   * Counts the flags that are 1 in a part of the bitmap.
   *
   * @param key - The bitmap.
   * @param start - First position, counted in `unit`. Negative counts from the end.
   * @param end - Last position, included.
   * @param unit - `"BYTE"` counts positions in groups of eight flags, `"BIT"` in single flags. Left
   *   out: bytes.
   * @returns The number of set flags in the range.
   *
   * @example Count active users among the first thousand accounts
   * ```ts
   * const early = await client.bitmap.bitcount("{active}:2026-03-01", 0, 999, "BIT");
   * ```
   */
  bitcount(key: string, start: number, end: number, unit?: "BYTE" | "BIT"): Promise<number>;
  async bitcount(key: string, start?: number, end?: number, unit?: "BYTE" | "BIT"): Promise<number> {
    if (start == null) {
      if (unit != null) throw new TypeError("BITCOUNT unit requires start and end");
      if (end != null) throw new TypeError("BITCOUNT end requires start");
      return number(await this.client.command("BITCOUNT", key));
    }
    if (end == null) {
      if (unit != null) throw new TypeError("BITCOUNT unit requires start and end");
      throw new TypeError("BITCOUNT start requires end");
    }
    return number(await this.client.command("BITCOUNT", key, start, end, ...(unit == null ? [] : [unit])));
  }

  /**
   * Finds the first flag with a given value.
   *
   * @param key - The bitmap.
   * @param bit - 1 to find the first yes, 0 to find the first no.
   * @returns The position, or -1 when there is none. For a bitmap that does not exist: 0 when
   *   looking for 0, -1 when looking for 1.
   *
   * @example Find a free seat
   * ```ts
   * const seat = await client.bitmap.bitpos("seats:flight-tp1012", 0);
   * ```
   */
  bitpos(key: string, bit: 0 | 1): Promise<number>;
  /**
   * Finds the first flag with a given value from a byte on.
   *
   * @param key - The bitmap.
   * @param bit - 1 or 0.
   * @param start - First byte to look at, counted from 0. One byte is eight flags.
   * @returns The position counted from the start of the bitmap, or -1 when there is none.
   *
   * @example Find a free seat behind row 10, with eight seats per row
   * ```ts
   * const seat = await client.bitmap.bitpos("seats:flight-tp1012", 0, 10);
   * ```
   */
  // Kept separate so callers cannot supply positional holes through optional parameters.
  // eslint-disable-next-line @typescript-eslint/unified-signatures
  bitpos(key: string, bit: 0 | 1, start: number): Promise<number>;
  /**
   * Finds the first flag with a given value in a part of the bitmap.
   *
   * @param key - The bitmap.
   * @param bit - 1 or 0.
   * @param start - First position to look at, counted in `unit`.
   * @param end - Last position, included.
   * @param unit - `"BYTE"` counts in groups of eight flags, `"BIT"` in single flags. Left out:
   *   bytes.
   * @returns The position counted from the start of the bitmap, or -1 when there is none.
   *
   * @example Find a free business seat, which are numbers 0 to 31
   * ```ts
   * const seat = await client.bitmap.bitpos("seats:flight-tp1012", 0, 0, 31, "BIT");
   * ```
   */
  // eslint-disable-next-line @typescript-eslint/unified-signatures
  bitpos(key: string, bit: 0 | 1, start: number, end: number, unit?: "BYTE" | "BIT"): Promise<number>;
  async bitpos(key: string, bit: 0 | 1, start?: number, end?: number, unit?: "BYTE" | "BIT"): Promise<number> {
    if (start == null) {
      if (unit != null) throw new TypeError("BITPOS unit requires start and end");
      if (end != null) throw new TypeError("BITPOS end requires start");
      return number(await this.client.command("BITPOS", key, bit));
    }
    if (end == null) {
      if (unit != null) throw new TypeError("BITPOS unit requires start and end");
      return number(await this.client.command("BITPOS", key, bit, start));
    }
    return number(await this.client.command("BITPOS", key, bit, start, end, ...(unit == null ? [] : [unit])));
  }

  /**
   * Combines the bitmaps of an array flag by flag and saves the result.
   *
   * All bitmaps must live on one shard: give them the same hash tag, the part in braces.
   *
   * @param operation - `"AND"` for flags set in all, `"OR"` in at least one, `"XOR"` in an odd
   *   number, `"NOT"` to turn one bitmap around.
   * @param destination - The bitmap to write. What it held is replaced.
   * @param keys - At least one bitmap; exactly one for `"NOT"`.
   * @returns The size of the result in bytes.
   * @throws `TypeError` when the number of bitmaps does not fit the operation.
   *
   * @example Who was active on every day of the week?
   * ```ts
   * await client.bitmap.bitop("AND", "{active}:every-day", ["{active}:mon", "{active}:tue"]);
   * const loyal = await client.bitmap.bitcount("{active}:every-day");
   * ```
   */
  bitop(operation: "AND" | "OR" | "XOR" | "NOT", destination: string, keys: readonly string[]): Promise<number>;
  /**
   * Combines the bitmaps you name flag by flag and saves the result.
   *
   * All bitmaps must live on one shard: give them the same hash tag.
   *
   * @param operation - `"AND"` for flags set in all, `"OR"` in at least one, `"XOR"` in an odd
   *   number, `"NOT"` to turn one bitmap around.
   * @param destination - The bitmap to write. What it held is replaced.
   * @param keys - At least one bitmap; exactly one for `"NOT"`.
   * @returns The size of the result in bytes.
   * @throws `TypeError` when the number of bitmaps does not fit the operation.
   *
   * @example Who was active this weekend?
   * ```ts
   * await client.bitmap.bitop("OR", "{active}:weekend", "{active}:sat", "{active}:sun");
   * ```
   */
  bitop(operation: "AND" | "OR" | "XOR" | "NOT", destination: string, ...keys: string[]): Promise<number>;
  async bitop(operation: "AND" | "OR" | "XOR" | "NOT", destination: string, ...keysOrArray: (string | readonly string[])[]): Promise<number> {
    const keys = arrayOrRest<string>(keysOrArray);
    if (keys.length === 0) throw new TypeError("BITOP requires at least one source key");
    if (operation === "NOT" && keys.length !== 1) {
      throw new TypeError("BITOP NOT requires exactly one source key");
    }
    return number(await commandArgs(this.client, concatArgs(
      ["BITOP", operation, destination],
      keys
    )));
  }
}

/**
 * Counts different things without storing them: visitors, search words, devices. Reach it as
 * `client.hyperloglog`.
 *
 * A counter takes 16 KB whether it saw a thousand or a billion values. The count is an estimate,
 * typically within 1 %, and you cannot ask who was counted. Use {@link SetStore} when you need
 * exact numbers or the members.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Count different visitors of a page
 * ```ts
 * await client.hyperloglog.pfadd("visitors:home", "user-42", "user-7", "user-42");
 * const visitors = await client.hyperloglog.pfcount("visitors:home"); // 2
 * ```
 */
export class HyperLogLogStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.hyperloglog`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Shows values to the counter.
   *
   * @param key - The counter. It is created when it does not exist.
   * @param elements - The values. Without any, an empty counter is created.
   * @returns 1 when the estimate may have changed, 0 when it did not.
   *
   * @example
   * ```ts
   * await client.hyperloglog.pfadd("search-words:2026-03", "running shoes");
   * ```
   */
  pfadd(key: string, ...elements: unknown[]): Promise<number> {
    return this.pfaddMany(key, elements);
  }

  /**
   * Shows every value of an array to the counter.
   *
   * @param key - The counter. It is created when it does not exist.
   * @param elements - The values. An empty array creates an empty counter.
   * @returns 1 when the estimate may have changed, 0 when it did not.
   *
   * @example Count the devices of a log file
   * ```ts
   * await client.hyperloglog.pfaddMany("devices:2026-03-01", deviceIds);
   * ```
   */
  async pfaddMany(key: string, elements: readonly unknown[]): Promise<number> {
    return number(await commandArgs(this.client, encodedArgs(["PFADD", key], this.client.codec, elements, true)));
  }

  /**
   * Estimates how many different values the counters of an array saw together.
   *
   * @param keys - At least one counter. A value seen by several is counted once.
   * @returns The estimate; 0 when no counter exists.
   * @throws `TypeError` when the array is empty.
   *
   * @example Visitors of the whole site
   * ```ts
   * const visitors = await client.hyperloglog.pfcount(["visitors:home", "visitors:shop"]);
   * ```
   */
  pfcount(keys: readonly string[]): Promise<IntegerReply>;
  /**
   * Estimates how many different values one counter, or several together, saw.
   *
   * @param key - The first counter.
   * @param keys - More counters. A value seen by several is counted once.
   * @returns The estimate; 0 when no counter exists.
   *
   * @example
   * ```ts
   * const visitors = await client.hyperloglog.pfcount("visitors:home");
   * ```
   */
  pfcount(key: string, ...keys: string[]): Promise<IntegerReply>;
  async pfcount(...keysOrArray: (string | readonly string[])[]): Promise<IntegerReply> {
    const keys = requireNonEmpty(arrayOrRest<string>(keysOrArray), "PFCOUNT", "key");
    return integerReply(await commandArgs(this.client, concatArgs(["PFCOUNT"], keys)));
  }

  /**
   * Saves the combination of the counters of an array as one counter.
   *
   * All counters must live on one shard: give them the same hash tag, the part in braces.
   *
   * @param destination - The counter to write. What it already saw is kept and combined.
   * @param sources - At least one counter.
   * @returns `true` when saved.
   * @throws `TypeError` when the array is empty.
   *
   * @example Roll the days up into a month
   * ```ts
   * await client.hyperloglog.pfmerge("{visitors}:2026-03", ["{visitors}:03-01", "{visitors}:03-02"]);
   * ```
   */
  pfmerge(destination: string, sources: readonly string[]): Promise<boolean>;
  /**
   * Saves the combination of the counters you name as one counter.
   *
   * All counters must live on one shard: give them the same hash tag.
   *
   * @param destination - The counter to write. What it already saw is kept and combined.
   * @param source - The first counter.
   * @param sources - More counters.
   * @returns `true` when saved.
   *
   * @example
   * ```ts
   * await client.hyperloglog.pfmerge("{visitors}:weekend", "{visitors}:sat", "{visitors}:sun");
   * ```
   */
  pfmerge(destination: string, source: string, ...sources: string[]): Promise<boolean>;
  async pfmerge(destination: string, ...sourcesOrArray: (string | readonly string[])[]): Promise<boolean> {
    const sources = requireNonEmpty(arrayOrRest<string>(sourcesOrArray), "PFMERGE", "source");
    return okResponse(await commandArgs(this.client, concatArgs(
      ["PFMERGE", destination],
      sources
    )));
  }
}
