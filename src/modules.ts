import { binaryBooleanResponse, integerReply, okResponse, type CommandArgument } from "./internal.js";
import {
  array,
  arrayOrRest,
  binaryInteger,
  commandArgs,
  concatArgs,
  decode,
  denseArray,
  encode,
  encodedArgs,
  encodedEntryArgs,
  mapArray,
  mapArrayResponse,
  ownOption,
  requireNonEmpty,
  string
} from "./store-utilities.js";
import type { IntegerReply, StoreCommandClient } from "./store.js";

/**
 * How exact a {@link TopKStore} is. Set both fields or none; with none the server chooses.
 *
 * @example A more exact list of best sellers
 * ```ts
 * const options: TopKReserveOptions = { depth: 7, width: 2_000 };
 * await client.topk.reserve("best-sellers", 50, options);
 * ```
 */
export type TopKReserveOptions =
  | {
      /** Counters per row. More of them make the counts more exact and take more memory. */
      width?: never;
      /** Number of rows. More of them make a wrong count less likely. */
      depth?: never;
    }
  | {
      /** Counters per row. More of them make the counts more exact and take more memory. */
      width: number;
      /** Number of rows. More of them make a wrong count less likely. */
      depth: number;
    };

/**
 * How {@link CountMinSketchStore.merge} adds the sources together.
 *
 * @example Let this week count double
 * ```ts
 * const options: CountMinMergeOptions = { weights: [2, 1] };
 * await client.cms.merge("{plays}:trend", ["{plays}:this-week", "{plays}:last-week"], options);
 * ```
 */
export interface CountMinMergeOptions {
  /** One number per source, by which its counts are multiplied. Left out: every source counts once. */
  weights?: readonly (number | bigint)[];
}

/**
 * How exact a new {@link TDigestStore} digest is.
 *
 * @example
 * ```ts
 * const options: TDigestCreateOptions = { compression: 200 };
 * await client.tdigest.create("latency:checkout", options);
 * ```
 */
export interface TDigestCreateOptions {
  /** How much detail to keep. Higher is more exact and takes more memory. Default: 100. */
  compression?: number;
}

/**
 * How {@link TDigestStore.merge} writes its result.
 *
 * @example Replace yesterday's summary
 * ```ts
 * const options: TDigestMergeOptions = { override: true };
 * await client.tdigest.merge("{latency}:day", ["{latency}:am", "{latency}:pm"], options);
 * ```
 */
export interface TDigestMergeOptions extends TDigestCreateOptions {
  /** Replace what the destination held. Default: false, which adds the sources to it. */
  override?: boolean;
}

/**
 * Remembers very many values in little memory, and answers "surely new" or "probably seen before".
 * Reach it as `client.bloom`.
 *
 * A "no" is always right. A "yes" is wrong now and then, at the rate you choose. Values cannot be
 * removed; {@link CuckooFilterStore} can do that. Use it to skip costly work, and check the real
 * data when the filter says yes.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Look up a user name in the database only when it may be taken
 * ```ts
 * await client.bloom.reserve("usernames", 0.001, 10_000_000);
 * await client.bloom.add("usernames", "ada");
 * const maybeTaken = await client.bloom.exists("usernames", "grace"); // false: surely free
 * ```
 */
export class BloomFilterStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.bloom`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Creates a filter with a size and an error rate. Do this first; a filter made by
   * {@link BloomFilterStore.add} is sized for about 100 values.
   *
   * The filter does not grow. When it holds more values than planned, more answers are wrong.
   *
   * @param key - The filter.
   * @param errorRate - The share of wrong "yes" answers, between 0 and 1; 0.01 is one in a hundred.
   * @param capacity - How many values you expect.
   * @returns `true` when created.
   * @throws {@link FerricStoreError} when the filter exists already.
   *
   * @example Room for ten million addresses, one wrong answer in a thousand
   * ```ts
   * await client.bloom.reserve("emails-seen", 0.001, 10_000_000);
   * ```
   */
  async reserve(key: string, errorRate: number, capacity: number): Promise<boolean> {
    return okResponse(await this.client.command("BF.RESERVE", key, errorRate, capacity));
  }

  /**
   * Adds a value.
   *
   * @param key - The filter. It is created for about 100 values when it does not exist.
   * @param element - The value.
   * @returns `true` when the value is surely new, `false` when it was probably added before.
   *
   * @example Count a view once per visitor
   * ```ts
   * if (await client.bloom.add("viewed:article-12", "visitor-88")) {
   *   await client.kv.incr("views:article-12");
   * }
   * ```
   */
  async add(key: string, element: unknown): Promise<boolean> {
    return binaryBooleanResponse(await this.client.command("BF.ADD", key, encode(this.client.codec, element)));
  }

  /**
   * Adds several values.
   *
   * @param key - The filter. It is created for about 100 values when it does not exist.
   * @param element - The first value.
   * @param elements - More values.
   * @returns One number per value, in the same order: 1 when surely new, 0 when probably added
   *   before.
   *
   * @example
   * ```ts
   * const added = await client.bloom.madd("viewed:article-12", "visitor-88", "visitor-89");
   * ```
   */
  madd(key: string, element: unknown, ...elements: unknown[]): Promise<number[]>;
  madd(key: string, ...elements: unknown[]): Promise<number[]> {
    return this.maddMany(key, elements);
  }

  /**
   * Adds every value of an array.
   *
   * @param key - The filter. It is created for about 100 values when it does not exist.
   * @param elements - At least one value.
   * @returns One number per value, in the same order: 1 when surely new, 0 when probably added
   *   before.
   * @throws `TypeError` when the array is empty.
   *
   * @example Load the filter from the database
   * ```ts
   * await client.bloom.maddMany("usernames", existingUsernames);
   * ```
   */
  async maddMany(key: string, elements: readonly unknown[]): Promise<number[]> {
    const elementCount = elements.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedArgs(["BF.MADD", key], this.client.codec, elements)),
      elementCount,
      "BF.MADD",
      binaryInteger
    );
  }

  /**
   * Asks whether a value was probably added.
   *
   * @param key - The filter.
   * @param element - The value.
   * @returns `false` when it surely was not added, or the filter does not exist; `true` when it
   *   probably was.
   *
   * @example
   * ```ts
   * if (!await client.bloom.exists("usernames", "grace")) console.log("grace is free");
   * ```
   */
  async exists(key: string, element: unknown): Promise<boolean> {
    return binaryBooleanResponse(await this.client.command("BF.EXISTS", key, encode(this.client.codec, element)));
  }

  /**
   * Asks for several values whether they were probably added.
   *
   * @param key - The filter.
   * @param element - The first value.
   * @param elements - More values.
   * @returns One number per value, in the same order: 0 for surely not, 1 for probably.
   *
   * @example
   * ```ts
   * const [ada, grace] = await client.bloom.mexists("usernames", "ada", "grace");
   * ```
   */
  mexists(key: string, element: unknown, ...elements: unknown[]): Promise<number[]>;
  mexists(key: string, ...elements: unknown[]): Promise<number[]> {
    return this.mexistsMany(key, elements);
  }

  /**
   * Asks for every value of an array whether it was probably added.
   *
   * @param key - The filter.
   * @param elements - At least one value.
   * @returns One number per value, in the same order: 0 for surely not, 1 for probably.
   * @throws `TypeError` when the array is empty.
   *
   * @example Fetch only pages that were not crawled yet
   * ```ts
   * const seen = await client.bloom.mexistsMany("crawled", urls);
   * const fresh = urls.filter((_, index) => seen[index] === 0);
   * ```
   */
  async mexistsMany(key: string, elements: readonly unknown[]): Promise<number[]> {
    const elementCount = elements.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedArgs(["BF.MEXISTS", key], this.client.codec, elements)),
      elementCount,
      "BF.MEXISTS",
      binaryInteger
    );
  }

  /**
   * Tells how many values were added.
   *
   * @param key - The filter.
   * @returns The number of values that were new when added; 0 when the filter does not exist.
   *
   * @example Warn before the filter is full
   * ```ts
   * if (await client.bloom.card("usernames") > 9_000_000) console.log("plan a larger filter");
   * ```
   */
  async card(key: string): Promise<IntegerReply> {
    return integerReply(await this.client.command("BF.CARD", key));
  }

  /**
   * Describes a filter: capacity, size, number of values, error rate.
   *
   * @param key - The filter.
   * @returns A flat list of name, value, name, value. The names are raw bytes; use `String(name)`.
   * @throws {@link FerricStoreError} when the filter does not exist.
   *
   * @example
   * ```ts
   * const info = await client.bloom.info("usernames");
   * ```
   */
  async info(key: string): Promise<unknown[]> {
    return denseArray(await this.client.command("BF.INFO", key), "BF.INFO");
  }
}

/**
 * Remembers very many values in little memory, like {@link BloomFilterStore}, and can forget them
 * again. Reach it as `client.cuckoo`.
 *
 * A "no" is always right, a "yes" is wrong now and then. A filter that is full refuses new values,
 * so give it enough room.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Track which coupon codes are still valid
 * ```ts
 * await client.cuckoo.add("valid-coupons", "SPRING24");
 * await client.cuckoo.del("valid-coupons", "SPRING24"); // used
 * const maybeValid = await client.cuckoo.exists("valid-coupons", "SPRING24"); // false
 * ```
 */
export class CuckooFilterStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.cuckoo`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Creates a filter with room for a number of values.
   *
   * @param key - The filter.
   * @param capacity - How many values you expect. It does not grow; leave some room.
   * @returns `true` when created.
   * @throws {@link FerricStoreError} when the filter exists already.
   *
   * @example
   * ```ts
   * await client.cuckoo.reserve("valid-coupons", 500_000);
   * ```
   */
  async reserve(key: string, capacity: number): Promise<boolean> {
    return okResponse(await this.client.command("CF.RESERVE", key, capacity));
  }

  /**
   * Adds a value. Adding the same value twice stores it twice, and it then has to be deleted twice;
   * {@link CuckooFilterStore.addnx} avoids that.
   *
   * @param key - The filter. It is created for 1,024 values when it does not exist.
   * @param element - The value.
   * @returns `true` when added.
   * @throws {@link FerricStoreError} when the filter is full.
   *
   * @example
   * ```ts
   * await client.cuckoo.add("valid-coupons", "SPRING24");
   * ```
   */
  async add(key: string, element: unknown): Promise<boolean> {
    return binaryBooleanResponse(await this.client.command("CF.ADD", key, encode(this.client.codec, element)));
  }

  /**
   * Adds a value unless it is probably there already.
   *
   * @param key - The filter. It is created for 1,024 values when it does not exist.
   * @param element - The value.
   * @returns `true` when added, `false` when it was probably there.
   * @throws {@link FerricStoreError} when the filter is full.
   *
   * @example Remember a device once
   * ```ts
   * const newDevice = await client.cuckoo.addnx("devices:user-42", "device-ab12");
   * ```
   */
  async addnx(key: string, element: unknown): Promise<boolean> {
    return binaryBooleanResponse(await this.client.command("CF.ADDNX", key, encode(this.client.codec, element)));
  }

  /**
   * Removes a value once.
   *
   * Delete only what you added. Deleting something else can remove another value that looks the
   * same to the filter.
   *
   * @param key - The filter.
   * @param element - The value.
   * @returns `true` when removed, `false` when it was not found.
   *
   * @example Mark a coupon as used
   * ```ts
   * await client.cuckoo.del("valid-coupons", "SPRING24");
   * ```
   */
  async del(key: string, element: unknown): Promise<boolean> {
    return binaryBooleanResponse(await this.client.command("CF.DEL", key, encode(this.client.codec, element)));
  }

  /**
   * Asks whether a value is probably in the filter.
   *
   * @param key - The filter.
   * @param element - The value.
   * @returns `false` when it surely is not, `true` when it probably is.
   *
   * @example
   * ```ts
   * const maybeValid = await client.cuckoo.exists("valid-coupons", "SPRING24");
   * ```
   */
  async exists(key: string, element: unknown): Promise<boolean> {
    return binaryBooleanResponse(await this.client.command("CF.EXISTS", key, encode(this.client.codec, element)));
  }

  /**
   * Asks for several values whether they are probably in the filter.
   *
   * @param key - The filter.
   * @param element - The first value.
   * @param elements - More values.
   * @returns One number per value, in the same order: 0 for surely not, 1 for probably.
   *
   * @example
   * ```ts
   * const [spring, summer] = await client.cuckoo.mexists("valid-coupons", "SPRING24", "SUMMER24");
   * ```
   */
  mexists(key: string, element: unknown, ...elements: unknown[]): Promise<number[]>;
  mexists(key: string, ...elements: unknown[]): Promise<number[]> {
    return this.mexistsMany(key, elements);
  }

  /**
   * Asks for every value of an array whether it is probably in the filter.
   *
   * @param key - The filter.
   * @param elements - At least one value.
   * @returns One number per value, in the same order: 0 for surely not, 1 for probably.
   * @throws `TypeError` when the array is empty.
   *
   * @example Check a sheet of coupons
   * ```ts
   * const valid = await client.cuckoo.mexistsMany("valid-coupons", couponCodes);
   * ```
   */
  async mexistsMany(key: string, elements: readonly unknown[]): Promise<number[]> {
    const elementCount = elements.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedArgs(["CF.MEXISTS", key], this.client.codec, elements)),
      elementCount,
      "CF.MEXISTS",
      binaryInteger
    );
  }

  /**
   * Estimates how many times a value was added.
   *
   * @param key - The filter.
   * @param element - The value.
   * @returns The number, which can be too high but not too low.
   *
   * @example
   * ```ts
   * const copies = await client.cuckoo.count("valid-coupons", "SPRING24");
   * ```
   */
  async count(key: string, element: unknown): Promise<IntegerReply> {
    return integerReply(await this.client.command("CF.COUNT", key, encode(this.client.codec, element)));
  }

  /**
   * Describes a filter: size, buckets, number of values added and deleted.
   *
   * @param key - The filter.
   * @returns A flat list of name, value, name, value. The names are raw bytes; use `String(name)`.
   * @throws {@link FerricStoreError} when the filter does not exist.
   *
   * @example
   * ```ts
   * const info = await client.cuckoo.info("valid-coupons");
   * ```
   */
  async info(key: string): Promise<unknown[]> {
    return denseArray(await this.client.command("CF.INFO", key), "CF.INFO");
  }
}

/**
 * Counts how often very many different things happen, in a fixed amount of memory. Reach it as
 * `client.cms`.
 *
 * A count can be too high, never too low. Create the sketch first: counting in one that does not
 * exist fails. Use {@link TopKStore} to find the most frequent things, and {@link SortedSetStore}
 * for exact counts of a smaller number of things.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Count plays per song for a whole catalogue
 * ```ts
 * await client.cms.initByProb("plays", 0.0001, 0.01);
 * await client.cms.incrBy("plays", [["song-17", 1], ["song-88", 3]]);
 * const [plays] = await client.cms.query("plays", "song-88"); // 3
 * ```
 */
export class CountMinSketchStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.cms`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Creates a sketch with a table size of your own. {@link CountMinSketchStore.initByProb} works
   * the size out from the error you accept.
   *
   * @param key - The sketch.
   * @param width - Counters per row, more than 0. More make the counts more exact.
   * @param depth - Number of rows, more than 0. More make a large error less likely.
   * @returns `true` when created.
   * @throws {@link FerricStoreError} when the sketch exists already.
   *
   * @example
   * ```ts
   * await client.cms.initByDim("plays", 20_000, 5);
   * ```
   */
  async initByDim(key: string, width: number, depth: number): Promise<boolean> {
    return okResponse(await this.client.command("CMS.INITBYDIM", key, width, depth));
  }

  /**
   * Creates a sketch from the error you accept.
   *
   * @param key - The sketch.
   * @param error - How far a count may be off, as a share of everything counted; 0.001 is one in a
   *   thousand.
   * @param probability - How often a count may be further off than that; 0.01 is one time in a
   *   hundred.
   * @returns `true` when created.
   * @throws {@link FerricStoreError} when the sketch exists already.
   *
   * @example
   * ```ts
   * await client.cms.initByProb("plays", 0.001, 0.01);
   * ```
   */
  async initByProb(key: string, error: number, probability: number): Promise<boolean> {
    return okResponse(await this.client.command("CMS.INITBYPROB", key, error, probability));
  }

  /**
   * Adds to the counts of several items.
   *
   * @param key - The sketch. It must exist.
   * @param entries - Pairs of an item and how much to add, at least 1.
   * @returns The new estimate of each item, in the same order.
   * @throws {@link FerricStoreError} when the sketch does not exist.
   *
   * @example Add the plays of the last minute
   * ```ts
   * await client.cms.incrBy("plays", [["song-17", 12], ["song-88", 4]]);
   * ```
   */
  async incrBy(key: string, entries: [unknown, number | bigint][]): Promise<IntegerReply[]> {
    const entryCount = entries.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedEntryArgs(["CMS.INCRBY", key], this.client.codec, entries)),
      entryCount,
      "CMS.INCRBY",
      integerReply
    );
  }

  /**
   * Estimates how often items were counted.
   *
   * @param key - The sketch. It must exist.
   * @param item - The first item.
   * @param items - More items.
   * @returns One estimate per item, in the same order; 0 for an item never counted.
   * @throws {@link FerricStoreError} when the sketch does not exist.
   *
   * @example
   * ```ts
   * const [plays] = await client.cms.query("plays", "song-17");
   * ```
   */
  query(key: string, item: unknown, ...items: unknown[]): Promise<IntegerReply[]>;
  query(key: string, ...items: unknown[]): Promise<IntegerReply[]> {
    return this.queryMany(key, items);
  }

  /**
   * Estimates how often every item of an array was counted.
   *
   * @param key - The sketch. It must exist.
   * @param items - At least one item.
   * @returns One estimate per item, in the same order; 0 for an item never counted.
   * @throws `TypeError` when the array is empty.
   *
   * @example Show plays next to a playlist
   * ```ts
   * const plays = await client.cms.queryMany("plays", ["song-17", "song-88"]);
   * ```
   */
  async queryMany(key: string, items: readonly unknown[]): Promise<IntegerReply[]> {
    const itemCount = items.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedArgs(["CMS.QUERY", key], this.client.codec, items)),
      itemCount,
      "CMS.QUERY",
      integerReply
    );
  }

  /**
   * Adds several sketches together into one.
   *
   * They must have the same width and depth, and live on one shard: give them the same hash tag,
   * the part in braces.
   *
   * @param destination - The sketch to write. It is created when it does not exist.
   * @param sources - At least one sketch.
   * @param options - Weights per source; see {@link CountMinMergeOptions}.
   * @returns `true` when saved.
   * @throws `TypeError` when there are no sources, or not one weight per source.
   *
   * @example Combine two regions
   * ```ts
   * await client.cms.merge("{plays}:world", ["{plays}:europe", "{plays}:asia"]);
   * ```
   */
  async merge(destination: string, sources: readonly string[], options: CountMinMergeOptions = {}): Promise<boolean> {
    if (sources.length === 0) throw new TypeError("CMS.MERGE requires at least one source");
    const weights = ownOption(options, "weights");
    if (weights != null && weights.length !== sources.length) {
      throw new TypeError("CMS.MERGE weights must match the source count");
    }
    const args = weights == null
      ? concatArgs(["CMS.MERGE", destination, sources.length], sources)
      : concatArgs(["CMS.MERGE", destination, sources.length], sources, ["WEIGHTS"], weights);
    return okResponse(await commandArgs(this.client, args));
  }

  /**
   * Describes a sketch: width, depth and the total of all counts.
   *
   * @param key - The sketch.
   * @returns A flat list of name, value, name, value. The names are raw bytes; use `String(name)`.
   * @throws {@link FerricStoreError} when the sketch does not exist.
   *
   * @example
   * ```ts
   * const info = await client.cms.info("plays");
   * ```
   */
  async info(key: string): Promise<unknown[]> {
    return denseArray(await this.client.command("CMS.INFO", key), "CMS.INFO");
  }
}

/**
 * Keeps a list of the most frequent items out of very many, in a fixed amount of memory. Reach it
 * as `client.topk`.
 *
 * Counts are estimates. Create the list first: adding to one that does not exist fails. Use
 * {@link SortedSetStore} when there are few enough items to count them all exactly.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example The twenty most searched words
 * ```ts
 * await client.topk.reserve("top-searches", 20);
 * await client.topk.add("top-searches", "running shoes", "tent");
 * const top = await client.topk.list<string>("top-searches", { withCount: true });
 * ```
 */
export class TopKStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.topk`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Creates a list that keeps the `k` most frequent items.
   *
   * @param key - The list.
   * @param k - How many items to keep.
   * @param options - Size of the internal table; see {@link TopKReserveOptions}. Left out: the
   *   server chooses.
   * @returns `true` when created.
   * @throws `TypeError` when only one of `width` and `depth` is given.
   *
   * @example
   * ```ts
   * await client.topk.reserve("top-searches", 20);
   * ```
   */
  async reserve(key: string, k: number, options: TopKReserveOptions = {}): Promise<boolean> {
    const args: CommandArgument[] = ["TOPK.RESERVE", key, k];
    const width = ownOption(options, "width");
    const depth = ownOption(options, "depth");
    const decay = ownOption(options as TopKReserveOptions & { decay?: unknown }, "decay");
    if (decay != null || Object.hasOwn(options, "decay")) {
      throw new TypeError("TOPK.RESERVE decay is not supported by FerricStore 0.8");
    }
    const tuningCount = [width, depth]
      .filter((value) => value != null)
      .length;
    if (tuningCount !== 0 && tuningCount !== 2) {
      throw new TypeError("TOPK.RESERVE width and depth must be provided together");
    }
    if (tuningCount === 2) {
      args.push(width, depth);
    }
    return okResponse(await commandArgs(this.client, args));
  }

  /**
   * Counts items once each.
   *
   * @typeParam T - The type of the items. It is not checked at run time.
   * @param key - The list. It must exist.
   * @param element - The first item.
   * @param elements - More items.
   * @returns One answer per item, in the same order: the item it pushed off the list, or `null`.
   * @throws {@link FerricStoreError} when the list does not exist.
   *
   * @example
   * ```ts
   * const [pushedOff] = await client.topk.add<string>("top-searches", "running shoes");
   * ```
   */
  add<T = unknown>(key: string, element: unknown, ...elements: unknown[]): Promise<(T | null)[]>;
  add<T = unknown>(key: string, ...elements: unknown[]): Promise<(T | null)[]> {
    return this.addMany<T>(key, elements);
  }

  /**
   * Counts every item of an array once.
   *
   * @typeParam T - The type of the items. It is not checked at run time.
   * @param key - The list. It must exist.
   * @param elements - At least one item.
   * @returns One answer per item, in the same order: the item it pushed off the list, or `null`.
   * @throws `TypeError` when the array is empty.
   *
   * @example Count the words of the last minute
   * ```ts
   * await client.topk.addMany("top-searches", ["tent", "running shoes", "tent"]);
   * ```
   */
  async addMany<T = unknown>(key: string, elements: readonly unknown[]): Promise<(T | null)[]> {
    const elementCount = elements.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedArgs(["TOPK.ADD", key], this.client.codec, elements)),
      elementCount,
      "TOPK.ADD",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Counts items several times at once.
   *
   * @typeParam T - The type of the items. It is not checked at run time.
   * @param key - The list. It must exist.
   * @param entries - Pairs of an item and how much to add.
   * @returns One answer per item, in the same order: the item it pushed off the list, or `null`.
   *
   * @example Add up sales
   * ```ts
   * await client.topk.incrBy("best-sellers", [["sku-88", 12], ["sku-17", 3]]);
   * ```
   */
  async incrBy<T = unknown>(key: string, entries: [unknown, number | bigint][]): Promise<(T | null)[]> {
    const entryCount = entries.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedEntryArgs(["TOPK.INCRBY", key], this.client.codec, entries)),
      entryCount,
      "TOPK.INCRBY",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Tells whether items are on the list now.
   *
   * @param key - The list. It must exist.
   * @param element - The first item.
   * @param elements - More items.
   * @returns One number per item, in the same order: 1 when it is on the list, 0 otherwise.
   *
   * @example Show a "best seller" badge
   * ```ts
   * const [isBestSeller] = await client.topk.query("best-sellers", "sku-88");
   * ```
   */
  query(key: string, element: unknown, ...elements: unknown[]): Promise<number[]>;
  query(key: string, ...elements: unknown[]): Promise<number[]> {
    return this.queryMany(key, elements);
  }

  /**
   * Tells for every item of an array whether it is on the list now.
   *
   * @param key - The list. It must exist.
   * @param elements - At least one item.
   * @returns One number per item, in the same order: 1 when it is on the list, 0 otherwise.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * const badges = await client.topk.queryMany("best-sellers", ["sku-88", "sku-17"]);
   * ```
   */
  async queryMany(key: string, elements: readonly unknown[]): Promise<number[]> {
    const elementCount = elements.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedArgs(["TOPK.QUERY", key], this.client.codec, elements)),
      elementCount,
      "TOPK.QUERY",
      binaryInteger
    );
  }

  /**
   * Estimates how often items were counted.
   *
   * @param key - The list. It must exist.
   * @param element - The first item.
   * @param elements - More items.
   * @returns One estimate per item, in the same order; 0 for an item never counted.
   *
   * @example
   * ```ts
   * const [sold] = await client.topk.count("best-sellers", "sku-88");
   * ```
   */
  count(key: string, element: unknown, ...elements: unknown[]): Promise<IntegerReply[]>;
  count(key: string, ...elements: unknown[]): Promise<IntegerReply[]> {
    return this.countMany(key, elements);
  }

  /**
   * Estimates how often every item of an array was counted.
   *
   * @param key - The list. It must exist.
   * @param elements - At least one item.
   * @returns One estimate per item, in the same order; 0 for an item never counted.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * const sold = await client.topk.countMany("best-sellers", ["sku-88", "sku-17"]);
   * ```
   */
  async countMany(key: string, elements: readonly unknown[]): Promise<IntegerReply[]> {
    const elementCount = elements.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedArgs(["TOPK.COUNT", key], this.client.codec, elements)),
      elementCount,
      "TOPK.COUNT",
      integerReply
    );
  }

  /**
   * Reads the list, most frequent first.
   *
   * @typeParam T - The type of the items. It is not checked at run time.
   * @param key - The list. It must exist.
   * @param options - `withCount` adds the estimate after each item. Default: false.
   * @returns The items; with `withCount`, a flat list of item, count, item, count.
   *
   * @example Show the best sellers
   * ```ts
   * const bestSellers = await client.topk.list<string>("best-sellers");
   * ```
   */
  async list<T = unknown>(key: string, options: { withCount?: boolean } = {}): Promise<(T | IntegerReply | null)[]> {
    const withCount = ownOption(options, "withCount") === true;
    const items = array(await this.client.command("TOPK.LIST", key, ...(withCount ? ["WITHCOUNT"] : [])));
    if (withCount && items.length % 2 !== 0) {
      throw new TypeError("TOPK.LIST WITHCOUNT must return item/count pairs");
    }
    return mapArray(items, "TOPK.LIST", (item, index) =>
      withCount && index % 2 === 1 ? integerReply(item) : decode<T>(this.client.codec, item)
    );
  }

  /**
   * Describes a list: how many items it keeps, and the width and depth of its table.
   *
   * @param key - The list.
   * @returns A flat list of name, value, name, value. The names are raw bytes; use `String(name)`.
   *
   * @example
   * ```ts
   * const info = await client.topk.info("best-sellers");
   * ```
   */
  async info(key: string): Promise<unknown[]> {
    return denseArray(await this.client.command("TOPK.INFO", key), "TOPK.INFO");
  }
}

/**
 * Answers "how slow are the slowest 5 %?" over any number of measurements, without keeping them.
 * Reach it as `client.tdigest`.
 *
 * Percentiles are estimates, most exact at the two ends, where you usually look. Create the digest
 * first: adding to one that does not exist fails. Results are text so that no digit is lost; an
 * empty digest answers `"nan"`.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example The 95th percentile of response times
 * ```ts
 * await client.tdigest.create("latency:checkout");
 * await client.tdigest.add("latency:checkout", 12, 18, 31, 240);
 * const [p95] = await client.tdigest.quantile("latency:checkout", 0.95);
 * ```
 */
export class TDigestStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.tdigest`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Creates an empty digest.
   *
   * @param key - The digest.
   * @param options - How exact it is; see {@link TDigestCreateOptions}.
   * @returns `true` when created.
   * @throws {@link FerricStoreError} when the digest exists already.
   *
   * @example
   * ```ts
   * await client.tdigest.create("latency:checkout", { compression: 200 });
   * ```
   */
  async create(key: string, options: TDigestCreateOptions = {}): Promise<boolean> {
    return okResponse(await this.client.command("TDIGEST.CREATE", key, ...compressionOptions(options)));
  }

  /**
   * Adds the measurements of an array.
   *
   * @param key - The digest. It must exist.
   * @param values - At least one number.
   * @returns `true` when added.
   * @throws `TypeError` when the array is empty.
   *
   * @example Add the last minute at once
   * ```ts
   * await client.tdigest.add("latency:checkout", [12, 18, 31, 240]);
   * ```
   */
  add(key: string, values: readonly number[]): Promise<boolean>;
  /**
   * Adds the measurements you name.
   *
   * @param key - The digest. It must exist.
   * @param value - The first number.
   * @param values - More numbers.
   * @returns `true` when added.
   * @throws {@link FerricStoreError} when the digest does not exist.
   *
   * @example Time a request
   * ```ts
   * const started = performance.now();
   * await handleCheckout();
   * await client.tdigest.add("latency:checkout", performance.now() - started);
   * ```
   */
  add(key: string, value: number, ...values: number[]): Promise<boolean>;
  async add(key: string, ...valuesOrArray: (number | readonly number[])[]): Promise<boolean> {
    const values = requireNonEmpty(arrayOrRest<number>(valuesOrArray), "TDIGEST.ADD", "value");
    return okResponse(await commandArgs(this.client, concatArgs(
      ["TDIGEST.ADD", key],
      values
    )));
  }

  /**
   * Removes the measurements and keeps the digest with its settings.
   *
   * @param key - The digest. It must exist.
   * @returns `true` when done.
   *
   * @example Start a new day
   * ```ts
   * await client.tdigest.reset("latency:today");
   * ```
   */
  async reset(key: string): Promise<boolean> {
    return okResponse(await this.client.command("TDIGEST.RESET", key));
  }

  /**
   * Estimates the values below which given shares of the measurements lie.
   *
   * @param key - The digest. It must exist.
   * @param quantiles - At least one share between 0 and 1; 0.5 is the median, 0.99 the slowest
   *   hundredth.
   * @returns One value per share, as text and in the same order; `"nan"` when there are no
   *   measurements.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * const [median, p95, p99] = await client.tdigest.quantile("latency:checkout", [0.5, 0.95, 0.99]);
   * ```
   */
  quantile(key: string, quantiles: readonly number[]): Promise<string[]>;
  /**
   * Estimates the values below which the shares you name lie.
   *
   * @param key - The digest. It must exist.
   * @param quantile - The first share, between 0 and 1.
   * @param quantiles - More shares.
   * @returns One value per share, as text and in the same order; `"nan"` when there are no
   *   measurements.
   *
   * @example Alert on slow requests
   * ```ts
   * const [p95] = await client.tdigest.quantile("latency:checkout", 0.95);
   * if (Number(p95) > 500) console.log("checkout is slow");
   * ```
   */
  quantile(key: string, quantile: number, ...quantiles: number[]): Promise<string[]>;
  async quantile(key: string, ...quantilesOrArray: (number | readonly number[])[]): Promise<string[]> {
    const quantiles = requireNonEmpty(arrayOrRest<number>(quantilesOrArray), "TDIGEST.QUANTILE", "quantile");
    const quantileCount = quantiles.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["TDIGEST.QUANTILE", key], quantiles)),
      quantileCount,
      "TDIGEST.QUANTILE",
      string
    );
  }

  /**
   * Estimates for each value of an array which share of the measurements is at or below it.
   *
   * @param key - The digest. It must exist.
   * @param values - At least one number.
   * @returns One share between 0 and 1 per value, as text and in the same order.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * const [fast, ok] = await client.tdigest.cdf("latency:checkout", [100, 300]);
   * ```
   */
  cdf(key: string, values: readonly number[]): Promise<string[]>;
  /**
   * Estimates which share of the measurements is at or below a value.
   *
   * @param key - The digest. It must exist.
   * @param value - The first number.
   * @param values - More numbers.
   * @returns One share between 0 and 1 per value, as text and in the same order.
   *
   * @example How many requests keep the promise of 300 ms?
   * ```ts
   * const [share] = await client.tdigest.cdf("latency:checkout", 300);
   * console.log(`${(Number(share) * 100).toFixed(1)} % within 300 ms`);
   * ```
   */
  cdf(key: string, value: number, ...values: number[]): Promise<string[]>;
  async cdf(key: string, ...valuesOrArray: (number | readonly number[])[]): Promise<string[]> {
    const values = requireNonEmpty(arrayOrRest<number>(valuesOrArray), "TDIGEST.CDF", "value");
    const valueCount = values.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["TDIGEST.CDF", key], values)),
      valueCount,
      "TDIGEST.CDF",
      string
    );
  }

  /**
   * Estimates for each value of an array how many measurements are below it.
   *
   * @param key - The digest. It must exist.
   * @param values - At least one number.
   * @returns One number per value, in the same order; -1 when the value is below all measurements.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * const ranks = await client.tdigest.rank("latency:checkout", [100, 300]);
   * ```
   */
  rank(key: string, values: readonly number[]): Promise<IntegerReply[]>;
  /**
   * Estimates how many measurements are below a value.
   *
   * @param key - The digest. It must exist.
   * @param value - The first number.
   * @param values - More numbers.
   * @returns One number per value, in the same order; -1 when the value is below all measurements.
   *
   * @example
   * ```ts
   * const [faster] = await client.tdigest.rank("latency:checkout", 300);
   * ```
   */
  rank(key: string, value: number, ...values: number[]): Promise<IntegerReply[]>;
  async rank(key: string, ...valuesOrArray: (number | readonly number[])[]): Promise<IntegerReply[]> {
    const values = requireNonEmpty(arrayOrRest<number>(valuesOrArray), "TDIGEST.RANK", "value");
    const valueCount = values.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["TDIGEST.RANK", key], values)),
      valueCount,
      "TDIGEST.RANK",
      integerReply
    );
  }

  /**
   * Estimates for each value of an array how many measurements are above it.
   *
   * @param key - The digest. It must exist.
   * @param values - At least one number.
   * @returns One number per value, in the same order; -1 when the value is above all measurements.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * const slower = await client.tdigest.revrank("latency:checkout", [300, 1_000]);
   * ```
   */
  revrank(key: string, values: readonly number[]): Promise<IntegerReply[]>;
  /**
   * Estimates how many measurements are above a value.
   *
   * @param key - The digest. It must exist.
   * @param value - The first number.
   * @param values - More numbers.
   * @returns One number per value, in the same order; -1 when the value is above all measurements.
   *
   * @example How many requests were slower than a second?
   * ```ts
   * const [slow] = await client.tdigest.revrank("latency:checkout", 1_000);
   * ```
   */
  revrank(key: string, value: number, ...values: number[]): Promise<IntegerReply[]>;
  async revrank(key: string, ...valuesOrArray: (number | readonly number[])[]): Promise<IntegerReply[]> {
    const values = requireNonEmpty(arrayOrRest<number>(valuesOrArray), "TDIGEST.REVRANK", "value");
    const valueCount = values.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["TDIGEST.REVRANK", key], values)),
      valueCount,
      "TDIGEST.REVRANK",
      integerReply
    );
  }

  /**
   * Estimates the measurements at the places of an array, counted from the smallest.
   *
   * @param key - The digest. It must exist.
   * @param ranks - At least one place, counted from 0.
   * @returns One value per place, as text and in the same order; `"inf"` for a place after the
   *   last.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * const [fastest, second] = await client.tdigest.byrank("latency:checkout", [0, 1]);
   * ```
   */
  byrank(key: string, ranks: readonly number[]): Promise<string[]>;
  /**
   * Estimates the measurement at a place, counted from the smallest.
   *
   * @param key - The digest. It must exist.
   * @param rank - The first place, counted from 0.
   * @param ranks - More places.
   * @returns One value per place, as text and in the same order; `"inf"` for a place after the
   *   last.
   *
   * @example
   * ```ts
   * const [fastest] = await client.tdigest.byrank("latency:checkout", 0);
   * ```
   */
  byrank(key: string, rank: number, ...ranks: number[]): Promise<string[]>;
  async byrank(key: string, ...ranksOrArray: (number | readonly number[])[]): Promise<string[]> {
    const ranks = requireNonEmpty(arrayOrRest<number>(ranksOrArray), "TDIGEST.BYRANK", "rank");
    const rankCount = ranks.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["TDIGEST.BYRANK", key], ranks)),
      rankCount,
      "TDIGEST.BYRANK",
      string
    );
  }

  /**
   * Estimates the measurements at the places of an array, counted from the largest.
   *
   * @param key - The digest. It must exist.
   * @param ranks - At least one place, counted from 0.
   * @returns One value per place, as text and in the same order; `"-inf"` for a place after the
   *   last.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * const [slowest, second] = await client.tdigest.byrevrank("latency:checkout", [0, 1]);
   * ```
   */
  byrevrank(key: string, ranks: readonly number[]): Promise<string[]>;
  /**
   * Estimates the measurement at a place, counted from the largest.
   *
   * @param key - The digest. It must exist.
   * @param rank - The first place, counted from 0.
   * @param ranks - More places.
   * @returns One value per place, as text and in the same order; `"-inf"` for a place after the
   *   last.
   *
   * @example The slowest request of the day
   * ```ts
   * const [slowest] = await client.tdigest.byrevrank("latency:today", 0);
   * ```
   */
  byrevrank(key: string, rank: number, ...ranks: number[]): Promise<string[]>;
  async byrevrank(key: string, ...ranksOrArray: (number | readonly number[])[]): Promise<string[]> {
    const ranks = requireNonEmpty(arrayOrRest<number>(ranksOrArray), "TDIGEST.BYREVRANK", "rank");
    const rankCount = ranks.length;
    return mapArrayResponse(
      await commandArgs(this.client, concatArgs(["TDIGEST.BYREVRANK", key], ranks)),
      rankCount,
      "TDIGEST.BYREVRANK",
      string
    );
  }

  /**
   * Returns the average without the extremes at both ends.
   *
   * @param key - The digest. It must exist.
   * @param low - Leave out the measurements below this share, from 0 to 1.
   * @param high - Leave out the measurements above this share. Must be more than `low`.
   * @returns The average as text; `"nan"` when there are no measurements.
   *
   * @example The typical response time, without the fastest and slowest tenth
   * ```ts
   * const typical = await client.tdigest.trimmedMean("latency:checkout", 0.1, 0.9);
   * ```
   */
  async trimmedMean(key: string, low: number, high: number): Promise<string> {
    return string(await this.client.command("TDIGEST.TRIMMED_MEAN", key, low, high));
  }

  /**
   * Returns the smallest measurement.
   *
   * @param key - The digest. It must exist.
   * @returns The value as text; `"nan"` when there are no measurements.
   *
   * @example
   * ```ts
   * const fastest = Number(await client.tdigest.min("latency:checkout"));
   * ```
   */
  async min(key: string): Promise<string> {
    return string(await this.client.command("TDIGEST.MIN", key));
  }

  /**
   * Returns the largest measurement.
   *
   * @param key - The digest. It must exist.
   * @returns The value as text; `"nan"` when there are no measurements.
   *
   * @example
   * ```ts
   * const slowest = Number(await client.tdigest.max("latency:checkout"));
   * ```
   */
  async max(key: string): Promise<string> {
    return string(await this.client.command("TDIGEST.MAX", key));
  }

  /**
   * Describes a digest: its compression, how many measurements it saw and the memory it takes.
   *
   * @param key - The digest. It must exist.
   * @returns A flat list of name, value, name, value. The names are raw bytes; use `String(name)`.
   *
   * @example
   * ```ts
   * const info = await client.tdigest.info("latency:checkout");
   * ```
   */
  async info(key: string): Promise<unknown[]> {
    return denseArray(await this.client.command("TDIGEST.INFO", key), "TDIGEST.INFO");
  }

  /**
   * Combines several digests into one, for example one per server into one for all.
   *
   * They must live on one shard: give them the same hash tag, the part in braces.
   *
   * @param destination - The digest to write. It is created when it does not exist.
   * @param sources - At least one digest.
   * @param options - Replace the destination instead of adding to it, and set the compression.
   * @returns `true` when saved.
   * @throws `TypeError` when there are no sources.
   *
   * @example The day from its hours
   * ```ts
   * await client.tdigest.merge("{latency}:day", ["{latency}:09h", "{latency}:10h"], { override: true });
   * ```
   */
  async merge(destination: string, sources: string[], options: TDigestMergeOptions = {}): Promise<boolean> {
    requireNonEmpty(sources, "TDIGEST.MERGE", "source");
    const override = ownOption(options, "override") === true;
    return okResponse(
      await commandArgs(this.client, concatArgs(
        ["TDIGEST.MERGE", destination, sources.length],
        sources,
        compressionOptions(options),
        override ? ["OVERRIDE"] : []
      ))
    );
  }
}

function compressionOptions(options: TDigestCreateOptions): CommandArgument[] {
  const compression = ownOption(options, "compression");
  return compression == null ? [] : ["COMPRESSION", compression];
}
