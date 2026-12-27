import { okResponse, type CommandArgument } from "./internal.js";
import { decodeBlockingListMPop, decodeBlockingListPop } from "./store-decoders.js";
import type { StoreCommandClient } from "./store.js";
import {
  commandArgs,
  concatArgs,
  decode,
  encode,
  encodedArgs,
  mapArray,
  number,
  ownOption,
  requireNonEmpty
} from "./store-utilities.js";

/**
 * Ordered lists you push to and take from at both ends: recent items, small hand-over queues, logs
 * with a maximum length. Reach it as `client.lists`.
 *
 * An item is gone once it is popped, so a worker that crashes loses it. For work that must be
 * finished, use Flows ({@link QueueClient}); they come back after a crash and can be retried.
 *
 * Items go through the client's codec.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Keep the ten products a user looked at last
 * ```ts
 * await client.lists.lpush("recent:user-42", "product-17");
 * await client.lists.ltrim("recent:user-42", 0, 9);
 * const recent = await client.lists.lrange<string>("recent:user-42", 0, -1);
 * ```
 */
export class ListStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.lists`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Adds items at the front of a list. The last item you name ends up first.
   *
   * @param key - The list. It is created when it does not exist.
   * @param element - The first item to add.
   * @param elements - More items.
   * @returns The length of the list after the change.
   * @throws {@link FerricStoreError} when the key holds another data type.
   *
   * @example Put an urgent message at the front
   * ```ts
   * await client.lists.lpush("announcements", { text: "The shop closes at 18:00 today" });
   * ```
   */
  lpush(key: string, element: unknown, ...elements: unknown[]): Promise<number>;
  lpush(key: string, ...elements: unknown[]): Promise<number> {
    return this.lpushMany(key, elements);
  }

  /**
   * Adds the items of an array at the front of a list. The last item of the array ends up first.
   *
   * Use this instead of spreading a long array into {@link ListStore.lpush}.
   *
   * @param key - The list. It is created when it does not exist.
   * @param elements - At least one item.
   * @returns The length of the list after the change.
   * @throws `TypeError` when the array is empty.
   *
   * @example Add imported lines, newest first
   * ```ts
   * await client.lists.lpushMany("import:7:lines", ["line 1", "line 2", "line 3"]);
   * ```
   */
  async lpushMany(key: string, elements: readonly unknown[]): Promise<number> {
    return number(await commandArgs(this.client, encodedArgs(["LPUSH", key], this.client.codec, elements)));
  }

  /**
   * Adds items at the end of a list, in the order you name them.
   *
   * @param key - The list. It is created when it does not exist.
   * @param element - The first item to add.
   * @param elements - More items.
   * @returns The length of the list after the change.
   *
   * @example Hand photos to a resize script, first come first served
   * ```ts
   * await client.lists.rpush("photos-to-resize", "beach.jpg", "sunset.jpg");
   * ```
   */
  rpush(key: string, element: unknown, ...elements: unknown[]): Promise<number>;
  rpush(key: string, ...elements: unknown[]): Promise<number> {
    return this.rpushMany(key, elements);
  }

  /**
   * Adds the items of an array at the end of a list, in the same order.
   *
   * Use this instead of spreading a long array into {@link ListStore.rpush}.
   *
   * @param key - The list. It is created when it does not exist.
   * @param elements - At least one item.
   * @returns The length of the list after the change.
   * @throws `TypeError` when the array is empty.
   *
   * @example Add a whole folder at once
   * ```ts
   * await client.lists.rpushMany("photos-to-resize", photoNames);
   * ```
   */
  async rpushMany(key: string, elements: readonly unknown[]): Promise<number> {
    return number(await commandArgs(this.client, encodedArgs(["RPUSH", key], this.client.codec, elements)));
  }

  /**
   * Takes items from the front of a list and removes them.
   *
   * @typeParam T - The type of the items. It is not checked at run time.
   * @param key - The list.
   * @param count - Take up to this many and return an array. Left out: take one and return it
   *   alone.
   * @returns The item, or an array when `count` is given. `null` when the list does not exist or is
   *   empty.
   *
   * @example Take the next photo
   * ```ts
   * const photo = await client.lists.lpop<string>("photos-to-resize");
   * if (photo != null) await resizePhoto(String(photo));
   * ```
   */
  async lpop<T = unknown>(key: string, count?: number): Promise<T | (T | null)[] | null> {
    const response = await this.client.command("LPOP", key, ...(count == null ? [] : [count]));
    return Array.isArray(response)
      ? mapArray(response, "LPOP", (item) => decode<T>(this.client.codec, item))
      : decode<T>(this.client.codec, response);
  }

  /**
   * Takes items from the end of a list and removes them.
   *
   * @typeParam T - The type of the items. It is not checked at run time.
   * @param key - The list.
   * @param count - Take up to this many and return an array. Left out: take one and return it
   *   alone.
   * @returns The item, or an array when `count` is given. `null` when the list does not exist or is
   *   empty.
   *
   * @example Undo the last drawing step
   * ```ts
   * const step = await client.lists.rpop<{ tool: string }>("drawing:88:steps");
   * ```
   */
  async rpop<T = unknown>(key: string, count?: number): Promise<T | (T | null)[] | null> {
    const response = await this.client.command("RPOP", key, ...(count == null ? [] : [count]));
    return Array.isArray(response)
      ? mapArray(response, "RPOP", (item) => decode<T>(this.client.codec, item))
      : decode<T>(this.client.codec, response);
  }

  /**
   * Reads a part of a list and leaves it in place.
   *
   * @typeParam T - The type of the items. It is not checked at run time.
   * @param key - The list.
   * @param start - First position, counted from 0. Negative counts from the end.
   * @param stop - Last position, included. `-1` is the last item.
   * @returns The items in order; empty when the list does not exist or the range is outside it.
   *
   * @example Show the five newest log lines
   * ```ts
   * const lines = await client.lists.lrange<string>("build:311:log", -5, -1);
   * ```
   */
  async lrange<T = unknown>(key: string, start: number, stop: number): Promise<(T | null)[]> {
    return mapArray(
      await this.client.command("LRANGE", key, start, stop),
      "LRANGE",
      (item) => decode<T>(this.client.codec, item)
    );
  }

  /**
   * Counts the items of a list.
   *
   * @param key - The list.
   * @returns The length; 0 when the list does not exist.
   *
   * @example Watch how much is waiting
   * ```ts
   * const waiting = await client.lists.llen("photos-to-resize");
   * ```
   */
  async llen(key: string): Promise<number> {
    return number(await this.client.command("LLEN", key));
  }

  /**
   * Reads one item by its position and leaves it in place.
   *
   * @typeParam T - The type of the item. It is not checked at run time.
   * @param key - The list.
   * @param index - The position, counted from 0. `-1` is the last item.
   * @returns The item, or `null` when there is none at that position.
   *
   * @example Show who is next without calling them
   * ```ts
   * const next = await client.lists.lindex<string>("waiting-room", 0);
   * ```
   */
  async lindex<T = unknown>(key: string, index: number): Promise<T | null> {
    return decode<T>(this.client.codec, await this.client.command("LINDEX", key, index));
  }

  /**
   * Replaces the item at a position.
   *
   * @param key - The list.
   * @param index - The position, counted from 0. `-1` is the last item.
   * @param element - The new item.
   * @returns `true` when replaced.
   * @throws {@link FerricStoreError} when the list does not exist or the position is outside it.
   *
   * @example Correct the last entry
   * ```ts
   * await client.lists.lset("drawing:88:steps", -1, { tool: "brush", width: 4 });
   * ```
   */
  async lset(key: string, index: number, element: unknown): Promise<boolean> {
    return okResponse(await this.client.command("LSET", key, index, encode(this.client.codec, element)));
  }

  /**
   * Removes items that equal a value.
   *
   * The comparison is on encoded bytes, so with {@link JsonCodec} an object must have the same
   * fields in the same order.
   *
   * @param key - The list.
   * @param count - How many to remove: a positive number from the front, a negative one from the
   *   end, 0 for all.
   * @param element - The value to remove.
   * @returns How many items were removed.
   *
   * @example Take a photo out of the queue
   * ```ts
   * const removed = await client.lists.lrem("photos-to-resize", 0, "beach.jpg");
   * ```
   */
  async lrem(key: string, count: number, element: unknown): Promise<number> {
    return number(await this.client.command("LREM", key, count, encode(this.client.codec, element)));
  }

  /**
   * Keeps a part of a list and removes the rest.
   *
   * Together with {@link ListStore.lpush} this keeps a list at a maximum length.
   *
   * @param key - The list.
   * @param start - First position to keep, counted from 0. Negative counts from the end.
   * @param stop - Last position to keep, included.
   * @returns `true` when done.
   *
   * @example Keep the last thousand log lines
   * ```ts
   * await client.lists.ltrim("build:311:log", -1000, -1);
   * ```
   */
  async ltrim(key: string, start: number, stop: number): Promise<boolean> {
    return okResponse(await this.client.command("LTRIM", key, start, stop));
  }

  /**
   * Finds the position of a value in a list.
   *
   * @param key - The list.
   * @param element - The value to find, compared on its encoded bytes.
   * @param options - `rank` picks which match: 1 the first, 2 the second, -1 the last; 0 is
   *   refused. `count` returns that many positions, 0 for all. `maxlen` looks at this many items
   *   only.
   * @returns The position, or `null` when there is none. With `count`, an array, empty when nothing
   *   matches.
   *
   * @example Tell a caller their place in the line
   * ```ts
   * const position = await client.lists.lpos("waiting-room", "user-42");
   * if (typeof position === "number") console.log(`${position} people are before you`);
   * ```
   */
  async lpos(
    key: string,
    element: unknown,
    options: { rank?: number; count?: number; maxlen?: number } = {}
  ): Promise<number | number[] | null> {
    const args: CommandArgument[] = ["LPOS", key, encode(this.client.codec, element)];
    const rank = ownOption(options, "rank");
    const count = ownOption(options, "count");
    const maxlen = ownOption(options, "maxlen");
    if (rank != null) args.push("RANK", rank);
    if (count != null) args.push("COUNT", count);
    if (maxlen != null) args.push("MAXLEN", maxlen);
    const response = await commandArgs(this.client, args);
    return count == null
      ? response == null ? null : number(response)
      : mapArray(response, "LPOS", number);
  }

  /**
   * Puts an item before or after another one.
   *
   * @param key - The list.
   * @param where - `"BEFORE"` or `"AFTER"` the pivot.
   * @param pivot - The item to look for. The first match from the front counts.
   * @param element - The item to insert.
   * @returns The new length, -1 when the pivot is not in the list, and 0 when the list does not
   *   exist.
   *
   * @example Add a stop to a delivery route
   * ```ts
   * await client.lists.linsert("route:van-3", "AFTER", "stop-lisbon", "stop-sintra");
   * ```
   */
  async linsert(
    key: string,
    where: "BEFORE" | "AFTER",
    pivot: unknown,
    element: unknown
  ): Promise<number> {
    return number(await this.client.command(
      "LINSERT",
      key,
      where,
      encode(this.client.codec, pivot),
      encode(this.client.codec, element)
    ));
  }

  /**
   * Takes an item from one list and adds it to another, as one atomic step, so it is never in
   * neither.
   *
   * Both lists must live on one shard: give them the same hash tag, the part in braces.
   *
   * @typeParam T - The type of the item. It is not checked at run time.
   * @param source - The list to take from.
   * @param destination - The list to add to. It may be the same list, to rotate it.
   * @param from - `"LEFT"` takes from the front, `"RIGHT"` from the end.
   * @param to - `"LEFT"` adds at the front, `"RIGHT"` at the end.
   * @returns The moved item, or `null` when the source is empty.
   * @throws {@link FerricStoreError} when the lists are on different shards.
   *
   * @example Keep an item in sight while a script works on it
   * ```ts
   * const photo = await client.lists.lmove<string>("{photos}:waiting", "{photos}:working", "LEFT", "RIGHT");
   * if (photo != null) {
   *   await resizePhoto(photo);
   *   await client.lists.lrem("{photos}:working", 1, photo);
   * }
   * ```
   */
  async lmove<T = unknown>(
    source: string,
    destination: string,
    from: "LEFT" | "RIGHT",
    to: "LEFT" | "RIGHT"
  ): Promise<T | null> {
    return decode<T>(this.client.codec, await this.client.command("LMOVE", source, destination, from, to));
  }

  /**
   * Moves the last item of one list to the front of another, as one atomic step. It is
   * {@link ListStore.lmove} from `"RIGHT"` to `"LEFT"`.
   *
   * @typeParam T - The type of the item. It is not checked at run time.
   * @param source - The list to take from.
   * @param destination - The list to add to. Both must live on one shard.
   * @returns The moved item, or `null` when the source is empty.
   * @throws {@link FerricStoreError} when the lists are on different shards.
   *
   * @example Move a finished step to the archive
   * ```ts
   * await client.lists.rpoplpush("{drawing:88}:steps", "{drawing:88}:undone");
   * ```
   */
  async rpoplpush<T = unknown>(source: string, destination: string): Promise<T | null> {
    return decode<T>(this.client.codec, await this.client.command("RPOPLPUSH", source, destination));
  }

  /**
   * Adds items at the front of a list only when the list already exists.
   *
   * @param key - The list.
   * @param element - The first item to add.
   * @param elements - More items.
   * @returns The length after the change, or 0 when the list does not exist and nothing was added.
   *
   * @example Add to a user's feed only when it was built before
   * ```ts
   * await client.lists.lpushx("feed:user-42", "post-991");
   * ```
   */
  lpushx(key: string, element: unknown, ...elements: unknown[]): Promise<number>;
  lpushx(key: string, ...elements: unknown[]): Promise<number> {
    return this.lpushxMany(key, elements);
  }

  /**
   * Adds the items of an array at the front of a list only when the list already exists.
   *
   * @param key - The list.
   * @param elements - At least one item. The last one ends up first.
   * @returns The length after the change, or 0 when the list does not exist and nothing was added.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * await client.lists.lpushxMany("feed:user-42", ["post-991", "post-992"]);
   * ```
   */
  async lpushxMany(key: string, elements: readonly unknown[]): Promise<number> {
    return number(await commandArgs(this.client, encodedArgs(["LPUSHX", key], this.client.codec, elements)));
  }

  /**
   * Adds items at the end of a list only when the list already exists.
   *
   * @param key - The list.
   * @param element - The first item to add.
   * @param elements - More items.
   * @returns The length after the change, or 0 when the list does not exist and nothing was added.
   *
   * @example Append to the log of a build that is still running
   * ```ts
   * await client.lists.rpushx("build:311:log", "tests passed");
   * ```
   */
  rpushx(key: string, element: unknown, ...elements: unknown[]): Promise<number>;
  rpushx(key: string, ...elements: unknown[]): Promise<number> {
    return this.rpushxMany(key, elements);
  }

  /**
   * Adds the items of an array at the end of a list only when the list already exists.
   *
   * @param key - The list.
   * @param elements - At least one item.
   * @returns The length after the change, or 0 when the list does not exist and nothing was added.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * await client.lists.rpushxMany("build:311:log", ["tests passed", "package built"]);
   * ```
   */
  async rpushxMany(key: string, elements: readonly unknown[]): Promise<number> {
    return number(await commandArgs(this.client, encodedArgs(["RPUSHX", key], this.client.codec, elements)));
  }

  /**
   * Waits for an item at the front of one of several lists, then takes it.
   *
   * The connection is busy while it waits, so give a waiting loop its own client. Not usable in a
   * pipeline.
   *
   * @param keys - At least one list. The first one that has an item wins.
   * @param timeoutSeconds - How long to wait, in seconds; fractions work. 0 waits without end.
   * @returns `[key, item]`, or `null` when the time ran out.
   * @throws `TypeError` when `keys` is empty.
   *
   * @example Resize photos as they arrive, urgent ones first
   * ```ts
   * const next = await client.lists.blpop(["photos:urgent", "photos:normal"], 5);
   * if (Array.isArray(next)) await resizePhoto(String(next[1]));
   * ```
   */
  async blpop(keys: string[], timeoutSeconds: number): Promise<unknown> {
    requireNonEmpty(keys, "BLPOP", "key");
    return decodeBlockingListPop(
      this.client.codec,
      await commandArgs(this.client, concatArgs(["BLPOP"], keys, [timeoutSeconds]))
    );
  }

  /**
   * Waits for an item at the end of one of several lists, then takes it. See
   * {@link ListStore.blpop}.
   *
   * @param keys - At least one list. The first one that has an item wins.
   * @param timeoutSeconds - How long to wait, in seconds; fractions work. 0 waits without end.
   * @returns `[key, item]`, or `null` when the time ran out.
   * @throws `TypeError` when `keys` is empty.
   *
   * @example Take the newest message as soon as there is one
   * ```ts
   * const newest = await client.lists.brpop(["chat:5:incoming"], 30);
   * ```
   */
  async brpop(keys: string[], timeoutSeconds: number): Promise<unknown> {
    requireNonEmpty(keys, "BRPOP", "key");
    return decodeBlockingListPop(
      this.client.codec,
      await commandArgs(this.client, concatArgs(["BRPOP"], keys, [timeoutSeconds]))
    );
  }

  /**
   * Waits for an item in one list, then moves it to another as one atomic step.
   *
   * Both lists must live on one shard. The connection is busy while it waits, so give a waiting
   * loop its own client.
   *
   * @typeParam T - The type of the item. It is not checked at run time.
   * @param source - The list to take from.
   * @param destination - The list to add to.
   * @param from - `"LEFT"` takes from the front, `"RIGHT"` from the end.
   * @param to - `"LEFT"` adds at the front, `"RIGHT"` at the end.
   * @param timeoutSeconds - How long to wait, in seconds; fractions work. 0 waits without end.
   * @returns The moved item, or `null` when the time ran out.
   *
   * @example Wait for the next photo and keep it in a working list
   * ```ts
   * const photo = await client.lists.blmove<string>(
   *   "{photos}:waiting", "{photos}:working", "LEFT", "RIGHT", 5
   * );
   * ```
   */
  async blmove<T = unknown>(
    source: string,
    destination: string,
    from: "LEFT" | "RIGHT",
    to: "LEFT" | "RIGHT",
    timeoutSeconds: number
  ): Promise<T | null> {
    return decode<T>(
      this.client.codec,
      await this.client.command("BLMOVE", source, destination, from, to, timeoutSeconds)
    );
  }

  /**
   * Waits for items in one of several lists, then takes several from the first one that has any.
   *
   * @param timeoutSeconds - How long to wait, in seconds; fractions work. 0 waits without end.
   * @param keys - At least one list. Lists are tried in this order.
   * @param from - `"LEFT"` takes from the front, `"RIGHT"` from the end.
   * @param options - `count` is how many items to take at most. Left out: one.
   * @returns `[key, items]`, or `null` when the time ran out.
   * @throws `TypeError` when `keys` is empty.
   *
   * @example Send e-mails in groups of fifty
   * ```ts
   * const batch = await client.lists.blmpop(5, ["emails:invoices", "emails:news"], "LEFT", { count: 50 });
   * if (Array.isArray(batch)) console.log(`sending from ${String(batch[0])}`);
   * ```
   */
  async blmpop(
    timeoutSeconds: number,
    keys: string[],
    from: "LEFT" | "RIGHT",
    options: { count?: number } = {}
  ): Promise<unknown> {
    requireNonEmpty(keys, "BLMPOP", "key");
    const count = ownOption(options, "count");
    return decodeBlockingListMPop(
      this.client.codec,
      await commandArgs(this.client, concatArgs(
        ["BLMPOP", timeoutSeconds, keys.length],
        keys,
        [from],
        count == null ? [] : ["COUNT", count]
      ))
    );
  }
}
