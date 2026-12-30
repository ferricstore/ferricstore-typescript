import { Buffer } from "node:buffer";
import { infoText, ruleArgs } from "./client-helpers.js";
import type { FerricStoreClientOptions } from "./client-options.js";
import {
  bgsaveResponse,
  clientNameResponse,
  concatCommandArgs,
  fetchOrComputeCompletionToken,
  unsupportedClientCaching,
  unsupportedClientTracking
} from "./client-core-helpers.js";
import {
  append,
  arrayResponse,
  booleanResponse,
  integer,
  okResponse,
  textResponse,
  type Command,
  type CommandArgument
} from "./internal.js";
import type { CommandExecutor } from "./adapters.js";
import { FerricStoreTemporaryLoginClient } from "./client-temporary-logins.js";
import {
  BloomFilterStore,
  CountMinSketchStore,
  CuckooFilterStore,
  TDigestStore,
  TopKStore
} from "./modules.js";
import {
  BitmapStore,
  GeoStore,
  HashStore,
  HyperLogLogStore,
  KeyValueStore,
  ListStore,
  SetStore,
  SortedSetStore,
  StreamStore
} from "./store.js";
import { fetchOrComputeResultFromResp, keyInfoFromResp, rateLimitResultFromResp, type FetchOrComputeResult, type KeyInfo, type RateLimitResult } from "./types.js";

/**
 * The stores and the general server commands of a client: configuration, users, publishing, locks,
 * rate limits and a cache that computes a value once.
 *
 * You reach these members through {@link FerricStoreClient}. {@link ping}, {@link auth}, and the
 * `acl…` methods work on `ferricstore2`; the key-value stores and legacy Redis/admin helpers are
 * retained for semver compatibility and are not supported by `ferricstore2`.
 *
 * @example Use one client for values, locks and counters
 * ```ts
 * await client.kv.set("price:book-7", "12.50");
 * if (await client.lock("lock:nightly-report", "worker-1", 60_000)) {
 *   console.log("this worker makes the report");
 * }
 * ```
 */
export class FerricStoreClientCore extends FerricStoreTemporaryLoginClient {
  /**
   * Whether the server knows the short answer to {@link FerricStoreClient.extendLease}: found out
   * at the first call. For the SDK's own use.
   */
  protected extendLeaseOkResponseSupport?: boolean | "probing";
  /**
   * One bit per number, for yes-or-no facts about many users. Legacy key-value store retained for
   * compatibility; not supported by `ferricstore2`.
   */
  readonly bitmap: BitmapStore;
  /**
   * Bloom filters: "have I probably seen this before?" in very little memory. Legacy key-value
   * store retained for compatibility; not supported by `ferricstore2`.
   */
  readonly bloom: BloomFilterStore;
  /**
   * Count-min sketches: rough counts of very many different items. Legacy key-value store retained
   * for compatibility; not supported by `ferricstore2`.
   */
  readonly cms: CountMinSketchStore;
  /**
   * Cuckoo filters: like Bloom filters, but items can be removed. Legacy key-value store retained
   * for compatibility; not supported by `ferricstore2`.
   */
  readonly cuckoo: CuckooFilterStore;
  /**
   * Places on the map, and searches such as "within 5 km". Legacy key-value store retained for
   * compatibility; not supported by `ferricstore2`.
   */
  readonly geo: GeoStore;
  /**
   * Records with named fields that can be read and written one by one. Legacy key-value store
   * retained for compatibility; not supported by `ferricstore2`.
   */
  readonly hash: HashStore;
  /**
   * Rough counts of different visitors or items, in a fixed small size. Legacy key-value store
   * retained for compatibility; not supported by `ferricstore2`.
   */
  readonly hyperloglog: HyperLogLogStore;
  /**
   * Plain values under a key, with expiry and counters. Legacy key-value store retained for
   * compatibility; not supported by `ferricstore2`.
   */
  readonly kv: KeyValueStore;
  /**
   * Ordered lists you can push to and pop from at both ends. Legacy key-value store retained for
   * compatibility; not supported by `ferricstore2`.
   */
  readonly lists: ListStore;
  /**
   * Unordered groups of different members, with union and intersection. Legacy key-value store
   * retained for compatibility; not supported by `ferricstore2`.
   */
  readonly sets: SetStore;
  /**
   * Append-only logs of events, with consumer groups. Legacy key-value store retained for
   * compatibility; not supported by `ferricstore2`.
   */
  readonly stream: StreamStore;
  /**
   * Estimated percentiles, such as the slowest 1% of requests. Legacy key-value store retained for
   * compatibility; not supported by `ferricstore2`.
   */
  readonly tdigest: TDigestStore;
  /**
   * The most frequent items of a busy feed. Legacy key-value store retained for compatibility; not
   * supported by `ferricstore2`.
   */
  readonly topk: TopKStore;
  /**
   * Members ordered by a score, for leaderboards and time-ordered lists. Legacy key-value store
   * retained for compatibility; not supported by `ferricstore2`.
   */
  readonly zset: SortedSetStore;

  /**
   * Wraps an executor you made yourself and sets up the stores. Most programs use
   * {@link FerricStoreClient.fromUrl}.
   *
   * @param executor - The connection, pool or test double that sends the commands. The client
   *   closes it.
   * @param options - Codec, batching and waiting rules.
   * @throws `TypeError` when a limit is not a positive whole number.
   */
  constructor(executor: CommandExecutor, options: FerricStoreClientOptions = {}) {
    super(executor, options);
    this.bitmap = new BitmapStore(this);
    this.bloom = new BloomFilterStore(this);
    this.cms = new CountMinSketchStore(this);
    this.cuckoo = new CuckooFilterStore(this);
    this.geo = new GeoStore(this);
    this.hash = new HashStore(this);
    this.hyperloglog = new HyperLogLogStore(this);
    this.kv = new KeyValueStore(this);
    this.lists = new ListStore(this);
    this.sets = new SetStore(this);
    this.stream = new StreamStore(this);
    this.tdigest = new TDigestStore(this);
    this.topk = new TopKStore(this);
    this.zset = new SortedSetStore(this);
  }
  /**
   * Checks that the server answers. Both FerricStore and ferricstore2 have it.
   *
   * It says that the connection works, not that the server can write.
   *
   * @param message - Text the server sends back. Left out: it answers `PONG`.
   * @returns A `Buffer` with `PONG` or your message.
   * @throws {@link ConnectionClosedError} when the server cannot be reached.
   *
   * @example A readiness check for a web service
   * ```ts
   * async function ready(): Promise<boolean> {
   *   try {
   *     return String(await client.ping()) === "PONG";
   *   } catch {
   *     return false;
   *   }
   * }
   * ```
   */
  async ping(message?: CommandArgument): Promise<unknown> {
    return await this.command("PING", ...(message == null ? [] : [message]));
  }

  /**
   * Sends a message and gets the same bytes back, to test a connection with your own data.
   *
   * Legacy compatibility command; `ferricstore2` supports {@link ping} instead.
   *
   * @param message - What to send.
   * @returns A `Buffer` with the same bytes.
   *
   * @example Check that non-ASCII text survives the trip
   * ```ts
   * console.log(String(await client.echo("Grüße"))); // "Grüße"
   * ```
   */
  async echo(message: CommandArgument): Promise<unknown> {
    return await this.command("ECHO", message);
  }

  /**
   * Reads the server's report about itself as text: version, uptime, memory, clients and more.
   *
   * Legacy compatibility command not supported by `ferricstore2`; use {@link capabilities}.
   *
   * @param section - One part, such as `server`, `memory` or `clients`. Left out: all of them.
   * @returns Lines of `name:value` under headings that start with `#`.
   *
   * @example Print the server's version
   * ```ts
   * const info = await client.serverInfo("server");
   * console.log(/ferricstore_version:(\S+)/.exec(info)?.[1]);
   * ```
   */
  async serverInfo(section?: string): Promise<string> {
    return textResponse(await this.command("INFO", ...(section == null ? [] : [section])), "INFO");
  }

  /**
   * Reads the server settings whose name matches a pattern.
   *
   * Legacy compatibility command; `ferricstore2` is configured with command-line options.
   *
   * @param pattern - A name such as `maxmemory`, or a pattern with `*`.
   * @returns A flat array of `Buffer`: name, value, name, value. It is empty when nothing matches.
   *
   * @example Read the memory limit
   * ```ts
   * const [, limit] = await client.configGet("maxmemory") as Buffer[];
   * console.log(`memory limit: ${String(limit)} bytes`);
   * ```
   */
  async configGet(pattern: string): Promise<unknown> {
    return await this.command("CONFIG", "GET", pattern);
  }

  /**
   * Changes a server setting while the server runs.
   *
   * The change is lost at a restart unless you call {@link configRewrite}. Legacy compatibility
   * command; not supported by `ferricstore2`.
   *
   * @param key - The setting's name.
   * @param value - The new value.
   * @param options - `local: true` changes only the node you are connected to. Left out: the
   *   setting is a cluster-wide one.
   * @returns `true` when the server accepted it.
   * @throws {@link FerricStoreError} for an unknown setting or a value it does not take.
   *
   * @example Record every command that takes longer than 10 ms
   * ```ts
   * await client.configSet("slowlog-log-slower-than", 10_000); // microseconds
   * ```
   */
  async configSet(key: string, value: CommandArgument, options: { local?: boolean } = {}): Promise<boolean> {
    return okResponse(await this.command("CONFIG", "SET", ...(options.local === true ? ["LOCAL"] : []), key, value));
  }

  /**
   * Reads a setting that belongs to one node only, such as its log level.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @param key - The setting's name.
   * @returns A `Buffer` array of name and value.
   *
   * @example Check the log level of this node
   * ```ts
   * const [, level] = await client.configGetLocal("log_level") as Buffer[];
   * console.log(String(level)); // "info"
   * ```
   */
  async configGetLocal(key: string): Promise<unknown> {
    return await this.command("CONFIG", "GET", "LOCAL", key);
  }

  /**
   * Sets the server's counters back to zero and empties the slow log.
   *
   * Do it before a load test, so the numbers cover only the test. Legacy compatibility command;
   * not supported by `ferricstore2`.
   *
   * @returns `true` when it is done.
   *
   * @example Start a measurement from zero
   * ```ts
   * await client.configResetStat();
   * ```
   */
  async configResetStat(): Promise<boolean> {
    return okResponse(await this.command("CONFIG", "RESETSTAT"));
  }

  /**
   * Saves the current settings, so changes made with {@link configSet} are still there after a
   * restart.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns `true` when the settings are saved.
   * @throws {@link FerricStoreError} when the server cannot write its settings file.
   *
   * @example Change a setting for good
   * ```ts
   * await client.configSet("slowlog-log-slower-than", 10_000);
   * await client.configRewrite();
   * ```
   */
  async configRewrite(): Promise<boolean> {
    return okResponse(await this.command("CONFIG", "REWRITE"));
  }

  /**
   * Reads the commands that took longest to run.
   *
   * A command is recorded when it takes longer than the setting `slowlog-log-slower-than`. Legacy
   * compatibility command; not supported by `ferricstore2`.
   *
   * @param count - How many entries to read, newest first. Left out: all that are kept, 128 by
   *   default.
   * @returns One entry per command: `[id, time in µs, duration in µs, command]`.
   *
   * @example Show what was slow
   * ```ts
   * for (const [, , micros, command] of await client.slowlogGet(10) as [number, number, number, Buffer[]][]) {
   *   console.log(`${micros / 1000} ms`, command.map(String).join(" "));
   * }
   * ```
   */
  async slowlogGet(count?: number): Promise<unknown[]> {
    return arrayResponse(await this.command("SLOWLOG", "GET", ...(count == null ? [] : [count])));
  }

  /**
   * Counts the entries in the slow log.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns The number of entries now kept.
   *
   * @example Warn when slow commands pile up
   * ```ts
   * if (await client.slowlogLen() > 100) console.warn("many slow commands, look at the slow log");
   * ```
   */
  async slowlogLen(): Promise<number> {
    return integer(await this.command("SLOWLOG", "LEN"));
  }

  /**
   * Empties the slow log.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns `true` when it is empty.
   *
   * @example Clear the log after fixing a slow query
   * ```ts
   * await client.slowlogReset();
   * ```
   */
  async slowlogReset(): Promise<boolean> {
    return okResponse(await this.command("SLOWLOG", "RESET"));
  }

  /**
   * Lists every command the server knows, with its number of arguments and where its keys are.
   *
   * Legacy compatibility command; not supported by `ferricstore2`. {@link commandInfo} reads the
   * same for a few names.
   *
   * @returns One entry per command: `[name, arity, flags, first key, last key, step]`. A negative
   *   arity means "at least that many".
   *
   * @example Collect the commands that only read
   * ```ts
   * const commands = await client.commandMetadata() as [Buffer, number, Buffer[], number, number, number][];
   * const readers = commands.filter(([, , flags]) => flags.some((flag) => String(flag) === "readonly"));
   * console.log(readers.length);
   * ```
   */
  async commandMetadata(): Promise<unknown> {
    return await this.command("COMMAND");
  }

  /**
   * Counts the commands the server knows.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns The number of commands.
   *
   * @example Compare two servers after an upgrade
   * ```ts
   * console.log(`${await client.commandCount()} commands`);
   * ```
   */
  async commandCount(): Promise<number> {
    return integer(await this.command("COMMAND", "COUNT"));
  }

  /**
   * Lists the names of all commands the server knows.
   *
   * Use it to find out whether a server is new enough for a command. Legacy compatibility command;
   * not supported by `ferricstore2`.
   *
   * @returns The names in lower case, as `Buffer`.
   *
   * @example Check for a command before using it
   * ```ts
   * const names = new Set((await client.commandList()).map(String));
   * if (!names.has("ratelimit.add")) throw new Error("this server has no rate limiter");
   * ```
   */
  async commandList(): Promise<unknown[]> {
    return arrayResponse(await this.command("COMMAND", "LIST"));
  }

  /**
   * Reads the number of arguments, the flags and the key positions of some commands.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @param names - At least one command name. Upper and lower case mean the same.
   * @returns One entry per name, in the same order, with `null` for a command the server does not
   *   know.
   * @throws {@link InvalidCommandError} when no name is given.
   *
   * @example Find out whether a command writes
   * ```ts
   * const [set] = await client.commandInfo("SET") as [[Buffer, number, Buffer[]]];
   * console.log(set[2].map(String)); // ["write", "denyoom"]
   * ```
   */
  async commandInfo(...names: string[]): Promise<unknown[]> {
    return arrayResponse(await this.commandArgs(concatCommandArgs(["COMMAND", "INFO"], names)));
  }

  /**
   * Reads the server's one-line description of some commands.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @param names - At least one command name.
   * @returns A flat array: a name, then an array with its description, and so on.
   *
   * @example Look a command up
   * ```ts
   * const [name, [summary]] = await client.commandDocs("GET") as [Buffer, [Buffer]];
   * console.log(`${String(name)}: ${String(summary)}`);
   * ```
   */
  async commandDocs(...names: string[]): Promise<unknown> {
    return await this.commandArgs(concatCommandArgs(["COMMAND", "DOCS"], names));
  }

  /**
   * Tells which of a command's arguments are keys, without running the command.
   *
   * Use it in a proxy or an access check that must know what a command touches. Legacy
   * compatibility command; not supported by `ferricstore2`.
   *
   * @param command - The whole command, as an array of name and arguments.
   * @returns The keys, as `Buffer`. The array is empty for a command without keys.
   * @throws {@link FerricStoreError} when the server does not know the command.
   *
   * @example See what a command would touch
   * ```ts
   * const keys = await client.commandGetKeys(["MSET", "price:1", "9", "price:2", "12"]);
   * console.log(keys.map(String)); // ["price:1", "price:2"]
   * ```
   */
  async commandGetKeys(command: Command): Promise<unknown[]> {
    return arrayResponse(await this.commandArgs(concatCommandArgs(["COMMAND", "GETKEYS"], command)));
  }

  /**
   * Reads the number the server gave to this connection.
   *
   * A reconnecting client gets a new number with each new connection. Legacy compatibility command;
   * not supported by `ferricstore2`.
   *
   * @returns The connection's number.
   *
   * @example Write it to your log, to match it with the server's
   * ```ts
   * console.log(`connection ${await client.clientId()}`);
   * ```
   */
  async clientId(): Promise<number> {
    return integer(await this.command("CLIENT", "ID"));
  }

  /**
   * Names this connection, so an operator can tell which program it belongs to.
   *
   * It works only on a client built on one fixed connection. Clients from
   * {@link FerricStoreClient.fromUrl} reconnect by themselves and would lose the name: give them
   * `nativeOptions.clientName` instead.
   *
   * @param name - The name to show, without spaces.
   * @returns `true` when the name is set.
   * @throws {@link InvalidCommandError} on a reconnecting or cluster client.
   *
   * @example Name the connections of a service
   * ```ts
   * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388", {
   *   nativeOptions: { clientName: "billing-api" }
   * });
   * ```
   */
  async clientSetName(name: string): Promise<boolean> {
    return okResponse(await this.command("CLIENT", "SETNAME", name));
  }

  /**
   * Reads the name of this connection.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns The name, `ferricstore-typescript` by default, or `null` when it has none.
   *
   * @example Check the name an operator will see
   * ```ts
   * console.log(await client.clientGetName());
   * ```
   */
  async clientGetName(): Promise<string | null> {
    return clientNameResponse(await this.command("CLIENT", "GETNAME"));
  }

  /**
   * Describes this connection: user, address, protocol and name.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns One line of `name=value` pairs separated by spaces.
   *
   * @example Check which user this service is signed in as
   * ```ts
   * const user = /username=(\S+)/.exec(await client.clientInfo())?.[1];
   * console.log(user);
   * ```
   */
  async clientInfo(): Promise<string> {
    return infoText(await this.command("CLIENT", "INFO"));
  }

  /**
   * Describes this connection in the line format of a client list.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @param options - `type` is the kind of connection; every kind but `normal` gives an empty text.
   *   Left out: `normal`.
   * @returns One line with `id`, `addr`, `name` and `age`.
   * @throws {@link FerricStoreError} for a type the server does not know.
   *
   * @example Show the address the server sees
   * ```ts
   * console.log(/addr=(\S+)/.exec(await client.clientList())?.[1]);
   * ```
   */
  async clientList(options: { type?: string } = {}): Promise<string> {
    return textResponse(
      await this.command("CLIENT", "LIST", ...(options.type == null ? [] : ["TYPE", options.type])),
      "CLIENT LIST"
    );
  }

  /**
   * Always fails: FerricStore's native protocol has no key tracking for client-side caches.
   *
   * Listen to server events instead, with the native command `SUBSCRIBE_EVENTS`.
   *
   * @param _mode - Not used.
   * @param _options - Not used.
   * @returns Never.
   * @throws {@link InvalidCommandError} always.
   *
   * @example What you get
   * ```ts
   * await client.clientTracking("ON").catch((error: Error) => console.log(error.message));
   * ```
   */
  async clientTracking(_mode: "ON" | "OFF", _options: {
    redirect?: number;
    prefixes?: string[];
    bcast?: boolean;
    optin?: boolean;
    optout?: boolean;
    noloop?: boolean;
  } = {}): Promise<boolean> {
    void _mode;
    void _options;
    return unsupportedClientTracking();
  }

  /**
   * Always fails: it belongs to key tracking, which FerricStore's native protocol does not have.
   *
   * @param _mode - Not used.
   * @returns Never.
   * @throws {@link InvalidCommandError} always.
   *
   * @example What you get
   * ```ts
   * await client.clientCaching("YES").catch((error: Error) => console.log(error.message));
   * ```
   */
  async clientCaching(_mode: "YES" | "NO"): Promise<boolean> {
    void _mode;
    return unsupportedClientCaching();
  }

  /**
   * Reports that key tracking is off, and which command replaces it.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns An object with `enabled: false` and `replacement`, the native command to use instead.
   *
   * @example Show the server's answer
   * ```ts
   * console.log(await client.clientTrackingInfo());
   * ```
   */
  async clientTrackingInfo(): Promise<unknown> {
    return await this.command("CLIENT", "TRACKINGINFO");
  }

  /**
   * Reads the connection that tracking messages are sent to. There is no tracking, so the answer is
   * always 0.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns `0`.
   *
   * @example Show the server's answer
   * ```ts
   * console.log(await client.clientGetRedir()); // 0
   * ```
   */
  async clientGetRedir(): Promise<number> {
    return integer(await this.command("CLIENT", "GETREDIR"));
  }

  /**
   * Accepted for compatibility with older tools; it does nothing.
   *
   * FerricStore writes every change to disk before it answers, so there is no snapshot to take.
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns `true`.
   *
   * @example In a script that expects the command to exist
   * ```ts
   * await client.save();
   * ```
   */
  async save(): Promise<boolean> {
    return okResponse(await this.command("SAVE"));
  }

  /**
   * Accepted for compatibility with older tools; it does nothing.
   *
   * FerricStore writes every change to disk before it answers, so there is no snapshot to take.
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns `true`.
   *
   * @example In a script that expects the command to exist
   * ```ts
   * await client.bgsave();
   * ```
   */
  async bgsave(): Promise<boolean> {
    return bgsaveResponse(await this.command("BGSAVE"));
  }

  /**
   * Returns the server's present time, because its data is always saved.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns Seconds since 1970.
   *
   * @example Compare the server's clock with yours
   * ```ts
   * const driftSeconds = Math.round(Date.now() / 1000) - await client.lastsave();
   * console.log(`clock difference: ${driftSeconds} s`);
   * ```
   */
  async lastsave(): Promise<number> {
    return integer(await this.command("LASTSAVE"));
  }

  /**
   * Returns the server's banner and version, drawn with text characters.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @param version - Accepted for compatibility with older tools.
   * @returns The text.
   *
   * @example Print the banner
   * ```ts
   * console.log(await client.lolwut());
   * ```
   */
  async lolwut(version?: number): Promise<string> {
    return textResponse(await this.command("LOLWUT", ...(version == null ? [] : ["VERSION", version])), "LOLWUT");
  }

  /**
   * Lists loaded server modules. FerricStore has none, so the list is empty.
   *
   * Its Bloom filters, sketches and the like are built in. Legacy compatibility command; not
   * supported by `ferricstore2`.
   *
   * @returns An empty array.
   *
   * @example In a tool that asks for modules first
   * ```ts
   * console.log((await client.moduleList()).length); // 0
   * ```
   */
  async moduleList(): Promise<unknown[]> {
    return arrayResponse(await this.command("MODULE", "LIST"));
  }

  /**
   * Sends a message to everyone who listens to a channel at this moment.
   *
   * Nothing is stored: a listener that is away misses the message. For work that must not be lost
   * create a Flow with {@link FerricStoreClient.create}. Legacy compatibility command; not
   * supported by `ferricstore2`.
   *
   * @param channel - The channel's name.
   * @param message - The bytes or text to send. The codec is not applied.
   * @returns How many listeners got it. `0` is normal when nobody listens.
   *
   * @example Tell the web servers that a price changed
   * ```ts
   * await client.kv.set("price:book-7", "11.00");
   * await client.publish("price-changed", "book-7");
   * ```
   */
  async publish(channel: string, message: CommandArgument): Promise<number> {
    return integer(await this.command("PUBLISH", channel, message));
  }

  /**
   * Lists the channels that have at least one listener.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @param pattern - A pattern such as `price-*`. Left out: all channels.
   * @returns The channel names, as `Buffer`.
   *
   * @example See which channels are in use
   * ```ts
   * console.log((await client.pubsubChannels("price-*")).map(String));
   * ```
   */
  async pubsubChannels(pattern?: string): Promise<unknown[]> {
    return arrayResponse(await this.command("PUBSUB", "CHANNELS", ...(pattern == null ? [] : [pattern])));
  }

  /**
   * Counts the listeners of some channels. Listeners that use a pattern are not counted.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @param channels - The channels to look at.
   * @returns A flat array: channel, count, channel, count.
   *
   * @example Warn when nobody listens
   * ```ts
   * const [, listeners] = await client.pubsubNumSub("price-changed");
   * if (Number(listeners) === 0) console.warn("no web server listens for price changes");
   * ```
   */
  async pubsubNumSub(...channels: string[]): Promise<unknown[]> {
    return arrayResponse(await this.commandArgs(concatCommandArgs(["PUBSUB", "NUMSUB"], channels)));
  }

  /**
   * Counts the patterns that clients are listening to.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @returns The number of patterns, over all clients.
   *
   * @example Watch for listeners that were never removed
   * ```ts
   * console.log(`${await client.pubsubNumPat()} pattern listeners`);
   * ```
   */
  async pubsubNumPat(): Promise<number> {
    return integer(await this.command("PUBSUB", "NUMPAT"));
  }

  /**
   * Sends a message to a shard channel, a separate set of channels from those of {@link publish}.
   *
   * A shard channel lives on the node that owns its name, so a busy one does not reach every node
   * of a cluster. A listener must have subscribed to the shard channel. Legacy compatibility
   * command; not supported by `ferricstore2`.
   *
   * @param channel - The shard channel's name.
   * @param message - The bytes or text to send. The codec is not applied.
   * @returns How many listeners got it.
   *
   * @example Send the moves of one game to its players
   * ```ts
   * await client.spublish("game:8812", JSON.stringify({ player: "white", move: "e4" }));
   * ```
   */
  async spublish(channel: string, message: CommandArgument): Promise<number> {
    return integer(await this.command("SPUBLISH", channel, message));
  }

  /**
   * Lists the shard channels that have at least one listener.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @param pattern - A pattern such as `game:*`. Left out: all shard channels.
   * @returns The channel names, as `Buffer`.
   *
   * @example Count the games people watch
   * ```ts
   * console.log((await client.pubsubShardChannels("game:*")).length);
   * ```
   */
  async pubsubShardChannels(pattern?: string): Promise<unknown[]> {
    return arrayResponse(await this.command("PUBSUB", "SHARDCHANNELS", ...(pattern == null ? [] : [pattern])));
  }

  /**
   * Counts the listeners of some shard channels.
   *
   * Legacy compatibility command; not supported by `ferricstore2`.
   *
   * @param channels - The shard channels to look at.
   * @returns A flat array: channel, count, channel, count.
   *
   * @example Count the people who watch one game
   * ```ts
   * const [, watchers] = await client.pubsubShardNumSub("game:8812");
   * console.log(`${Number(watchers)} watching`);
   * ```
   */
  async pubsubShardNumSub(...channels: string[]): Promise<unknown[]> {
    return arrayResponse(await this.commandArgs(concatCommandArgs(["PUBSUB", "SHARDNUMSUB"], channels)));
  }

  /**
   * Creates a server user or changes what an existing one may do. Both servers have it.
   *
   * Give each service its own user with only the commands and keys it needs. The rules add to what
   * the user already has; start with `reset` to begin from nothing.
   *
   * On FerricStore a key pattern names keys. ferricstore2 has no keys: there `~tenant-a*` names the
   * partitions whose Flows the user may touch.
   *
   * Set a password for `default` first. As soon as a second user is switched on, FerricStore
   * refuses new connections that bring no password, also those of programs that worked until then.
   * Changing a user also closes the connections that user has open; clients connect again by
   * themselves.
   *
   * @param username - The user to create or change.
   * @param rules - One rule per item, or a text with spaces between rules: `on`, `off`,
   *   `>password`, `nopass`, `+command`, `-command`, `+@read`, `~key-pattern`, `%R~key-pattern` for
   *   reading only.
   * @returns `true` when the rules are in force.
   * @throws {@link FerricStoreError} for a rule the server does not know. Nothing is changed then.
   *
   * @example A user that can only read reports
   * ```ts
   * const password = process.env.REPORTING_PASSWORD ?? "";
   * await client.aclSetUser("reporting", ["reset", "on", `>${password}`, "+@read", "+ping", "~report:*"]);
   * await client.aclSave();
   * ```
   */
  async aclSetUser(username: string, rules: string | readonly string[]): Promise<boolean> {
    return okResponse(
      await this.commandArgs(concatCommandArgs(["ACL", "SETUSER", username], ruleArgs(rules)))
    );
  }

  /**
   * Deletes server users. Both servers have it.
   *
   * The user `default` cannot be deleted; switch it off with the rule `off`.
   *
   * @param usernames - The users to delete.
   * @returns How many were deleted.
   * @throws {@link FerricStoreError} when `default` is among them. FerricStore also refuses a user
   *   that does not exist.
   *
   * @example Remove the user of a service that is gone
   * ```ts
   * await client.aclSetUser("old-importer", ["off"]); // stop it from signing in
   * await client.aclDelUser("old-importer");
   * await client.aclSave();
   * ```
   */
  async aclDelUser(...usernames: string[]): Promise<number> {
    return integer(await this.commandArgs(concatCommandArgs(["ACL", "DELUSER"], usernames)));
  }

  /**
   * Reads the rules of one server user. Both servers have it, but they answer in different shapes.
   *
   * @param username - The user to read.
   * @returns On FerricStore a flat array of name and value, empty for an unknown user. On
   *   ferricstore2 an object, `null` for an unknown user. Passwords appear only as hashes.
   *
   * @example Check a user's rules
   * ```ts
   * console.log(await client.aclGetUser("reporting"));
   * ```
   */
  async aclGetUser(username: string): Promise<unknown> {
    return await this.command("ACL", "GETUSER", username);
  }

  /**
   * Lists every server user with its rules as one line of text. Both servers have it.
   *
   * @returns One line per user, as `Buffer`, such as `user default on ~* &* +@all`.
   *
   * @example Find the users who can sign in
   * ```ts
   * const users = (await client.aclList()).map(String);
   * console.log(users.filter((line) => line.split(" ")[2] === "on"));
   * ```
   */
  async aclList(): Promise<unknown[]> {
    return arrayResponse(await this.command("ACL", "LIST"));
  }

  /**
   * The same as {@link aclList}: every server user with its rules, not only the names.
   *
   * @returns One line per user, as `Buffer`.
   *
   * @example Take the names out of the lines
   * ```ts
   * const names = (await client.aclListUsers()).map((line) => String(line).split(" ")[1]);
   * console.log(names);
   * ```
   */
  async aclListUsers(): Promise<unknown[]> {
    return await this.aclList();
  }

  /**
   * Reads which server user this client is signed in as. Both servers have it.
   *
   * @returns The user's name, `default` when you did not sign in.
   *
   * @example Refuse to start as the all-powerful user
   * ```ts
   * if (await client.aclWhoami() === "default") {
   *   throw new Error("set a user name and password for this service");
   * }
   * ```
   */
  async aclWhoami(): Promise<string> {
    return textResponse(await this.command("ACL", "WHOAMI"), "ACL WHOAMI");
  }

  /**
   * Saves all server users to disk. On FerricStore, changes that are not saved are lost at a
   * restart.
   *
   * ferricstore2 has it too, but keeps every change by itself: there you need it only for a copy of
   * the users.
   *
   * @returns `true` when the file is written.
   * @throws {@link FerricStoreError} when the server cannot write the file.
   *
   * @example Keep a new user
   * ```ts
   * await client.aclSetUser("importer", ["on", `>${process.env.IMPORTER_PASSWORD ?? ""}`, "+@write", "~import:*"]);
   * await client.aclSave();
   * ```
   */
  async aclSave(): Promise<boolean> {
    return okResponse(await this.command("ACL", "SAVE"));
  }

  /**
   * Replaces the server's users with those saved on disk. Changes that were not saved are lost.
   *
   * Users may have other rights afterwards, so the server may close open connections, including
   * the one that sent this command: the call may then fail with {@link ConnectionClosedError}
   * although the users were loaded. Later calls connect again.
   *
   * @returns `true` when the server answers before it closes the connection.
   * @throws {@link ConnectionClosedError} when the server closed the connection after loading.
   *
   * @example Go back to the saved users
   * ```ts
   * try {
   *   await client.aclLoad();
   * } catch (error) {
   *   if (!(error instanceof ConnectionClosedError)) throw error;
   * }
   * console.log(await client.aclWhoami());
   * ```
   */
  async aclLoad(): Promise<boolean> {
    return okResponse(await this.command("ACL", "LOAD"));
  }

  /**
   * Signs in on one fixed connection.
   *
   * Clients from {@link FerricStoreClient.fromUrl} reconnect by themselves and must sign in again
   * each time, so this call fails there: give them `username` and `password` in `nativeOptions`.
   *
   * @param password - The user's password.
   * @param username - The user. Left out: `default`.
   * @returns `true` when the server accepted it.
   * @throws {@link InvalidCommandError} on a reconnecting or cluster client.
   * @throws {@link FerricStoreError} when the name or password is wrong.
   *
   * @example Sign in with options, the way that works after a reconnect
   * ```ts
   * const client = await FerricStoreClient.fromUrl("ferrics://store.example.com:6389", {
   *   nativeOptions: { username: "billing-api", password: process.env.FERRICSTORE_PASSWORD }
   * });
   * ```
   */
  async auth(password: string, username?: string): Promise<boolean> {
    return okResponse(await this.command("AUTH", ...(username == null ? [] : [username]), password));
  }

  /**
   * Writes a value only if the key still holds the value you expect (compare and set).
   *
   * Read, work out the new value, then write with `cas`: when someone else changed the key in the
   * meantime you get `false` and start again. Legacy key-value command retained for compatibility;
   * not supported by `ferricstore2`.
   *
   * @param key - The key to change. A key that does not exist never matches.
   * @param expected - The value you read before. It is compared after encoding with the codec.
   * @param value - The new value.
   * @param options - `ex` is the new lifetime in seconds. Left out: the key keeps the lifetime it
   *   has.
   * @returns `true` when the value was written, `false` when the key held something else or did not
   *   exist.
   *
   * @example Take one ticket without selling the same one twice
   * ```ts
   * let sold = false;
   * while (!sold) {
   *   const left = Number(await client.kv.get("tickets-left"));
   *   if (left <= 0) break;
   *   sold = await client.cas("tickets-left", String(left), String(left - 1));
   * }
   * ```
   */
  async cas(key: string, expected: unknown, value: unknown, options: { ex?: number } = {}): Promise<boolean> {
    const args: CommandArgument[] = ["CAS", key, this.codec.encode(expected), this.codec.encode(value)];
    append(args, "EX", options.ex);
    return booleanResponse(await this.commandArgs(args));
  }

  /**
   * Takes a lock that only one owner can hold until it ends or is given back.
   *
   * Use it so that one of several processes does a job. The lock ends by itself after `ttlMs`, so a
   * crashed owner does not block the others; that also means a slow owner can lose it. Call
   * {@link extendLock} during long work. For a job that must be done once, with retries, a Flow is
   * safer. Legacy key-value command retained for compatibility; not supported by `ferricstore2`.
   *
   * @param key - The lock's name.
   * @param owner - A text that is different for each process, needed to extend and unlock.
   * @param ttlMs - How long the lock lasts, in milliseconds, unless extended.
   * @returns `true` when you hold the lock, also when this owner held it already.
   * @throws {@link LockHeldError} when another owner holds it.
   *
   * @example Let one server make the nightly report
   * ```ts
   * try {
   *   await client.lock("lock:nightly-report", "server-3", 60_000);
   *   console.log("making the report");
   *   await client.unlock("lock:nightly-report", "server-3");
   * } catch (error) {
   *   if (!(error instanceof LockHeldError)) throw error;
   * }
   * ```
   */
  async lock(key: string, owner: string, ttlMs: number): Promise<boolean> {
    return okResponse(await this.command("LOCK", key, owner, ttlMs));
  }

  /**
   * Gives a lock back, so another owner can take it at once.
   *
   * Legacy key-value command retained for compatibility; not supported by `ferricstore2`.
   *
   * @param key - The lock's name.
   * @param owner - The same text you locked with.
   * @returns `1`, also when the lock had already ended.
   * @throws {@link LockNotOwnedError} when another owner holds it now, which means that yours ran
   *   out during the work.
   *
   * @example Give the lock back even when the work fails
   * ```ts
   * await client.lock("lock:import", "server-3", 60_000);
   * try {
   *   console.log("importing");
   * } finally {
   *   await client.unlock("lock:import", "server-3");
   * }
   * ```
   */
  async unlock(key: string, owner: string): Promise<number> {
    return integer(await this.command("UNLOCK", key, owner));
  }

  /**
   * Keeps a lock you hold for another period, counted from now.
   *
   * Call it from a timer while long work runs, at about a third of the period. Legacy key-value
   * command retained for compatibility; not supported by `ferricstore2`.
   *
   * @param key - The lock's name.
   * @param owner - The same text you locked with.
   * @param ttlMs - The new lifetime from now on, in milliseconds.
   * @returns `1` when the lock is extended.
   * @throws {@link LockNotOwnedError} when you no longer hold it. Stop the work: someone else may
   *   have started it.
   *
   * @example Hold a lock for as long as the import takes
   * ```ts
   * await client.lock("lock:import", "server-3", 30_000);
   * const timer = setInterval(() => void client.extendLock("lock:import", "server-3", 30_000), 10_000);
   * timer.unref();
   * ```
   */
  async extendLock(key: string, owner: string, ttlMs: number): Promise<number> {
    return integer(await this.command("EXTEND", key, owner, ttlMs));
  }

  /**
   * Counts an event and tells you whether it is still within the limit.
   *
   * The window slides: the limit holds for any period of `windowMs`, not for each clock minute.
   * Denied events are not counted. Legacy key-value command retained for compatibility; not
   * supported by `ferricstore2`. To limit Flows use {@link FerricStoreClient.limitLease} and its
   * siblings.
   *
   * @param key - What you count for, such as a user or an address.
   * @param options - `windowMs` is the length of the window in milliseconds, `max` the most events
   *   in it, `count` how many to add now (1 when left out).
   * @returns Whether it is allowed, how much is used and left, and when room comes back.
   *
   * @example Allow 100 requests per minute for each customer
   * ```ts
   * const limit = await client.rateLimitAdd("api:customer-42", { windowMs: 60_000, max: 100 });
   * if (!limit.allowed) {
   *   console.log(`try again in ${Math.ceil(limit.resetMs / 1000)} s`);
   * }
   * ```
   */
  async rateLimitAdd(key: string, options: { windowMs: number; max: number; count?: number }): Promise<RateLimitResult> {
    return rateLimitResultFromResp(
      await this.command("RATELIMIT.ADD", key, options.windowMs, options.max, options.count ?? 1)
    );
  }

  /**
   * Reads what the server knows about one key: type, size, time left and whether it is in memory.
   *
   * Use it to find out why a read is slow or a key is large. Legacy key-value command retained for
   * compatibility; not supported by `ferricstore2`.
   *
   * @param key - The key to look at.
   * @returns The facts. For a key that does not exist `type` is `"none"` and `ttlMs` is `-2`.
   *
   * @example Look at a suspicious key
   * ```ts
   * const info = await client.keyInfo("cart:user-42");
   * console.log(`${info.type}, ${info.valueSize} bytes, ${info.hotCacheStatus}`);
   * ```
   */
  async keyInfo(key: string): Promise<KeyInfo> {
    return keyInfoFromResp(await this.command("FERRICSTORE.KEY_INFO", key));
  }

  /**
   * Reads a cached value, or makes you the one who computes it.
   *
   * When a popular value runs out, hundreds of requests would all compute it again. Here one caller
   * gets `status: "compute"`; the others wait and then get its result. That caller must finish with
   * {@link fetchOrComputeResult} or {@link fetchOrComputeError}, so the others do not wait for
   * nothing. Legacy key-value command retained for compatibility; not supported by `ferricstore2`.
   *
   * @typeParam T - The type of the cached value. It is not checked at run time.
   * @param key - The cache key.
   * @param options - `ttlMs` is how long a computed value stays, in milliseconds. `hint` is a short
   *   text handed to the one who computes.
   * @returns `hit: true` with `value`, or `shouldCompute: true` with the `computeToken` you need to
   *   finish.
   * @throws {@link FerricStoreError} with the message of the caller who computed, when that caller
   *   reported an error.
   *
   * @example Compute the front page once for all visitors
   * ```ts
   * const cached = await client.fetchOrCompute<string>("page:front", { ttlMs: 60_000 });
   * if (cached.shouldCompute && cached.computeToken != null) {
   *   const html = await renderProductPage("front");
   *   await client.fetchOrComputeResult("page:front", html, { ttlMs: 60_000, computeToken: cached.computeToken });
   * }
   * ```
   */
  async fetchOrCompute<T = unknown>(
    key: string,
    options: { ttlMs: number; hint?: string }
  ): Promise<FetchOrComputeResult<T>> {
    const args: CommandArgument[] = ["FETCH_OR_COMPUTE", key, options.ttlMs];
    if (options.hint != null) {
      args.push(options.hint);
    }
    return fetchOrComputeResultFromResp<T>(await this.commandArgs(args), this.codec);
  }

  /**
   * Stores the value you computed after {@link fetchOrCompute} and hands it to everyone who waits.
   *
   * @param key - The same cache key.
   * @param value - The computed value. The codec encodes it.
   * @param options - `ttlMs` is how long the value stays, in milliseconds. `computeToken` is the
   *   token you got; an old one is refused.
   * @returns `true` when it is stored.
   * @throws `TypeError` when the token is missing.
   * @throws {@link FerricStoreError} when the token is no longer valid, because someone else
   *   computes now.
   *
   * @example Hand the result to the waiting callers
   * ```ts
   * const rates = await client.fetchOrCompute<string>("rates:today", { ttlMs: 3_600_000 });
   * if (rates.shouldCompute && rates.computeToken != null) {
   *   await client.fetchOrComputeResult("rates:today", "EUR=1;USD=1.08", {
   *     ttlMs: 3_600_000,
   *     computeToken: rates.computeToken
   *   });
   * }
   * ```
   */
  async fetchOrComputeResult(
    key: string,
    value: unknown,
    options: { ttlMs: number; computeToken: Buffer }
  ): Promise<boolean> {
    const computeToken = fetchOrComputeCompletionToken(options);
    const encoded = this.codec.encode(value);
    return okResponse(await this.command(
      "FETCH_OR_COMPUTE_RESULT",
      key,
      computeToken,
      encoded,
      options.ttlMs
    ));
  }

  /**
   * Tells everyone who waits that computing the value failed.
   *
   * Without it they wait until your turn runs out. The next caller of {@link fetchOrCompute} gets
   * the chance to compute.
   *
   * @param key - The same cache key.
   * @param message - What went wrong. The waiting callers get an error with this text.
   * @param options - `computeToken` is the token you got from {@link fetchOrCompute}.
   * @returns `true` when the server took the message.
   * @throws `TypeError` when the token is missing.
   *
   * @example Report a failure of the source
   * ```ts
   * const rates = await client.fetchOrCompute<string>("rates:today", { ttlMs: 3_600_000 });
   * if (rates.shouldCompute && rates.computeToken != null) {
   *   await client.fetchOrComputeError("rates:today", "the bank did not answer", {
   *     computeToken: rates.computeToken
   *   });
   * }
   * ```
   */
  async fetchOrComputeError(
    key: string,
    message: string,
    options: { computeToken: Buffer }
  ): Promise<boolean> {
    const computeToken = fetchOrComputeCompletionToken(options);
    return okResponse(await this.command(
      "FETCH_OR_COMPUTE_ERROR",
      key,
      computeToken,
      message
    ));
  }

}
