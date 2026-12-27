import type { CommandArgument } from "./internal.js";
import { decodeGeoSearchMembers, encodeGeoSearchArgs, geoSearchMetadataCount } from "./store-decoders.js";
import {
  commandArgs,
  concatArgs,
  denseArrayResponse,
  encode,
  encodedArgs,
  geoAddOptions,
  mapArrayResponse,
  number,
  requireNonEmpty,
  string
} from "./store-utilities.js";
import type { GeoAddOptions, GeoMember, StoreCommandClient } from "./store.js";

/**
 * Places on a map: find the shops, couriers or chargers near a point. Reach it as `client.geo`.
 *
 * Places are kept in a sorted set, so {@link SortedSetStore.zrem} removes one and
 * {@link SortedSetStore.zcard} counts them. Positions are exact to less than a millimetre.
 *
 * Legacy key-value store retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Find couriers within three kilometres of a restaurant
 * ```ts
 * await client.geo.geoadd("couriers", [{ latitude: 38.7223, longitude: -9.1393, member: "courier-3" }]);
 * const near = await client.geo.geosearch("couriers", [
 *   "FROMLONLAT", -9.14, 38.72, "BYRADIUS", 3, "km", "ASC"
 * ]);
 * ```
 */
export class GeoStore {
  /**
   * Creates the store on a client. You do not need this: every client already has one as
   * `client.geo`.
   *
   * @param client - The connection and codec the commands use.
   */
  constructor(private readonly client: StoreCommandClient) {}

  /**
   * Adds places, or moves the ones that are already there.
   *
   * @param key - The set of places. It is created when it does not exist.
   * @param members - At least one place, each with longitude, latitude and a name.
   * @param options - Add only, or move only; see {@link GeoAddOptions}. Left out: both.
   * @returns How many places are new; with `ch`, new and moved ones.
   * @throws `TypeError` when the array is empty or a place misses a field.
   * @throws {@link FerricStoreError} when a position is outside the valid range.
   *
   * @example Update where a courier is
   * ```ts
   * await client.geo.geoadd("couriers", [{ latitude: 38.7205, longitude: -9.1411, member: "courier-3" }]);
   * ```
   */
  async geoadd(key: string, members: GeoMember[], options: GeoAddOptions = {}): Promise<number> {
    requireNonEmpty(members, "GEOADD", "member");
    const args: CommandArgument[] = ["GEOADD", key, ...geoAddOptions(options)];
    for (let index = 0; index < members.length; index += 1) {
      if (!Object.hasOwn(members, index)) throw new TypeError("GEOADD members must be dense");
      const item = members[index];
      if (item == null) throw new TypeError("GEOADD members must contain member objects");
      if (
        !Object.hasOwn(item, "longitude") ||
        !Object.hasOwn(item, "latitude") ||
        !Object.hasOwn(item, "member")
      ) throw new TypeError("GEOADD members require own longitude, latitude, and member fields");
      args.push(item.longitude, item.latitude, encode(this.client.codec, item.member));
    }
    return number(await commandArgs(this.client, args));
  }

  /**
   * Reads the position of places.
   *
   * @param key - The set of places.
   * @param member - The first place.
   * @param members - More places.
   * @returns One `[longitude, latitude]` pair per place, as text and in the same order, with `null`
   *   for a place that is not in the set.
   *
   * @example Show a courier on the map
   * ```ts
   * const [position] = await client.geo.geopos("couriers", "courier-3");
   * if (position != null) console.log(`longitude ${position[0]}, latitude ${position[1]}`);
   * ```
   */
  geopos(key: string, member: unknown, ...members: unknown[]): Promise<([string, string] | null)[]>;
  geopos(key: string, ...members: unknown[]): Promise<([string, string] | null)[]> {
    return this.geoposMany(key, members);
  }

  /**
   * Reads the position of every place in an array.
   *
   * @param key - The set of places.
   * @param members - At least one place.
   * @returns One `[longitude, latitude]` pair per place, as text and in the same order, with `null`
   *   for a place that is not in the set.
   * @throws `TypeError` when the array is empty.
   *
   * @example Show the couriers of one shift
   * ```ts
   * const positions = await client.geo.geoposMany("couriers", ["courier-3", "courier-8"]);
   * ```
   */
  async geoposMany(key: string, members: readonly unknown[]): Promise<([string, string] | null)[]> {
    const memberCount = members.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedArgs(["GEOPOS", key], this.client.codec, members)),
      memberCount,
      "GEOPOS",
      (position) => {
        if (position == null) return null;
        const coordinates = denseArrayResponse(position, 2, "GEOPOS");
        return [string(coordinates[0]), string(coordinates[1])];
      }
    );
  }

  /**
   * Measures the distance between two places, in a straight line over the earth.
   *
   * @param key - The set of places.
   * @param member1 - One place.
   * @param member2 - The other place.
   * @param unit - `"m"`, `"km"`, `"mi"` or `"ft"`. Left out: metres.
   * @returns The distance as a decimal string, or `null` when a place is not in the set.
   *
   * @example Estimate a delivery
   * ```ts
   * const km = Number(await client.geo.geodist("shops", "shop-lisbon", "shop-porto", "km"));
   * ```
   */
  async geodist(key: string, member1: unknown, member2: unknown, unit?: "m" | "km" | "mi" | "ft"): Promise<string | null> {
    const response = await this.client.command("GEODIST", key, encode(this.client.codec, member1), encode(this.client.codec, member2), ...(unit == null ? [] : [unit]));
    return response == null ? null : string(response);
  }

  /**
   * Returns the geohash of places: a short text that begins the same for places close together,
   * which other map tools understand.
   *
   * @param key - The set of places.
   * @param member - The first place.
   * @param members - More places.
   * @returns One text of 11 characters per place, in the same order, with `null` for a place that
   *   is not in the set.
   *
   * @example Link to a map service
   * ```ts
   * const [hash] = await client.geo.geohash("shops", "shop-lisbon");
   * ```
   */
  geohash(key: string, member: unknown, ...members: unknown[]): Promise<(string | null)[]>;
  geohash(key: string, ...members: unknown[]): Promise<(string | null)[]> {
    return this.geohashMany(key, members);
  }

  /**
   * Returns the geohash of every place in an array. See {@link GeoStore.geohash}.
   *
   * @param key - The set of places.
   * @param members - At least one place.
   * @returns One text of 11 characters per place, in the same order, with `null` for a place that
   *   is not in the set.
   * @throws `TypeError` when the array is empty.
   *
   * @example
   * ```ts
   * const hashes = await client.geo.geohashMany("shops", ["shop-lisbon", "shop-porto"]);
   * ```
   */
  async geohashMany(key: string, members: readonly unknown[]): Promise<(string | null)[]> {
    const memberCount = members.length;
    return mapArrayResponse(
      await commandArgs(this.client, encodedArgs(["GEOHASH", key], this.client.codec, members)),
      memberCount,
      "GEOHASH",
      (hash) => hash == null ? null : string(hash)
    );
  }

  /**
   * Finds the places inside a circle or a box.
   *
   * The arguments are the words of the GEOSEARCH command: a centre
   * (`"FROMLONLAT", longitude, latitude` or `"FROMMEMBER", place`), a shape
   * (`"BYRADIUS", radius, unit` or `"BYBOX", width, height, unit`), then if you like `"ASC"` or
   * `"DESC"`, `"COUNT", n`, `"WITHDIST"`, `"WITHCOORD"` and `"WITHHASH"`.
   *
   * @param key - The set of places.
   * @param args - The arguments, in that order. At least one.
   * @returns The places. With a `WITH…` word, one array per place: the place first, then the
   *   distance, hash and coordinates asked for, as text.
   * @throws `TypeError` when the array is empty.
   * @throws {@link FerricStoreError} when the words are not a valid search.
   *
   * @example The five nearest shops with their distance
   * ```ts
   * const shops = await client.geo.geosearch("shops", [
   *   "FROMMEMBER", "shop-lisbon", "BYRADIUS", 50, "km", "ASC", "COUNT", 5, "WITHDIST"
   * ]);
   * ```
   */
  async geosearch(key: string, args: CommandArgument[]): Promise<unknown[]> {
    requireNonEmpty(args, "GEOSEARCH");
    const metadataCount = geoSearchMetadataCount(args);
    const encodedSearchArgs = encodeGeoSearchArgs(this.client.codec, args);
    return decodeGeoSearchMembers(
      this.client.codec,
      await commandArgs(this.client, concatArgs(["GEOSEARCH", key], encodedSearchArgs)),
      metadataCount
    );
  }

  /**
   * Finds places and saves them as a new set of places.
   *
   * Both sets must live on one shard: give them the same hash tag, the part in braces.
   *
   * @param destination - The set to write. What it held is replaced.
   * @param source - The set to search.
   * @param args - The arguments of {@link GeoStore.geosearch}. Add `"STOREDIST"` to save the
   *   distance as the score.
   * @returns How many places were saved.
   * @throws `TypeError` when the array is empty.
   *
   * @example Save the shops of a region
   * ```ts
   * await client.geo.geosearchstore("{shops}:lisbon-area", "{shops}:all", [
   *   "FROMLONLAT", -9.14, 38.72, "BYBOX", 80, 60, "km"
   * ]);
   * ```
   */
  async geosearchstore(destination: string, source: string, args: CommandArgument[]): Promise<number> {
    requireNonEmpty(args, "GEOSEARCHSTORE");
    return number(
      await commandArgs(
        this.client,
        concatArgs(["GEOSEARCHSTORE", destination, source], encodeGeoSearchArgs(this.client.codec, args))
      )
    );
  }
}
