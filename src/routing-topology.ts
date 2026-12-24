import { FerricStoreError } from "./errors.js";
import { readonlyMapView } from "./readonly-map-view.js";
import {
  endpointFromRange,
  endpointKeyFor,
  getField,
  numberOrUndefined,
  routingSlotForKey,
  sameEndpoint,
  textOrUndefined,
  type RoutingEndpoint
} from "./topology-utilities.js";

const ROUTE_SLOT_COUNT = 1024;

/**
 * Where one key lives: the shard, and the node that leads it.
 *
 * @example Find the node of a cart
 * ```ts
 * const route = await cluster.route("cart:user-42");
 * console.log(`${route.endpoint.host} leads shard ${route.shard}`);
 * ```
 */
export interface RoutingRoute {
  /** The number of the shard, from 0. */
  readonly shard: number;
  /** The lane of the native connection that this shard's commands use. */
  readonly laneId: number;
  /** A text that is different for each node, used to find its connection. */
  readonly endpointKey: string;
  /** The address of the node. */
  readonly endpoint: RoutingEndpoint;
  /** The name of the node that leads the shard. */
  readonly leaderNode: string;
  /** The slot of the key, 0 to 1,023. `undefined` when the route was not looked up by key. */
  readonly slot?: number;
}

/**
 * A map of a cluster at one moment: which node leads which shard, and which shard holds which slot.
 *
 * It does not change; the client replaces it when a shard moves. You get one from
 * {@link FerricStoreClient.refreshTopology}.
 *
 * @example See whether shards are spread over the nodes
 * ```ts
 * const topology = await cluster.refreshTopology();
 * const leaders = new Set(topology.slots.map((route) => route?.leaderNode));
 * console.log(`${topology.shardCount} shards, ${leaders.size} leading nodes`);
 * ```
 */
export class RoutingTopology {
  /** A number the servers raise with each change, so that newer maps can be told from older ones. */
  readonly routeEpoch: number;
  /** How many shards the cluster has. */
  readonly shardCount: number;
  /** The route of each of the 1,024 slots, by slot number. */
  readonly slots: readonly (RoutingRoute | undefined)[];
  /** The nodes that lead a shard, by their key. */
  readonly endpoints: ReadonlyMap<string, RoutingEndpoint>;

  private constructor(
    routeEpoch: number,
    shardCount: number,
    slots: readonly (RoutingRoute | undefined)[],
    endpoints: ReadonlyMap<string, RoutingEndpoint>
  ) {
    this.routeEpoch = routeEpoch;
    this.shardCount = shardCount;
    this.slots = slots;
    this.endpoints = endpoints;
    Object.freeze(this);
  }

  /**
   * Makes a map without any node, as it is before the first answer.
   *
   * @returns The empty map.
   *
   * @example Its shard count is 0
   * ```ts
   * console.log(RoutingTopology.empty().shardCount); // 0
   * ```
   */
  static empty(): RoutingTopology {
    return new RoutingTopology(
      0,
      0,
      Object.freeze(new Array<RoutingRoute | undefined>(ROUTE_SLOT_COUNT)),
      readonlyMapView(new Map<string, RoutingEndpoint>())
    );
  }

  /**
   * Makes a map from the server's answer to `SHARDS`. The client does this for you.
   *
   * @param payload - The decoded answer.
   * @returns The map.
   * @throws {@link FerricStoreError} when the answer is incomplete, for example while a shard has
   *   no leader.
   *
   * @example Read the map by hand
   * ```ts
   * const topology = RoutingTopology.build(await client.command("SHARDS"));
   * console.log(topology.shardCount);
   * ```
   */
  static build(payload: unknown): RoutingTopology {
    const ranges = getField(payload, "ranges");
    if (!Array.isArray(ranges)) {
      throw new FerricStoreError("invalid SHARDS topology payload", { raw: payload });
    }

    const declaredSlotsValue = getField(payload, "slots");
    const declaredSlots = numberOrUndefined(declaredSlotsValue);
    const routeEpochValue = getField(payload, "route_epoch");
    const routeEpoch = numberOrUndefined(routeEpochValue);
    const shardCountValue = getField(payload, "shard_count");
    const declaredShardCount = numberOrUndefined(shardCountValue);
    if (
      (declaredSlotsValue != null && declaredSlots !== ROUTE_SLOT_COUNT) ||
      (routeEpochValue != null && (routeEpoch == null || routeEpoch < 0)) ||
      (shardCountValue != null && (declaredShardCount == null || declaredShardCount <= 0))
    ) {
      throw new FerricStoreError("invalid SHARDS topology metadata", { raw: payload });
    }

    const slots: (RoutingRoute | undefined)[] = Array.from({ length: ROUTE_SLOT_COUNT });
    const endpoints = new Map<string, RoutingEndpoint>();
    const routesByShard = new Map<number, RoutingRoute>();
    const shards = new Set<number>();

    for (const item of ranges) {
      if (textOrUndefined(getField(item, "hint")) === "leader_unknown") {
        throw new FerricStoreError("SHARDS range has no leader", { raw: item });
      }

      const first = numberOrUndefined(getField(item, "first_slot"));
      const last = numberOrUndefined(getField(item, "last_slot"));
      const shard = numberOrUndefined(getField(item, "shard"));
      const laneId = numberOrUndefined(getField(item, "lane_id"));
      const endpoint = Object.freeze(endpointFromRange(item));
      if (
        first == null || last == null || shard == null || laneId == null ||
        first < 0 || last < first || last >= ROUTE_SLOT_COUNT ||
        shard < 0 || shard > 0xffff_ffff || laneId <= 0 || laneId > 0xffff_ffff
      ) {
        throw new FerricStoreError("invalid SHARDS range", { raw: item });
      }
      if (declaredShardCount != null && shard >= declaredShardCount) {
        throw new FerricStoreError("invalid SHARDS shard metadata", { raw: item });
      }

      const endpointKey = endpointKeyFor(endpoint);
      const route: RoutingRoute = Object.freeze({
        endpoint,
        endpointKey,
        laneId,
        leaderNode: endpoint.node,
        shard
      });
      const existingRoute = routesByShard.get(shard);
      if (
        existingRoute != null &&
        (existingRoute.endpointKey !== endpointKey || existingRoute.laneId !== laneId ||
          !sameEndpoint(existingRoute.endpoint, endpoint))
      ) {
        throw new FerricStoreError(`invalid SHARDS topology: inconsistent route for shard ${shard}`, { raw: item });
      }
      routesByShard.set(shard, route);

      const existingEndpoint = endpoints.get(endpointKey);
      if (existingEndpoint != null && !sameEndpoint(existingEndpoint, endpoint)) {
        throw new FerricStoreError(`invalid SHARDS topology: inconsistent endpoint ${endpointKey}`, { raw: item });
      }
      for (let slot = first; slot <= last; slot += 1) {
        if (slots[slot] != null) {
          throw new FerricStoreError(`invalid SHARDS topology: overlapping slot ${slot}`, { raw: item });
        }
        slots[slot] = route;
      }
      endpoints.set(endpointKey, endpoint);
      shards.add(shard);
    }

    const missingSlot = slots.findIndex((route) => route == null);
    if (missingSlot !== -1) {
      throw new FerricStoreError(`invalid SHARDS topology: no route for slot ${missingSlot}`, { raw: payload });
    }
    const shardCount = declaredShardCount ?? shards.size;
    if (shardCount === 0 || shards.size !== shardCount) {
      throw new FerricStoreError("invalid SHARDS shard count", { raw: payload });
    }
    for (let shard = 0; shard < shardCount; shard += 1) {
      if (!shards.has(shard)) {
        throw new FerricStoreError(`invalid SHARDS topology: no range for shard ${shard}`, { raw: payload });
      }
    }

    return new RoutingTopology(
      routeEpoch ?? 0,
      shardCount,
      Object.freeze(slots),
      readonlyMapView(endpoints)
    );
  }

  /**
   * Works out the slot of a key without asking a server.
   *
   * Only the text in braces counts when the key has it, so `{order-42}:items` and
   * `{order-42}:total`
   * share a slot and can be changed in one command.
   *
   * @param key - The full key.
   * @returns A number from 0 to 1,023.
   *
   * @example Check that two keys may be used together
   * ```ts
   * const same = RoutingTopology.slotForKey("{order-42}:items") === RoutingTopology.slotForKey("{order-42}:total");
   * console.log(same); // true
   * ```
   */
  static slotForKey(key: string | Buffer): number {
    return routingSlotForKey(key);
  }

  /**
   * Finds the node and the shard of a key on this map.
   *
   * @param key - The full key.
   * @returns The route, with its slot.
   * @throws {@link FerricStoreError} when the map has no node for the slot, as an empty one.
   *
   * @example Group keys by shard before a large import
   * ```ts
   * const topology = await cluster.refreshTopology();
   * const shards = Map.groupBy(["cart:1", "cart:2", "cart:3"], (key) => topology.routeKey(key).shard);
   * console.log(shards.size);
   * ```
   */
  routeKey(key: string | Buffer): RoutingRoute {
    const slot = RoutingTopology.slotForKey(key);
    const route = this.slots[slot];
    if (route == null) throw new FerricStoreError(`no route for slot ${slot}`);
    return { ...route, slot };
  }
}
