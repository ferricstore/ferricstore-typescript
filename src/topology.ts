import { Buffer } from "node:buffer";
import { FerricStoreError, RequestNotSentError } from "./errors.js";
import type { Command, CommandArgument } from "./internal.js";
import {
  assertCommandHasStableConnectionState,
  assertCommandDoesNotRequirePinnedConnection
} from "./protocol.js";
import {
  NativeAdapter,
  pipelineFallbackOptions,
  snapshotCommandArguments,
  snapshotPipelineCommands,
  snapshotPipelineOptions,
  type CommandExecutor,
  type ExecutePipelineOptions,
  type NativeAdapterOptions,
  type TopologyNativeAdapterOptions
} from "./adapters.js";
import { leaderRouteFromTopology, singleRouteForCommands } from "./topology-routing.js";
import { RoutingTopology, type RoutingRoute } from "./routing-topology.js";
export { RoutingTopology, type RoutingRoute } from "./routing-topology.js";
import {
  assertTopologyNativeAdapterOptions,
  isRetryableRouteError,
  nativeOnlyOptions,
  normalizeTopologyConcurrency,
  seedAuthIdentity,
  seedConnectionOptions,
  snapshotTopologyNativeAdapterOptions,
  withSeedAuthDefaults
} from "./topology-options.js";
import {
  connectionKeyForEndpoint,
  connectionKeyFromUrl,
  mapSettledWithConcurrency,
  nativeEventName,
  parseFerricUrl,
  urlFromEndpoint,
  type RoutingEndpoint
} from "./topology-utilities.js";
export type { RoutingEndpoint } from "./topology-utilities.js";
import { TopologyEndpointTrust } from "./topology-endpoint-trust.js";
export type { EndpointPolicy } from "./topology-endpoint-trust.js";
import type { RefreshCandidate, RoutedCommandData } from "./topology-execution-types.js";
import { topologyRefreshCandidates } from "./topology-refresh-candidates.js";
import { topologyForInstallation } from "./topology-installation.js";
import { TopologyPipelineExecutor } from "./topology-pipeline.js";
import { TopologyAdapterRegistry } from "./topology-adapter-registry.js";
import { MAX_TOPOLOGY_PLANNING_ATTEMPTS, StaleTopologyRouteError, topologyRouteIsCurrent } from "./topology-route-snapshot.js";
import { topologyRouteData } from "./topology-route-planner.js";
import { TopologyScatterExecutor } from "./topology-scatter.js";
import { isCasMutation } from "./command-retry-policy.js";
import { canRetrySafeReroute } from "./topology-reroute-retry.js";
import { linkRuntimeMeta, setConfiguredUsername } from "./client-runtime-meta.js";
/**
 * Connections to all nodes of a cluster, with each command sent to the node that holds its key.
 *
 * {@link FerricStoreClient.fromUrls} makes one for you. Use it directly only to build a client by
 * hand. It learns the nodes from the first one it reaches and follows shards that move.
 *
 * @example Build a cluster client by hand
 * ```ts
 * const pool = await TopologyNativeAdapterPool.fromUrls([
 *   "ferric://fs0.example.com:6388",
 *   "ferric://fs1.example.com:6388"
 * ]);
 * const client = new FerricStoreClient(pool);
 * ```
 */
export class TopologyNativeAdapterPool implements CommandExecutor {
  private readonly adapterOptions: NativeAdapterOptions;
  private readonly seedAdapterOptions: NativeAdapterOptions;
  private closed = false;
  private readonly adapterRegistry = new TopologyAdapterRegistry(
    () => this.assertOpen(),
    () => this.closed
  );
  private closePromise?: Promise<void>;
  private readonly endpointTrust: TopologyEndpointTrust;
  private readonly seedUrlByEndpointKey: ReadonlyMap<string, string>;
  private readonly seedUrls: readonly string[];
  private readonly tls: boolean;
  private readonly topologyConcurrency: number;
  private readonly pipelineExecutor: TopologyPipelineExecutor;
  private readonly scatterExecutor: TopologyScatterExecutor;
  private readonly warmConnections: boolean;
  private eventRefreshPromise?: Promise<void>;
  private lastSuccessfulRefreshKey?: string;
  private refreshPromise?: Promise<RoutingTopology>;
  private refreshRequested = false;
  private topologyValue = RoutingTopology.empty();
  private constructor(urls: readonly string[], options: TopologyNativeAdapterOptions = {}) {
    if (urls.length === 0) {
      throw new FerricStoreError("TopologyNativeAdapterPool requires at least one seed URL");
    }
    assertTopologyNativeAdapterOptions(options);
    const seedTransports = urls.map((url) => parseFerricUrl(url).tls);
    const tls = seedTransports[0] ?? false;
    if (seedTransports.some((secure) => secure !== tls)) {
      throw new FerricStoreError("TopologyNativeAdapterPool cannot mix ferric:// and ferrics:// seed URLs");
    }
    this.topologyConcurrency = normalizeTopologyConcurrency(options.topologyConcurrency);
    this.warmConnections = options.warmConnections ?? false;
    this.tls = tls;
    const adapterOptions = nativeOnlyOptions(withSeedAuthDefaults(urls, options));
    setConfiguredUsername(this, adapterOptions.username);
    const userOnEvent = adapterOptions.onEvent;
    this.adapterOptions = {
      ...adapterOptions,
      events: [...new Set([...(adapterOptions.events ?? []), "TOPOLOGY_CHANGED"])],
      onEvent: (event) => {
        try {
          const callback = userOnEvent?.(event);
          if (callback != null) {
            void Promise.resolve(callback).catch(() => undefined);
          }
        } catch {
          // User callbacks are isolated from topology maintenance.
        }
        if (!this.closed && nativeEventName(event) === "TOPOLOGY_CHANGED") {
          this.requestTopologyRefresh();
        }
      }
    };
    this.seedAdapterOptions = seedConnectionOptions(this.adapterOptions, options);
    const seedUrlByEndpointKey = new Map<string, string>();
    const seedAuthByEndpointKey = new Map<string, string>();
    for (const url of urls) {
      const key = connectionKeyFromUrl(url);
      const auth = seedAuthIdentity(url, this.seedAdapterOptions);
      const existingAuth = seedAuthByEndpointKey.get(key);
      if (existingAuth != null && existingAuth !== auth) {
        throw new FerricStoreError(`duplicate seed endpoint ${key} has conflicting credentials`);
      }
      seedAuthByEndpointKey.set(key, auth);
      if (!seedUrlByEndpointKey.has(key)) seedUrlByEndpointKey.set(key, url);
    }
    this.seedUrlByEndpointKey = seedUrlByEndpointKey;
    this.seedUrls = [...seedUrlByEndpointKey.values()];
    this.endpointTrust = new TopologyEndpointTrust(
      options.endpointPolicy,
      options.endpointValidator,
      new Set(seedUrlByEndpointKey.keys()),
      options.trustedHosts ?? [],
      this.tls
    );
    this.pipelineExecutor = new TopologyPipelineExecutor({
      concurrency: this.topologyConcurrency,
      controlPipeline: async (commands, pipelineOptions) =>
        await (await this.controlAdapter()).executePipeline(commands, pipelineOptions),
      executeCommandArgs: async (command) => await this.executeCommandArgs(command),
      executePipelineOnRoute: async (commands, route, pipelineOptions) =>
        await this.executePipelineOnRoute(commands, route, pipelineOptions),
      routeData: (args) => this.routeData(args)
    });
    this.scatterExecutor = new TopologyScatterExecutor({
      concurrency: this.topologyConcurrency,
      executeOnRoute: async (args, route) => await this.executeOnRoute(args, route),
      route: (key) => this.route(key)
    });
  }

  /**
   * Connects to the first node that answers and reads the map of the cluster.
   *
   * @param urls - One or more nodes. Use only `ferric://` or only `ferrics://` URLs.
   * @param options - Signing in, limits, and which learned nodes to trust.
   * @returns The pool, ready for commands.
   * @throws {@link FerricStoreError} when no node can be reached, or a node tells an address that
   *   the policy does not trust.
   *
   * @example Connect with three known nodes
   * ```ts
   * const pool = await TopologyNativeAdapterPool.fromUrls(
   *   ["ferric://10.0.0.1:6388", "ferric://10.0.0.2:6388", "ferric://10.0.0.3:6388"],
   *   { endpointPolicy: "seed_hosts" }
   * );
   * ```
   */
  static async fromUrls(urls: readonly string[], options: TopologyNativeAdapterOptions = {}): Promise<TopologyNativeAdapterPool> {
    const pool = new TopologyNativeAdapterPool(urls, snapshotTopologyNativeAdapterOptions(options));
    try {
      await pool.refreshTopology();
      return pool;
    } catch (error) {
      await pool.close();
      throw error;
    }
  }

  /** The map of the cluster as the pool knows it now. */
  get topology(): RoutingTopology {
    return this.topologyValue;
  }

  private requestTopologyRefresh(): void {
    this.refreshRequested = true;
    queueMicrotask(() => {
      if (this.closed || this.eventRefreshPromise != null) return;
      const refresh = this.drainTopologyRefreshRequests();
      this.eventRefreshPromise = refresh;
      void refresh.catch(() => undefined).finally(() => {
        if (this.eventRefreshPromise !== refresh) return;
        this.eventRefreshPromise = undefined;
        if (!this.closed && this.refreshRequested) this.requestTopologyRefresh();
      });
    });
  }

  private async drainTopologyRefreshRequests(): Promise<void> {
    while (!this.closed && this.refreshRequested) {
      if (this.refreshPromise != null) {
        await this.refreshPromise;
        continue;
      }
      this.refreshRequested = false;
      await this.refreshTopology();
    }
  }

  /**
   * Reads the map again from a node. Calls at the same time share one request.
   *
   * @returns The map, the same object when nothing changed.
   * @throws {@link FerricStoreError} when no node can be reached.
   *
   * @example After adding a node
   * ```ts
   * const pool = await TopologyNativeAdapterPool.fromUrls(["ferric://10.0.0.1:6388"]);
   * console.log((await pool.refreshTopology()).endpoints.size);
   * ```
   */
  async refreshTopology(): Promise<RoutingTopology> {
    this.assertOpen();
    if (this.refreshPromise != null) {
      return await this.refreshPromise;
    }
    const refresh = this.loadTopology();
    this.refreshPromise = refresh;
    try {
      return await refresh;
    } finally {
      if (this.refreshPromise === refresh) {
        this.refreshPromise = undefined;
      }
    }
  }

  private async loadTopology(): Promise<RoutingTopology> {
    let lastError: unknown;
    for (const candidate of this.refreshCandidates()) {
      try {
        const adapter = candidate.seed
          ? await this.adapterForSeedUrl(candidate.url)
          : await this.adapterForEndpoint(candidate.endpoint);
        const candidateTopology = RoutingTopology.build(await adapter.executeCommand("SHARDS"));
        this.endpointTrust.validateTopology(candidateTopology);
        this.assertOpen();
        const topology = topologyForInstallation(this.topologyValue, candidateTopology);
        const changed = topology !== this.topologyValue;
        if (changed) this.topologyValue = topology;
        this.lastSuccessfulRefreshKey = connectionKeyFromUrl(candidate.url);
        if (!changed) return topology;
        if (this.warmConnections) {
          await mapSettledWithConcurrency(
            [...topology.endpoints.values()],
            this.topologyConcurrency,
            async (endpoint) => await this.adapterForEndpoint(endpoint)
          );
          this.assertOpen();
        }
        this.retireRemovedAdapters(topology);
        return topology;
      } catch (error) {
        if (this.closed) {
          this.assertOpen();
        }
        lastError = error;
      }
    }
    throw new FerricStoreError("no FerricStore topology endpoint reachable", { raw: lastError });
  }

  /**
   * Finds the node and shard of a key on the present map, without asking a server.
   *
   * @param key - The full key.
   * @returns The route.
   * @throws {@link FerricStoreError} when the pool is closed or the node is not trusted.
   *
   * @example Where is this cart?
   * ```ts
   * const pool = await TopologyNativeAdapterPool.fromUrls(["ferric://10.0.0.1:6388"]);
   * console.log(pool.route("cart:user-42").endpoint.host);
   * ```
   */
  route(key: string | Buffer): RoutingRoute {
    this.assertOpen();
    const route = this.topologyValue.routeKey(key);
    this.endpointTrust.validate(route.endpoint);
    return route;
  }

  /**
   * Sends a command to the node that holds its key.
   *
   * `MGET`, `DEL`, `EXISTS`, `UNLINK` and `FLOW.VALUE.MGET` with keys on several nodes are split
   * and their answers put together; that is not one atomic step.
   *
   * @param args - The command name and its arguments.
   * @returns The answer, undecoded.
   * @throws {@link FerricStoreError} when the command fails or its keys cannot be used together.
   *
   * @example Read keys that live on different nodes
   * ```ts
   * const pool = await TopologyNativeAdapterPool.fromUrls(["ferric://10.0.0.1:6388"]);
   * console.log(await pool.executeCommand("MGET", "cart:1", "cart:2"));
   * ```
   */
  async executeCommand(...args: CommandArgument[]): Promise<unknown> {
    return await this.executeCommandArgs(args);
  }

  async executeCommandArgs(args: readonly CommandArgument[]): Promise<unknown> {
    this.assertOpen();
    const snapshot = snapshotCommandArguments(args);
    assertCommandHasStableConnectionState(snapshot);
    const casMutation = isCasMutation(snapshot);
    let rerouteAttempt = 0;
    for (let planningAttempt = 0; planningAttempt < MAX_TOPOLOGY_PLANNING_ATTEMPTS; planningAttempt += 1) {
      const routed = this.routeData(snapshot);
      if (routed == null) {
        const scattered = await this.scatterExecutor.execute(snapshot);
        if (scattered.handled) {
          return scattered.value;
        }
        return await (await this.controlAdapter()).executeCommandArgs(snapshot);
      }

      const adapter = await this.adapterForCurrentRoute(routed.route);
      if (adapter == null) continue;
      try {
        return routed.command == null
          ? await adapter.executeCommandOnLane(snapshot, routed.route.laneId)
          : await adapter.executeProtocolCommand(routed.command, routed.route.laneId);
      } catch (error) {
        if (await this.refreshAndCanRetrySafeReroute(error, rerouteAttempt, !casMutation)) {
          rerouteAttempt += 1;
          continue;
        }
        throw error;
      }
    }
    throw new StaleTopologyRouteError();
  }

  /**
   * Sends many commands, grouped by the node that holds their keys, and puts the answers in your
   * order.
   *
   * @param commands - The commands.
   * @param options - `ordered: true` when a later command needs the effect of an earlier one on
   *   another node.
   * @returns One answer per command.
   * @throws {@link FerricStoreError} for the first failure, unless `throwOnItemError` is `false`.
   *
   * @example Two counters on two nodes
   * ```ts
   * const pool = await TopologyNativeAdapterPool.fromUrls(["ferric://10.0.0.1:6388"]);
   * console.log(await pool.executePipeline([["INCR", "visits:lisbon"], ["INCR", "visits:porto"]]));
   * ```
   */
  async executePipeline(commands: readonly Command[], options: ExecutePipelineOptions = {}): Promise<unknown[]> {
    this.assertOpen();
    const snapshot = snapshotPipelineCommands(commands);
    const snapshotOptions = snapshotPipelineOptions(options) ?? {};
    if (snapshot.length === 0) return [];
    for (const command of snapshot) {
      assertCommandDoesNotRequirePinnedConnection(command);
      assertCommandHasStableConnectionState(command);
    }

    for (let planningAttempt = 0; planningAttempt < MAX_TOPOLOGY_PLANNING_ATTEMPTS; planningAttempt += 1) {
      const route = singleRouteForCommands(snapshot, (command) => this.routeData(command));
      if (route == null) {
        return await this.executeSplitPipeline(snapshot, pipelineFallbackOptions(snapshot, snapshotOptions));
      }
      try {
        return await this.executePipelineOnRoute(snapshot, route, snapshotOptions);
      } catch (error) {
        if (error instanceof StaleTopologyRouteError) continue;
        throw error;
      }
    }
    throw new StaleTopologyRouteError();
  }

  async executeFusedPipeline(
    commands: readonly Command[],
    options: ExecutePipelineOptions = {}
  ): Promise<unknown[] | undefined> {
    this.assertOpen();
    const snapshot = snapshotPipelineCommands(commands);
    const snapshotOptions = snapshotPipelineOptions(options) ?? {};
    if (snapshot.length === 0) return [];
    for (const command of snapshot) {
      assertCommandDoesNotRequirePinnedConnection(command);
      assertCommandHasStableConnectionState(command);
    }
    let rerouteAttempt = 0;
    const containsCasMutation = snapshot.some(isCasMutation);
    for (let planningAttempt = 0; planningAttempt < MAX_TOPOLOGY_PLANNING_ATTEMPTS; planningAttempt += 1) {
      const route = singleRouteForCommands(snapshot, (command) => this.routeData(command));
      if (route == null) return undefined;
      const adapter = await this.adapterForCurrentRoute(route);
      if (adapter == null) continue;
      try {
        return await adapter.executeFusedPipelineOnLane(snapshot, route.laneId, snapshotOptions);
      } catch (error) {
        if (await this.refreshAndCanRetrySafeReroute(error, rerouteAttempt, !containsCasMutation)) {
          rerouteAttempt += 1;
          continue;
        }
        throw error;
      }
    }
    throw new StaleTopologyRouteError();
  }

  private async refreshAndCanRetrySafeReroute(
    error: unknown,
    attempt: number,
    retryAllowed = true
  ): Promise<boolean> {
    return await canRetrySafeReroute(
      error, attempt, retryAllowed, async () => await this.refreshTopology(), () => this.assertOpen()
    );
  }

  private async executePipelineOnRoute(
    commands: readonly Command[],
    route: RoutingRoute,
    options: ExecutePipelineOptions
  ): Promise<unknown[]> {
    const adapter = await this.adapterForCurrentRoute(route);
    if (adapter == null) throw new StaleTopologyRouteError();
    try {
      return await adapter.executePipelineOnLane(commands, route.laneId, options);
    } catch (error) {
      if (isRetryableRouteError(error)) {
        await this.refreshTopology().catch(() => undefined);
      }
      throw error;
    }
  }

  private async executeSplitPipeline(
    commands: readonly Command[],
    options: ExecutePipelineOptions
  ): Promise<unknown[]> {
    return await this.pipelineExecutor.execute(commands, options);
  }

  /**
   * Closes the connections to all nodes.
   *
   * @returns A promise that resolves when they are closed.
   *
   * @example When you made the pool yourself
   * ```ts
   * const pool = await TopologyNativeAdapterPool.fromUrls(["ferric://10.0.0.1:6388"]);
   * await pool.close();
   * ```
   */
  async close(): Promise<void> {
    if (this.closePromise != null) {
      await this.closePromise;
      return;
    }
    this.closed = true;
    this.closePromise = this.adapterRegistry.close(this.topologyConcurrency);
    await this.closePromise;
  }

  private routeData(args: readonly CommandArgument[]): RoutedCommandData | undefined {
    return topologyRouteData(args, (key) => this.route(key), () => this.leaderRoute());
  }

  private leaderRoute(): RoutingRoute | undefined {
    const route = leaderRouteFromTopology(this.topologyValue);
    if (route != null) this.endpointTrust.validate(route.endpoint);
    return route;
  }

  private async executeOnRoute(args: readonly CommandArgument[], route: RoutingRoute): Promise<unknown> {
    const adapter = await this.adapterForCurrentRoute(route);
    if (adapter == null) throw new StaleTopologyRouteError();
    try {
      return await adapter.executeCommandOnLane(args, route.laneId);
    } catch (error) {
      if (isRetryableRouteError(error)) {
        await this.refreshTopology().catch(() => undefined);
      }
      throw error;
    }
  }

  private async controlAdapter(): Promise<NativeAdapter> {
    this.assertOpen();
    for (const candidate of this.refreshCandidates()) {
      try {
        return candidate.seed
          ? await this.adapterForSeedUrl(candidate.url)
          : await this.adapterForEndpoint(candidate.endpoint);
      } catch {
        // Try the next known control endpoint.
      }
    }
    return await this.adapterForSeedUrl(this.seedUrls[0] ?? "ferric://127.0.0.1:6388");
  }

  private async adapterForSeedUrl(url: string): Promise<NativeAdapter> {
    const key = connectionKeyFromUrl(url);
    const adapter = await this.adapterRegistry.get(key, url, this.seedAdapterOptions);
    linkRuntimeMeta(this, adapter);
    return adapter;
  }

  private async adapterForEndpoint(endpoint: RoutingEndpoint): Promise<NativeAdapter> {
    this.endpointTrust.validate(endpoint);
    const key = connectionKeyForEndpoint(endpoint, this.tls);
    const seedUrl = this.seedUrlByEndpointKey.get(key);
    if (seedUrl != null) {
      return await this.adapterForSeedUrl(seedUrl);
    }
    const adapter = await this.adapterRegistry.get(key, urlFromEndpoint(endpoint, this.tls), this.adapterOptions);
    linkRuntimeMeta(this, adapter);
    return adapter;
  }

  private async adapterForCurrentRoute(route: RoutingRoute): Promise<NativeAdapter | undefined> {
    if (!topologyRouteIsCurrent(this.topologyValue, route)) return undefined;
    const adapter = await this.adapterForEndpoint(route.endpoint);
    return topologyRouteIsCurrent(this.topologyValue, route) ? adapter : undefined;
  }

  private retireRemovedAdapters(topology: RoutingTopology): void {
    const active = this.endpointTrust.activeConnectionKeys(topology);
    this.adapterRegistry.retireRemoved(
      active,
      (key) => this.endpointTrust.activeConnectionKeys(this.topologyValue).has(key)
    );
  }

  private refreshCandidates(): RefreshCandidate[] {
    return topologyRefreshCandidates(this.seedUrls, this.topologyValue.endpoints.values(), this.tls,
      this.lastSuccessfulRefreshKey);
  }
  private assertOpen(): void {
    if (this.closed) throw new RequestNotSentError("FerricStore topology adapter pool is closed");
  }
}
