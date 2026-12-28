import { FerricStoreClientBase } from "./client-base.js";
import { concatCommandArgs } from "./client-core-helpers.js";
import {
  commandWithRequestContext,
  jsonArg,
  managementPairArgs,
  normalizeAdminResponse
} from "./client-helpers.js";
import type {
  InvocationCreateOptions,
  ManagementPairs,
  RequestContextOptions
} from "./client-options.js";
import {
  append,
  arrayResponse,
  integer,
  okResponse,
  parseKvResponse,
  textResponse,
  type CommandArgument
} from "./internal.js";

/**
 * Commands for whoever runs the servers: the cluster, its health, metrics, storage and invocations.
 *
 * You reach them through {@link FerricStoreClient}. Applications that only create and process work
 * do not need them. {@link capabilities}, {@link clusterRole}, {@link clusterPromote} and
 * {@link clusterDemote} work on `ferricstore2`; the remaining helpers are retained for semver
 * compatibility and are not supported by `ferricstore2`.
 *
 * @example Check the cluster before a release
 * ```ts
 * const shards = Object.entries(await client.clusterHealth());
 * const broken = shards.filter(([, shard]) => (shard as { status: string }).status !== "ok");
 * if (broken.length > 0) throw new Error(`${broken.length} shards are not healthy`);
 * ```
 */
export class FerricStoreAdministrationClient extends FerricStoreClientBase {
  /**
   * Reads the state of every shard on this node.
   *
   * Legacy administrative command retained for compatibility; not supported by `ferricstore2`.
   *
   * @returns One entry per shard, such as `shard_0`, with `role`, `status`, `keys` and
   *   `memory_bytes`.
   *
   * @example Print the shards that are not healthy
   * ```ts
   * for (const [name, shard] of Object.entries(await client.clusterHealth())) {
   *   if ((shard as { status: string }).status !== "ok") console.warn(name, shard);
   * }
   * ```
   */
  async clusterHealth(): Promise<Record<string, unknown>> {
    return parseKvResponse(await this.command("CLUSTER.HEALTH"));
  }

  /**
   * Reads the number of keys and the memory of every shard, with totals.
   *
   * Use it to see whether one shard holds far more than the others. Legacy administrative command
   * retained for compatibility; not supported by `ferricstore2`.
   *
   * @returns One entry per shard, and `total_keys` and `total_memory_bytes`.
   *
   * @example Print how full the server is
   * ```ts
   * const stats = await client.clusterStats();
   * console.log(`${stats.total_keys} keys, ${stats.total_memory_bytes} bytes`);
   * ```
   */
  async clusterStats(): Promise<Record<string, unknown>> {
    return parseKvResponse(await this.command("CLUSTER.STATS"));
  }

  /**
   * Works out the slot of a key. Keys in the same slot can be changed together.
   *
   * Only the text in braces counts when a key has it: `{order-42}:items` and `{order-42}:total`
   * share a slot. Legacy administrative command retained for compatibility; not supported by
   * `ferricstore2`.
   *
   * @param key - The full key.
   * @returns A number from 0 to 1023.
   *
   * @example Check that two keys can be written in one MSET
   * ```ts
   * const items = await client.clusterKeyslot("{order-42}:items");
   * const total = await client.clusterKeyslot("{order-42}:total");
   * console.log(items === total); // true
   * ```
   */
  async clusterKeyslot(key: string): Promise<number> {
    return integer(await this.command("CLUSTER.KEYSLOT", key));
  }

  /**
   * Lists which shard holds which slots.
   *
   * Legacy administrative command retained for compatibility; not supported by `ferricstore2`.
   *
   * @returns An array of `[first slot, last slot, shard]`.
   *
   * @example Print the map
   * ```ts
   * for (const [from, to, shard] of await client.clusterSlots() as [number, number, number][]) {
   *   console.log(`slots ${from}-${to}: shard ${shard}`);
   * }
   * ```
   */
  async clusterSlots(): Promise<unknown> {
    return await this.command("CLUSTER.SLOTS");
  }

  /**
   * Reads the state of the whole cluster: its nodes, this node's role, and the leader of every
   * shard.
   *
   * Legacy administrative command retained for compatibility; not supported by `ferricstore2`.
   *
   * @returns Among others `mode` (`standalone` or cluster), `role`, `node`, `sync_status` and
   *   `connected_nodes`.
   *
   * @example Wait for a new node before sending it traffic
   * ```ts
   * const status = await client.clusterStatus();
   * console.log(status.node, status.role, status.sync_status);
   * ```
   */
  async clusterStatus(): Promise<Record<string, unknown>> {
    return parseKvResponse(await this.command("CLUSTER.STATUS"));
  }

  /**
   * Reads the role this node has in its group.
   *
   * @returns A `Buffer`: `voter` for a node that takes part in decisions, `replica` for one that
   *   only follows.
   *
   * @example Print the role
   * ```ts
   * console.log(String(await client.clusterRole())); // "voter"
   * ```
   */
  async clusterRole(): Promise<unknown> {
    return await this.command("CLUSTER.ROLE");
  }

  /**
   * Reads which level of newer storage features the cluster supports and which level is switched
   * on.
   *
   * After an upgrade the cluster keeps the old level until you raise it, so that you can still go
   * back. Legacy administrative command retained for compatibility; not supported by `ferricstore2`.
   *
   * @returns `supported`, `active`, and the level of every shard.
   *
   * @example See whether an upgrade is waiting for its last step
   * ```ts
   * const { supported, active } = await client.clusterFeatures();
   * if (Number(active) < Number(supported)) console.log("newer features are not switched on yet");
   * ```
   */
  async clusterFeatures(): Promise<Record<string, unknown>> {
    return parseKvResponse(await this.command("CLUSTER.FEATURES"));
  }

  /**
   * Switches the newer storage features on, for the whole cluster.
   *
   * Do it when every node runs the new version and you are sure you will not go back: nodes with
   * the old version cannot read what is written afterwards. Legacy administrative command retained
   * for compatibility; not supported by `ferricstore2`.
   *
   * @param level - The level to reach, at most `supported` from {@link clusterFeatures}.
   * @returns The levels after the change.
   * @throws {@link FerricStoreError} when a node does not support the level.
   *
   * @example Finish an upgrade
   * ```ts
   * const { supported } = await client.clusterFeatures();
   * await client.clusterFeaturesRaise(Number(supported));
   * ```
   */
  async clusterFeaturesRaise(level: number): Promise<Record<string, unknown>> {
    return parseKvResponse(await this.command("CLUSTER.FEATURES.RAISE", level));
  }

  /**
   * Adds another node to the cluster of the node you are connected to.
   *
   * The new node gets a copy of the data and becomes a voter. The two must already be able to reach
   * each other. Legacy administrative command retained for compatibility; not supported by
   * `ferricstore2`.
   *
   * @param node - The node to add, such as `ferricstore@10.0.0.4`.
   * @param options - `replace: true` throws away the data that node has and copies the cluster's.
   *   Left out: a node with data of its own is refused.
   * @returns `true` when the node has joined.
   * @throws {@link FerricStoreError} when the node is unknown, cannot be reached or has data.
   *
   * @example Add an empty node
   * ```ts
   * await client.clusterJoin("ferricstore@10.0.0.4");
   * ```
   */
  async clusterJoin(node: string, options: { replace?: boolean } = {}): Promise<boolean> {
    return okResponse(await this.command(
      "CLUSTER.JOIN",
      node,
      ...(options.replace === true ? ["REPLACE"] : [])
    ));
  }

  /**
   * Takes the node you are connected to out of its cluster in an orderly way.
   *
   * Its shards are led by other nodes afterwards. Do this before you switch a machine off for good.
   * Legacy administrative command retained for compatibility; not supported by `ferricstore2`.
   *
   * @returns `true` when the node has left.
   * @throws {@link FerricStoreError} when the cluster cannot do without this node at the moment.
   *
   * @example Retire a machine
   * ```ts
   * await oldNode.clusterLeave();
   * await oldNode.close();
   * ```
   */
  async clusterLeave(): Promise<boolean> {
    return okResponse(await this.command("CLUSTER.LEAVE"));
  }

  /**
   * Makes another node the leader of one shard.
   *
   * Use it to move load, or to empty a node before maintenance. Legacy administrative command
   * retained for compatibility; not supported by `ferricstore2`.
   *
   * @param shardIndex - The shard, from 0.
   * @param targetNode - The node that should lead it, such as `ferricstore@10.0.0.2`.
   * @returns `true` when leadership has moved.
   * @throws {@link FerricStoreError} when the server does not know the node or cannot hand the
   *   shard over.
   *
   * @example Move shard 0 before maintenance
   * ```ts
   * await client.clusterFailover(0, "ferricstore@10.0.0.2");
   * ```
   */
  async clusterFailover(shardIndex: number, targetNode: string): Promise<boolean> {
    return okResponse(await this.command("CLUSTER.FAILOVER", shardIndex, targetNode));
  }

  /**
   * Turns a replica into a voter for all shards, so it takes part in decisions and can lead.
   *
   * Keep an odd number of voters.
   *
   * @param node - The replica, such as `ferricstore2-3`.
   * @returns `true` when the node is a voter.
   * @throws {@link FerricStoreError} when the node you are connected to is not in a group.
   *
   * @example Replace a lost voter
   * ```ts
   * await client.clusterPromote("ferricstore2-3");
   * ```
   */
  async clusterPromote(node: string): Promise<boolean> {
    return okResponse(await this.command("CLUSTER.PROMOTE", node));
  }

  /**
   * Turns a voter into a replica for all shards. It keeps a copy but no longer takes part in
   * decisions.
   *
   * Do not go below the number of voters you need to survive a failure. The server refuses it when
   * too few of the voters that are left could vote.
   *
   * @param node - The voter, such as `ferricstore2-3`.
   * @returns `true` when the node is a replica.
   * @throws {@link FerricStoreError} when the node you are connected to is not in a group, or when
   *   too few voters would be left.
   *
   * @example Make a distant node follow only
   * ```ts
   * await client.clusterDemote("ferricstore2-3");
   * ```
   */
  async clusterDemote(node: string): Promise<boolean> {
    return okResponse(await this.command("CLUSTER.DEMOTE", node));
  }

  /**
   * Reads or changes how the server handles keys with a certain prefix, such as how long it groups
   * writes.
   *
   * A longer window puts more writes into one disk write: more throughput, and each write waits a
   * little longer. Legacy administrative command retained for compatibility; not supported by
   * `ferricstore2`.
   *
   * @param args - `"SET", prefix, field, value`, or `"GET"` with an optional prefix, or
   *   `"RESET", prefix`.
   * @returns `OK` for `SET` and `RESET`. For `GET` a flat array of names and values, one group per
   *   prefix.
   * @throws {@link FerricStoreError} for an unknown field or a value out of range.
   *
   * @example Group the writes of an import for 5 ms
   * ```ts
   * await client.ferricstoreConfig("SET", "import", "window_ms", 5);
   * ```
   */
  async ferricstoreConfig(...args: CommandArgument[]): Promise<unknown> {
    return await this.commandArgs(concatCommandArgs(["FERRICSTORE.CONFIG"], args));
  }

  /**
   * Shows how many reads were answered from memory and how many had to go to disk, per key prefix.
   *
   * Many cold reads on a prefix mean that its data does not fit in memory. Legacy administrative
   * command retained for compatibility; not supported by `ferricstore2`.
   *
   * @param args - `"TOP", n` sets how many prefixes to list. Left out: the server's default number.
   * @returns `hot_reads`, `cold_reads`, `hot_read_pct` and `cold_reads_per_second`, as `Buffer`,
   *   and the busiest prefixes.
   *
   * @example See how often the disk is needed
   * ```ts
   * const hotness = await client.ferricstoreHotness();
   * console.log(`${String(hotness.hot_reads)} from memory, ${String(hotness.cold_reads)} from disk`);
   * ```
   */
  async ferricstoreHotness(...args: CommandArgument[]): Promise<Record<string, unknown>> {
    return parseKvResponse(await this.commandArgs(concatCommandArgs(["FERRICSTORE.HOTNESS"], args)));
  }

  /**
   * Reads the server's metrics as text in the Prometheus format.
   *
   * Legacy administrative command retained for compatibility; not supported by `ferricstore2`. The
   * server can also publish Prometheus metrics on its own HTTP address.
   *
   * @param args - Extra arguments for the server's command. Usually none.
   * @returns One metric per line, with `# HELP` and `# TYPE` lines.
   *
   * @example Serve the metrics from your own health page
   * ```ts
   * const metrics = await client.ferricstoreMetrics();
   * console.log(metrics.split("\n").filter((line) => line.startsWith("ferricstore_connected_clients")));
   * ```
   */
  async ferricstoreMetrics(...args: CommandArgument[]): Promise<string> {
    return textResponse(
      await this.commandArgs(concatCommandArgs(["FERRICSTORE.METRICS"], args)),
      "FERRICSTORE.METRICS"
    );
  }

  /**
   * Finds and removes large values on disk that nothing refers to any more.
   *
   * The server does this by itself; run it by hand after deleting a lot, when you need the space
   * now. Legacy administrative command retained for compatibility; not supported by `ferricstore2`.
   *
   * @param args - None; the server refuses any argument.
   * @returns A flat array of counter names and numbers, such as `deleted_files` and
   *   `deleted_bytes`.
   *
   * @example Clean up after a large deletion
   * ```ts
   * console.log(await client.ferricstoreBlobgc());
   * ```
   */
  async ferricstoreBlobgc(...args: CommandArgument[]): Promise<unknown> {
    return await this.commandArgs(concatCommandArgs(["FERRICSTORE.BLOBGC"], args));
  }

  /**
   * Checks the server's files for damage, and repairs what can be rebuilt.
   *
   * A quick check reads only file information and answers at once. Longer checks and repairs run in
   * the background. Legacy administrative command retained for compatibility; not supported by
   * `ferricstore2`.
   *
   * @param args - `"CHECK"` checks everything, `"CHECK", "SCOPE", scope` one part: `BITCASK`,
   *   `BLOB_REFS` or `FLOW_LMDB`. `"START"` before either runs it in the background,
   *   `"START", "REPAIR", "PROJECTIONS", "SCOPE", "FLOW_LMDB"` rebuilds the Flow query index.
   *   Follow a job with `"STATUS", id`, `"LIST"` or `"CANCEL", id`.
   * @returns An object: `status` and `checks` for a check, `job_id` for a background job, `jobs`
   *   for a list.
   * @throws {@link InvalidCommandError} when the arguments do not form one of these.
   *
   * @example Check everything after a disk problem
   * ```ts
   * const report = await client.ferricstoreDoctor("CHECK") as { status: Buffer };
   * console.log(String(report.status)); // "ok"
   * ```
   */
  async ferricstoreDoctor(...args: CommandArgument[]): Promise<unknown> {
    return await this.commandArgs(concatCommandArgs(["FERRICSTORE.DOCTOR"], args));
  }

  /**
   * Asks the server which optional parts it has.
   *
   * @returns Names with `true` or `false`, such as `acl_management`, `quota_management` and
   *   `flow_observability`.
   *
   * @example Offer quotas only where the server has them
   * ```ts
   * const has = await client.capabilities();
   * if (has.quota_management !== true) console.log("this server has no quotas");
   * ```
   */
  async capabilities(): Promise<Record<string, unknown>> {
    return normalizeAdminResponse(
      await this.command("FERRICSTORE.CAPABILITIES")
    ) as Record<string, unknown>;
  }

  /**
   * Creates a namespace, a key prefix with settings of its own, or updates an existing one.
   *
   * Only servers with namespace management have it, which the open-source server does not: check
   * `namespace_management` in {@link capabilities} first.
   *
   * @param prefix - The namespace's prefix.
   * @param attrs - Settings by name. Left out: none.
   * @returns The namespace as the server stored it.
   * @throws {@link FerricStoreError} with "unsupported management command" when the server has no
   *   namespaces.
   *
   * @example Prepare a namespace for a new customer
   * ```ts
   * if ((await client.capabilities()).namespace_management === true) {
   *   await client.ensureNamespace("customer-42", { owner: "billing" });
   * }
   * ```
   */
  async ensureNamespace(prefix: string, attrs: ManagementPairs = {}): Promise<unknown> {
    return normalizeAdminResponse(
      await this.commandArgs(
        concatCommandArgs(["FERRICSTORE.NAMESPACE", "ENSURE", prefix], managementPairArgs(attrs))
      )
    );
  }

  /**
   * Reads one namespace and its settings.
   *
   * Only servers with namespace management have it; the open-source server does not.
   *
   * @param prefix - The namespace's prefix.
   * @returns The namespace, in the server's own shape.
   * @throws {@link FerricStoreError} with "unsupported management command" when the server has no
   *   namespaces.
   *
   * @example Look at a customer's namespace
   * ```ts
   * if ((await client.capabilities()).namespace_management === true) {
   *   console.log(await client.getNamespace("customer-42"));
   * }
   * ```
   */
  async getNamespace(prefix: string): Promise<unknown> {
    return normalizeAdminResponse(await this.command("FERRICSTORE.NAMESPACE", "GET", prefix));
  }

  /**
   * Lists all namespaces.
   *
   * Only servers with namespace management have it; the open-source server does not.
   *
   * @returns The namespaces, in the server's own shape.
   * @throws {@link FerricStoreError} with "unsupported management command" when the server has no
   *   namespaces.
   *
   * @example Print them
   * ```ts
   * if ((await client.capabilities()).namespace_management === true) {
   *   console.log(await client.listNamespaces());
   * }
   * ```
   */
  async listNamespaces(): Promise<unknown> {
    return normalizeAdminResponse(await this.command("FERRICSTORE.NAMESPACE", "LIST"));
  }

  /**
   * Deletes a namespace.
   *
   * Only servers with namespace management have it; the open-source server does not. Ask your
   * server's manual what happens to the keys in it before you use this.
   *
   * @param prefix - The namespace's prefix.
   * @returns The server's answer.
   * @throws {@link FerricStoreError} with "unsupported management command" when the server has no
   *   namespaces.
   *
   * @example Remove a customer who left
   * ```ts
   * if ((await client.capabilities()).namespace_management === true) {
   *   await client.deleteNamespace("customer-42");
   * }
   * ```
   */
  async deleteNamespace(prefix: string): Promise<unknown> {
    return normalizeAdminResponse(await this.command("FERRICSTORE.NAMESPACE", "DELETE", prefix));
  }

  /**
   * Sets how much one namespace may use.
   *
   * Only servers with quota management have it, which the open-source server does not: check
   * `quota_management` in {@link capabilities} first.
   *
   * @param namespace - The namespace's prefix.
   * @param quotaSpec - Limits by name, as your server documents them.
   * @returns The quota as the server stored it.
   * @throws {@link FerricStoreError} with "unsupported management command" when the server has no
   *   quotas.
   *
   * @example Cap the storage of a trial customer
   * ```ts
   * if ((await client.capabilities()).quota_management === true) {
   *   await client.setQuota("customer-42", { max_keys: 10_000 });
   * }
   * ```
   */
  async setQuota(namespace: string, quotaSpec: ManagementPairs = {}): Promise<unknown> {
    return normalizeAdminResponse(
      await this.commandArgs(
        concatCommandArgs(["FERRICSTORE.QUOTA", "SET", namespace], managementPairArgs(quotaSpec))
      )
    );
  }

  /**
   * Reads the limits of one namespace.
   *
   * Only servers with quota management have it; the open-source server does not.
   *
   * @param namespace - The namespace's prefix.
   * @returns The limits, in the server's own shape.
   * @throws {@link FerricStoreError} with "unsupported management command" when the server has no
   *   quotas.
   *
   * @example Look a customer's limits up
   * ```ts
   * if ((await client.capabilities()).quota_management === true) {
   *   console.log(await client.getQuota("customer-42"));
   * }
   * ```
   */
  async getQuota(namespace: string): Promise<unknown> {
    return normalizeAdminResponse(await this.command("FERRICSTORE.QUOTA", "GET", namespace));
  }

  /**
   * Reads how much of its quota a namespace uses.
   *
   * Legacy administrative command retained for compatibility; not supported by `ferricstore2`.
   *
   * @param namespace - The namespace's prefix.
   * @returns `scope`, and `usage` with `keys`, `bytes`, `flow_count` and `ops_per_sec`. A number
   *   the server does not measure is `null`; the open-source server measures none of them.
   *
   * @example Warn a customer before the limit
   * ```ts
   * console.log(await client.quotaUsage("customer-42"));
   * ```
   */
  async quotaUsage(namespace: string): Promise<unknown> {
    return normalizeAdminResponse(await this.command("FERRICSTORE.QUOTA", "USAGE", namespace));
  }

  /**
   * Reads capabilities, health and totals in one call, in a form made for dashboards.
   *
   * Legacy administrative command retained for compatibility; not supported by `ferricstore2`.
   *
   * @returns Among others `capabilities` and `health` with one entry per shard.
   *
   * @example Fill a status page
   * ```ts
   * const info = await client.clusterInfo();
   * console.log(info.health);
   * ```
   */
  async clusterInfo(): Promise<Record<string, unknown>> {
    return normalizeAdminResponse(
      await this.command("FERRICSTORE.TELEMETRY", "CLUSTER_INFO")
    ) as Record<string, unknown>;
  }

  /**
   * Reads how much one key prefix uses.
   *
   * Legacy administrative command retained for compatibility; not supported by `ferricstore2`.
   *
   * @param prefix - The prefix.
   * @returns `keys`, `bytes`, `flow_count` and `ops_per_sec`. A number the server does not measure
   *   is `null`; the open-source server measures none of them.
   *
   * @example Compare two customers
   * ```ts
   * console.log(await client.namespaceUsage("customer-42"), await client.namespaceUsage("customer-43"));
   * ```
   */
  async namespaceUsage(prefix: string): Promise<Record<string, unknown>> {
    return normalizeAdminResponse(
      await this.command("FERRICSTORE.TELEMETRY", "NAMESPACE_USAGE", prefix)
    ) as Record<string, unknown>;
  }

  /**
   * Searches Flows with a deprecated legacy telemetry command.
   *
   * @deprecated Legacy `FERRICSTORE.TELEMETRY FLOW_QUERY` command; unsupported on
   * `ferricstore2` and embedded nodes. Use {@link query} (`FLOW.QUERY` / FQL1), {@link list},
   * {@link search}, {@link terminals}, or {@link failures} instead.
   * @param attrs - Filters by name, as the old command takes them.
   * @returns The Flows, in the server's own shape.
   *
   * @example The replacement
   * ```ts
   * const orders = await client.list("order", { state: "queued", partitionKey: "customer-42" });
   * console.log(orders.length);
   * ```
   */
  async flowQuery(attrs: ManagementPairs = {}): Promise<unknown[]> {
    const response = normalizeAdminResponse(
      await this.commandArgs(
        concatCommandArgs(["FERRICSTORE.TELEMETRY", "FLOW_QUERY"], managementPairArgs(attrs))
      )
    );
    return arrayResponse(response);
  }

  /**
   * Reads the events of one Flow with a deprecated legacy telemetry command.
   *
   * @deprecated Legacy `FERRICSTORE.TELEMETRY FLOW_HISTORY` command; unsupported on
   * `ferricstore2` and embedded nodes. Use {@link history} (`FLOW.HISTORY`) instead.
   * @param id - The Flow's id.
   * @param attrs - Filters by name, as the old command takes them.
   * @returns The events, in the server's own shape.
   *
   * @example The replacement
   * ```ts
   * const events = await client.history("order-1001", { partitionKey: "customer-42" });
   * console.log(events.length);
   * ```
   */
  async flowHistory(id: string, attrs: ManagementPairs = {}): Promise<unknown[]> {
    const response = normalizeAdminResponse(
      await this.commandArgs(
        concatCommandArgs(
          ["FERRICSTORE.TELEMETRY", "FLOW_HISTORY", id],
          managementPairArgs(attrs)
        )
      )
    );
    return arrayResponse(response);
  }

  /**
   * Creates or replaces an invocation definition: a named job that callers can start over HTTP.
   *
   * A definition says where the work is sent, how large the input may be and how it is spread over
   * partitions. Legacy invocation command retained for compatibility; not supported by
   * `ferricstore2`.
   *
   * @param definition - The definition as an object or as JSON text.
   * @param options - `requestContext` passes the caller's identity on, for servers behind a trusted
   *   proxy.
   * @returns `"OK"`.
   * @throws {@link FerricStoreError} when a field has the wrong type or the name is missing.
   *
   * @example Let callers start "send-email", and never twice for one request
   * ```ts
   * await client.invocationDefinitionPut({
   *   name: "send-email",
   *   target: { kind: "http_endpoint", url: "https://worker.example.com/invocations", timeout_ms: 10_000 },
   *   limits: { idempotency_required: true }
   * });
   * ```
   */
  async invocationDefinitionPut(
    definition: Record<string, unknown> | string,
    options: RequestContextOptions = {}
  ): Promise<unknown> {
    return normalizeAdminResponse(
      await this.commandArgs(commandWithRequestContext(
        "INVOCATION.DEFINITION.PUT",
        [jsonArg(definition)],
        options.requestContext
      ))
    );
  }

  /**
   * Reads one invocation definition.
   *
   * Legacy administrative command retained for compatibility; not supported by `ferricstore2`.
   *
   * @param name - The definition's name.
   * @param options - `requestContext` passes the caller's identity on.
   * @returns The definition as it was stored, or `null` when there is none with that name.
   *
   * @example See where a job is sent
   * ```ts
   * console.log(await client.invocationDefinitionGet("send-email"));
   * ```
   */
  async invocationDefinitionGet(
    name: string,
    options: RequestContextOptions = {}
  ): Promise<unknown> {
    return normalizeAdminResponse(
      await this.commandArgs(commandWithRequestContext(
        "INVOCATION.DEFINITION.GET",
        [name],
        options.requestContext
      ))
    );
  }

  /**
   * Lists all invocation definitions.
   *
   * Legacy administrative command retained for compatibility; not supported by `ferricstore2`.
   *
   * @param options - `requestContext` passes the caller's identity on.
   * @returns The definitions, an empty array when there are none.
   *
   * @example Print how many jobs can be started
   * ```ts
   * console.log(`${(await client.invocationDefinitionList()).length} invocations are defined`);
   * ```
   */
  async invocationDefinitionList(options: RequestContextOptions = {}): Promise<unknown[]> {
    const response = normalizeAdminResponse(
      await this.commandArgs(commandWithRequestContext(
        "INVOCATION.DEFINITION.LIST",
        [],
        options.requestContext
      ))
    );
    return arrayResponse(response);
  }

  /**
   * Starts one job from an invocation definition.
   *
   * The server stores it as a Flow and its runner sends it to the target of the definition. When
   * your own workers do the work, use {@link FerricStoreClient.create}. Legacy invocation command
   * retained for compatibility; not supported by `ferricstore2`.
   *
   * @param name - The definition's name.
   * @param attrs - The job. Its `payload` is what the target receives.
   * @param options - Give an `idempotencyKey`, so that a repeated request starts the job only once.
   * @returns An object with `id`, `flow_type`, `partition_key` and `state`. A repeated key gives
   *   the same `id` again.
   * @throws {@link FerricStoreError} with `definition_not_found`, `idempotency_key_required` or
   *   `payload_too_large`.
   *
   * @example Send a receipt once, even when the request is repeated
   * ```ts
   * await client.invocationCreate(
   *   "send-email",
   *   { payload: { to: "customer-42", template: "receipt" } },
   *   { idempotencyKey: "receipt:order-1001" }
   * );
   * ```
   */
  async invocationCreate(
    name: string,
    attrs: Record<string, unknown>,
    options: InvocationCreateOptions = {}
  ): Promise<unknown> {
    const envelope: Record<string, unknown> = { attrs };
    if (options.context != null) envelope.context = options.context;
    if (options.idempotencyKey != null) envelope.idempotency_key = options.idempotencyKey;
    return normalizeAdminResponse(
      await this.commandArgs(commandWithRequestContext(
        "INVOCATION.CREATE",
        [name, jsonArg(envelope)],
        options.requestContext
      ))
    );
  }

  /**
   * Finds the Flow behind an invocation: its type and partition, not its state.
   *
   * Read the Flow itself for the state and the result. Legacy invocation command retained for
   * compatibility; not supported by `ferricstore2`.
   *
   * @param id - The id that {@link invocationCreate} returned.
   * @param options - `requestContext` passes the caller's identity on.
   * @returns An object with `id`, `name`, `flow_type`, `partition_key` and the rules for its
   *   values.
   * @throws {@link FerricStoreError} with `invocation_not_found` when there is none with that id.
   *
   * @example Check how a job is doing
   * ```ts
   * async function invocationState(id: string): Promise<string | undefined> {
   *   const { partition_key } = await client.invocationGet(id) as { partition_key: string };
   *   return (await client.get(id, { partitionKey: partition_key }))?.state;
   * }
   * ```
   */
  async invocationGet(id: string, options: RequestContextOptions = {}): Promise<unknown> {
    return normalizeAdminResponse(
      await this.commandArgs(commandWithRequestContext(
        "INVOCATION.GET",
        [id],
        options.requestContext
      ))
    );
  }

  /**
   * Lists the partitions that one invocation definition has used.
   *
   * A worker that serves the definition by hand needs them to know where to claim. Legacy
   * invocation command retained for compatibility; not supported by `ferricstore2`.
   *
   * @param name - The definition's name.
   * @param options - `scope` keeps only the partitions of one scope; `requestContext` passes the
   *   caller's identity on.
   * @returns The partition keys, an empty array when nothing was started yet.
   *
   * @example Print them
   * ```ts
   * console.log(await client.invocationPartitionList("send-email"));
   * ```
   */
  async invocationPartitionList(
    name: string,
    options: RequestContextOptions & { scope?: string } = {}
  ): Promise<unknown[]> {
    const args: CommandArgument[] = [name];
    append(args, "SCOPE", options.scope);
    const response = normalizeAdminResponse(
      await this.commandArgs(commandWithRequestContext(
        "INVOCATION.PARTITION.LIST",
        args,
        options.requestContext
      ))
    );
    return arrayResponse(response);
  }
}
