import { RequestTimeoutError } from "./errors.js";
import { okResponse, setLongTimeout, type LongTimer } from "./internal.js";
import { FerricStoreFlowSupportClient } from "./client-flow-support.js";
import { mapUnsupportedV0218Error } from "./native-feature-gates.js";
import { DEFAULT_ARCHIVE_ERASE_TIMEOUT_MS } from "./protocol-flow-archive.js";
import { setCommandTimeoutOverride } from "./server-response-timeout.js";
import {
  archiveEraseArgs,
  archiveEraseResultFromResp,
  archiveGetArgs,
  archiveListArgs,
  archiveListPageFromResp,
  archiveRestoreArgs,
  archiveStatusArgs,
  archiveStatusFromResp,
  archivedFlowRecordFromResp,
  type ArchiveEraseOptions,
  type ArchiveEraseResult,
  type ArchiveGetOptions,
  type ArchiveListOptions,
  type ArchiveListPage,
  type ArchiveRestoreOptions,
  type ArchiveStatus,
  type ArchiveStatusOptions,
  type ArchivedFlowRecord,
  type ArchivedFlowSummary
} from "./flow-archive.js";
import {
  listWorkersArgs,
  workerHeartbeatArgs,
  workerHeartbeatResultFromResp,
  workerLeaveArgs,
  workerPoolListFromResp,
  type ListWorkersOptions,
  type WorkerHeartbeatOptions,
  type WorkerHeartbeatResult,
  type WorkerLeaveOptions,
  type WorkerPoolList
} from "./worker-heartbeat.js";

/**
 * Worker pool coordination (ADR-067) and S3 Flow archive commands (ADR-068). Use them through
 * {@link FerricStoreClient}. Requires `ferricstore2 0.2.18` or newer.
 *
 * @example Check archive status and live workers in a pool
 * ```ts
 * const status = await client.archiveStatus();
 * const pool = await client.listWorkers({ pool: "render" });
 * console.log(status.configured, pool.count);
 * ```
 */
export class FerricStoreArchiveWorkerClient extends FerricStoreFlowSupportClient {
  /**
   * Announces that a worker is alive in a pool and returns the partitions it should prefer
   * (`FLOW.WORKER_HEARTBEAT`, ADR-067). Requires `ferricstore2 0.2.18` or newer.
   *
   * Routed to the cluster leader. Repeat every third of `ttlMs`. When `settling` is `true`, keep
   * prior assigned partitions and adopt the returned list only if the worker has none yet; when
   * `settling` is `false`, always adopt the returned list even if `epoch` has not changed.
   *
   * @param options - Pool name, worker name, candidate partitions (1..1,024), and optional TTL
   *   (1,000..600,000 ms, default 30,000).
   * @returns Assigned partitions, pool epoch, settling flag, and live worker count.
   * @throws {@link FerricStoreError} when the server predates `ferricstore2 0.2.18`.
   *
   * @example Heartbeat a GPU worker and inspect its assigned partitions
   * ```ts
   * const beat = await client.workerHeartbeat({
   *   pool: "render",
   *   worker: "gpu-1",
   *   partitionKeys: ["anime", "photo", "comic", "sketch"],
   *   ttlMs: 30_000
   * });
   * console.log(beat.assignedPartitions, beat.epoch, beat.settling, beat.workers);
   * ```
   */
  async workerHeartbeat(options: WorkerHeartbeatOptions): Promise<WorkerHeartbeatResult> {
    const args = workerHeartbeatArgs(options);
    try {
      return workerHeartbeatResultFromResp(await this.commandArgs(args));
    } catch (error) {
      mapUnsupportedV0218Error(error, "FLOW.WORKER_HEARTBEAT");
    }
  }

  /**
   * Removes a worker from its pool immediately on a clean stop so peers take over its warm
   * partitions without waiting for `ttlMs` to expire (`FLOW.WORKER_LEAVE`, ADR-067). Requires
   * `ferricstore2 0.2.18` or newer.
   *
   * Routed to the cluster leader. Succeeds even if the worker is already absent.
   *
   * @param options - Pool name and worker name.
   * @throws {@link FerricStoreError} when the server predates `ferricstore2 0.2.18`.
   *
   * @example Leave the pool after releasing held Flows
   * ```ts
   * await client.workerLeave({ pool: "render", worker: "gpu-1" });
   * ```
   */
  async workerLeave(options: WorkerLeaveOptions): Promise<void> {
    const args = workerLeaveArgs(options);
    try {
      okResponse(await this.commandArgs(args));
    } catch (error) {
      mapUnsupportedV0218Error(error, "FLOW.WORKER_LEAVE");
    }
  }

  /**
   * Lists the live workers currently registered in a pool (`FLOW.WORKERS`, ADR-067). Requires
   * `ferricstore2 0.2.18` or newer.
   *
   * Routed to the cluster leader. Requires `FLOW.INFO` rights (temporary logins scoped to a Flow
   * `TYPE` cannot run it).
   *
   * @param options - Pool name and optional `limit` (1..1,000, default 100).
   * @returns Total live count, epoch, settling flag, and per-worker assignment summary.
   * @throws {@link FerricStoreError} when the server predates `ferricstore2 0.2.18`.
   *
   * @example Inspect live workers in the render pool
   * ```ts
   * const list = await client.listWorkers({ pool: "render", limit: 50 });
   * for (const item of list.workers) console.log(item.worker, item.assigned, item.expiresInMs);
   * ```
   */
  async listWorkers(options: ListWorkersOptions): Promise<WorkerPoolList> {
    const args = listWorkersArgs(options);
    try {
      return workerPoolListFromResp(await this.commandArgs(args));
    } catch (error) {
      mapUnsupportedV0218Error(error, "FLOW.WORKERS");
    }
  }

  /**
   * Reports S3 Flow archive configuration, per-class pack totals, waiting backlog, last error, and
   * optionally stored object names (`FLOW.ARCHIVE.STATUS`, ADR-068). Requires `ferricstore2 0.2.18`
   * or newer.
   *
   * Routed to the cluster leader.
   *
   * @param options - Set `objects: true` to include stored pack object keys.
   * @returns Archive status snapshot.
   * @throws {@link FerricStoreError} when the server predates `ferricstore2 0.2.18`.
   *
   * @example Check whether the archive is configured and healthy
   * ```ts
   * const status = await client.archiveStatus({ objects: true });
   * console.log(status.configured, status.lastError, status.classes);
   * ```
   */
  async archiveStatus(options: ArchiveStatusOptions = {}): Promise<ArchiveStatus> {
    const args = archiveStatusArgs(options);
    try {
      return archiveStatusFromResp(await this.commandArgs(args));
    } catch (error) {
      mapUnsupportedV0218Error(error, "FLOW.ARCHIVE.STATUS");
    }
  }

  /**
   * Reads one archived Flow from S3 (`FLOW.ARCHIVE.GET`, ADR-068), decoding its payload, result,
   * error, and values with the client's codec just like {@link get}. Requires `ferricstore2 0.2.18`
   * or newer.
   *
   * Answered by any cluster member with archive access. Returns `null` ONLY when no pack holds the
   * Flow; bucket, thaw, damage, and busy errors are always thrown and never converted to `null`.
   * Note that {@link get} never falls back to the archive.
   *
   * @typeParam TPayload - Decoded payload type.
   * @param id - The Flow's id.
   * @param options - Partition key, finish-time window (`fromMs` / `toMs`), trailing `history`
   *   count (0..10,000), and `maxBytes` inline limit.
   * @returns The decoded archived Flow with `archive` provenance (and optional `history`), or
   *   `null` when absent.
   * @throws {@link ArchiveError} or {@link OverloadedError} when the bucket cannot be read, a pack
   *   is frozen/damaged, or the node is busy.
   *
   * @example Read an archived invoice with its last 5 history events
   * ```ts
   * const invoice = await client.archiveGet("invoice-7", { partitionKey: "acme", history: 5 });
   * console.log(invoice?.state, invoice?.archive.archiveClass, invoice?.history?.length);
   * ```
   */
  async archiveGet<TPayload = unknown>(
    id: string,
    options: ArchiveGetOptions = {}
  ): Promise<ArchivedFlowRecord<TPayload> | null> {
    const args = archiveGetArgs(id, options);
    let response: unknown;
    try {
      response = await this.commandArgs(args);
    } catch (error) {
      mapUnsupportedV0218Error(error, "FLOW.ARCHIVE.GET");
    }
    if (response == null) return null;
    return archivedFlowRecordFromResp<TPayload>(response, this.codec, "FLOW.ARCHIVE.GET");
  }

  /**
   * Lists one page of archived Flows of a type from pack indexes (`FLOW.ARCHIVE.LIST`, ADR-068).
   * Requires `ferricstore2 0.2.18` or newer.
   *
   * Answered by any cluster member. Continue paging with the returned `cursor` until `cursor` is
   * `null`, even when a page has zero `flows`. Use {@link iterateArchiveList} to page and
   * deduplicate automatically.
   *
   * @param type - Flow type name.
   * @param options - Optional `partitionKey`, `state`, `fromMs`, `toMs`, `limit` (1..1,000), and
   *   `cursor`.
   * @returns One page of archived Flow summaries, next `cursor` (or `null`), and unreadable packs.
   * @throws {@link FerricStoreError} when the server predates `ferricstore2 0.2.18` or the store
   *   fails.
   *
   * @example List the newest 50 archived invoices for one tenant
   * ```ts
   * const page = await client.archiveList("invoice", { partitionKey: "acme", limit: 50 });
   * console.log(page.flows.length, page.cursor);
   * ```
   */
  async archiveList(type: string, options: ArchiveListOptions = {}): Promise<ArchiveListPage> {
    const args = archiveListArgs(type, options);
    try {
      return archiveListPageFromResp(await this.commandArgs(args));
    } catch (error) {
      mapUnsupportedV0218Error(error, "FLOW.ARCHIVE.LIST");
    }
  }

  /**
   * Iterates all archived Flows matching the filter across every page until `cursor === null`,
   * continuing across empty intermediate pages and deduplicating `(partitionKey, id, version)`.
   *
   * @param type - Flow type name.
   * @param options - Optional `partitionKey`, `state`, `fromMs`, `toMs`, `limit`, and starting
   *   `cursor`.
   * @returns An async generator yielding unique {@link ArchivedFlowSummary} entries.
   *
   * @example Walk every archived invoice for a tenant
   * ```ts
   * for await (const item of client.iterateArchiveList("invoice", { partitionKey: "acme" })) {
   *   console.log(item.id, item.state, item.version);
   * }
   * ```
   */
  async *iterateArchiveList(
    type: string,
    options: ArchiveListOptions = {}
  ): AsyncGenerator<ArchivedFlowSummary, void, undefined> {
    const baseOptions: ArchiveListOptions = { ...options };
    // Validate inputs up front even before the first server round trip.
    archiveListArgs(type, baseOptions);
    const seen = new Set<string>();
    let cursor = baseOptions.cursor;
    for (;;) {
      const page = await this.archiveList(type, { ...baseOptions, cursor });
      for (const flow of page.flows) {
        const key = `${flow.partitionKey.length}:${flow.partitionKey}:${flow.id.length}:${flow.id}:${flow.version}`;
        if (!seen.has(key)) {
          seen.add(key);
          yield flow;
        }
      }
      if (page.cursor == null || page.cursor === cursor) return;
      cursor = page.cursor;
    }
  }

  /**
   * Brings one archived Flow back onto the node as a finished Flow (`FLOW.ARCHIVE.RESTORE`,
   * ADR-068) so it can be read with {@link get}, queried, or rewound. Requires `ferricstore2 0.2.18`
   * or newer.
   *
   * Routed to the cluster leader.
   *
   * @typeParam TPayload - Decoded payload type.
   * @param id - The Flow's id.
   * @param options - Partition key, finish-time window (`fromMs` / `toMs`), and optional
   *   `retentionTtlMs`.
   * @returns The restored Flow decoded with the client's codec plus `archive` metadata.
   * @throws {@link FlowAlreadyExistsError} when the id already exists on the node.
   * @throws {@link FlowNotFoundError} when no matching archived Flow exists.
   * @throws {@link ArchiveError} when a later run is damaged or deleted (pass `toMs`), a referenced
   *   value conflicts or is unreadable, or the Flow is too large.
   * @throws {@link OverloadedError} (`retryable: true`) when the node is busy or short on memory/disk.
   *
   * @example Restore an archived invoice for one day
   * ```ts
   * const restored = await client.archiveRestore("invoice-7", {
   *   partitionKey: "acme",
   *   retentionTtlMs: 86_400_000
   * });
   * console.log(restored.id, restored.archive.pack);
   * ```
   */
  async archiveRestore<TPayload = unknown>(
    id: string,
    options: ArchiveRestoreOptions = {}
  ): Promise<ArchivedFlowRecord<TPayload>> {
    const args = archiveRestoreArgs(id, options);
    try {
      const response = await this.commandArgs(args);
      return archivedFlowRecordFromResp<TPayload>(response, this.codec, "FLOW.ARCHIVE.RESTORE");
    } catch (error) {
      mapUnsupportedV0218Error(error, "FLOW.ARCHIVE.RESTORE");
    }
  }

  /**
   * Permanently removes a Flow from every archive pack that contains it (`FLOW.ARCHIVE.ERASE`,
   * ADR-068). **This cannot be undone.** Requires `ferricstore2 0.2.18` or newer and admin
   * (`FLUSHALL`) rights.
   *
   * Routed to the cluster leader. Defaults to a 60,000 ms timeout and NEVER silently retries or
   * treats errors or timeouts as completed; call it again after resolving the underlying error.
   *
   * @param id - The Flow's id.
   * @param options - Partition key, optional finish-time range (`fromMs` / `toMs`), and optional
   *   `timeoutMs` (default 60,000).
   * @returns Counts of erased Flow runs and rewritten packs, plus what the node still holds (`node`).
   * @throws {@link ArchiveError} with `reason: "erase_incomplete"` when packs remain to be erased.
   * @throws {@link RequestTimeoutError} when the timeout expires (never treated as done).
   * @throws {@link OverloadedError} when another erase or pack upload holds the lock.
   *
   * @example Permanently erase an archived invoice
   * ```ts
   * const erased = await client.archiveErase("invoice-7", { partitionKey: "acme" });
   * console.log(erased.flows, erased.packs, erased.node);
   * ```
   */
  async archiveErase(id: string, options: ArchiveEraseOptions = {}): Promise<ArchiveEraseResult> {
    const args = archiveEraseArgs(id, options);
    const effectiveTimeoutMs = options.timeoutMs ?? DEFAULT_ARCHIVE_ERASE_TIMEOUT_MS;
    if (options.timeoutMs != null) {
      setCommandTimeoutOverride(args, options.timeoutMs);
    }
    let timer: LongTimer | undefined;
    try {
      const request = this.commandArgs(args);
      let response: unknown;
      if (options.timeoutMs != null) {
        const timeout = new Promise<never>((_resolve, reject) => {
          timer = setLongTimeout(() => {
            reject(new RequestTimeoutError(effectiveTimeoutMs, "possibly_sent"));
          }, effectiveTimeoutMs);
          timer.unref();
        });
        // Prevent unhandled rejection if local timeout fires before the underlying request settles.
        void request.catch(() => undefined);
        response = await Promise.race([request, timeout]);
      } else {
        response = await request;
      }
      return archiveEraseResultFromResp(response);
    } catch (error) {
      return mapUnsupportedV0218Error(error, "FLOW.ARCHIVE.ERASE");
    } finally {
      timer?.cancel();
    }
  }
}
