import type { CommandArgument } from "./internal.js";
import type { ReadOptions, SearchOptions } from "./client-options.js";
import { FerricStoreError } from "./errors.js";
import {
  buildFlowFailureQuery,
  buildFlowLineageQuery,
  buildFlowListQuery,
  buildFlowSearchQuery,
  buildFlowStuckQuery,
  buildFlowTerminalQuery
} from "./flow-query-builder.js";
import {
  flowQueryArgs,
  hasFlowExplainPrefix,
  validateFlowQueryIndexId,
  validateFlowQueryText
} from "./flow-query-request.js";
import {
  decodeFlowExplainResult,
  decodeFlowQueryIndexStatus,
  decodeFlowQueryRecords,
  decodeFlowQueryResult,
  tryDecodeFlowQueryError
} from "./flow-query-response.js";
import type {
  FlowExplainResult,
  FlowQueryIndexStatus,
  FlowQueryParameters,
  FlowQueryResult
} from "./flow-query-types.js";
import { FerricStoreManagementClient } from "./client-management.js";
import { flowRecordFromResp, type FlowRecord } from "./types.js";

/** @internal Query-planner surface shared by the complete Flow client. */
export class FerricStoreFlowQueryClient extends FerricStoreManagementClient {
  /**
   * Executes a parameterized FQL1 query via `FLOW.QUERY` and returns a records
   * page or exact count result.
   *
   * - `FROM runs` collection (`RETURN RECORDS`) and count (`RETURN COUNT`)
   *   queries require exactly one `partition_key = @p` equality predicate.
   * - Point reads (`RETURN RECORD`) require `run_id = @id` (with optional
   *   `partition_key = @p`); `run_id` maps to `"id"` in returned record maps.
   * - `FROM events` requires `run_id = @id` (with optional `partition_key = @p`)
   *   and `ORDER BY event_id ASC|DESC LIMIT n RETURN RECORDS`.
   * - `LIMIT` must be an integer literal `1..=100`, `CURSOR @cursor` must be a
   *   named parameter, and dynamic predicates use `attribute.<name>` /
   *   `attribute['<name>']` and `state_meta.<state>.<name>` /
   *   `state_meta['<state>']['<name>']`.
   * - Throws {@link FlowQueryError} with structured `code`, `detail`, `hint`,
   *   and `position` diagnostics on FQL1 syntax, planning, or scope errors.
   *   Use {@link explain} or {@link explainAnalyze} instead of prefixing
   *   `query` with `EXPLAIN`.
   */
  async query(query: string, params: FlowQueryParameters = {}): Promise<FlowQueryResult> {
    validateFlowQueryText(query);
    if (hasFlowExplainPrefix(query)) {
      throw new TypeError("query does not accept EXPLAIN; use explain or explainAnalyze");
    }
    return decodeFlowQueryResult(await this.executeFlowQuery(query, params));
  }

  /**
   * Plans an FQL1 query via `FLOW.QUERY` with `EXPLAIN` without executing it,
   * returning the chosen index plan, bounds, estimates, and any rejection
   * diagnostic (`status: "rejected"` with `diagnostic`).
   *
   * Pass the base FQL1 query without a leading `EXPLAIN` keyword.
   */
  async explain(query: string, params: FlowQueryParameters = {}): Promise<FlowExplainResult> {
    return await this.executeExplain("EXPLAIN ", query, params);
  }

  /**
   * Plans and executes an FQL1 query via `FLOW.QUERY` with `EXPLAIN ANALYZE`,
   * returning the query plan alongside actual execution usage counters
   * (`actual`).
   *
   * Pass the base FQL1 query without a leading `EXPLAIN` keyword.
   */
  async explainAnalyze(
    query: string,
    params: FlowQueryParameters = {}
  ): Promise<FlowExplainResult> {
    return await this.executeExplain("EXPLAIN ANALYZE ", query, params);
  }

  /**
   * Returns `FLOW.QUERY.INDEXES` lifecycle, coverage, covering-field, format,
   * and statistics metadata for all query indexes, or for a single `indexId`.
   */
  async queryIndexes(indexId?: string): Promise<FlowQueryIndexStatus> {
    const args: CommandArgument[] = ["FLOW.QUERY.INDEXES"];
    if (indexId != null) {
      validateFlowQueryIndexId(indexId);
      args.push(indexId);
    }
    try {
      return decodeFlowQueryIndexStatus(await this.commandArgs(args), indexId);
    } catch (error) {
      this.throwFlowQueryError(error);
    }
  }

  /**
   * Lists runs of `type` within `options.partitionKey` via bounded FQL1
   * `FLOW.QUERY` (defaulting to `state: "queued"`, newest `updated_at_ms`
   * first, up to 100 records).
   */
  async list(type: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(buildFlowListQuery(type, options));
  }

  /**
   * Searches runs within `options.partitionKey` by indexed `attributes` and/or
   * `stateMeta` predicates via bounded FQL1 `FLOW.QUERY` (up to 100 records).
   */
  async search(type: string, options: SearchOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(buildFlowSearchQuery(type, options));
  }

  /**
   * Lists terminal runs (`completed`, `failed`, or `cancelled`) of a concrete
   * `type` within `options.partitionKey` via bounded FQL1 `FLOW.QUERY`.
   */
  async terminals(type: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(buildFlowTerminalQuery(type, options));
  }

  /**
   * Lists failed runs of `type` within `options.partitionKey` via bounded FQL1
   * `FLOW.QUERY`.
   */
  async failures(type: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(buildFlowFailureQuery(type, options));
  }

  /**
   * Lists child runs matching `parent_flow_id` within `options.partitionKey`
   * via bounded FQL1 `FLOW.QUERY`.
   */
  async byParent(parentFlowId: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(
      buildFlowLineageQuery("parent_flow_id", parentFlowId, options)
    );
  }

  /**
   * Lists descendant runs matching `root_flow_id` within `options.partitionKey`
   * via bounded FQL1 `FLOW.QUERY`.
   */
  async byRoot(rootFlowId: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(
      buildFlowLineageQuery("root_flow_id", rootFlowId, options)
    );
  }

  /**
   * Lists runs matching `correlation_id` within `options.partitionKey` via
   * bounded FQL1 `FLOW.QUERY`.
   */
  async byCorrelation(correlationId: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(
      buildFlowLineageQuery("correlation_id", correlationId, options)
    );
  }

  /**
   * Lists running flows of a concrete `type` in `options.partitionKey` whose
   * `lease_deadline_ms` is at or before `nowMs - olderThanMs` via FQL1
   * `FLOW.QUERY`, ordered oldest deadline first.
   */
  async stuck(type: string, options: {
    partitionKey: string;
    count?: number;
    olderThanMs?: number;
    nowMs?: number;
  }): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(buildFlowStuckQuery(type, options));
  }

  protected records(values: unknown[]): FlowRecord[] {
    const records = new Array<FlowRecord>(values.length);
    for (let index = 0; index < values.length; index += 1) {
      if (!Object.hasOwn(values, index)) {
        throw new TypeError(`Flow record response item ${index} is missing`);
      }
      records[index] = flowRecordFromResp(values[index], this.codec);
    }
    return records;
  }

  private async executeFlowQuery(query: string, params: FlowQueryParameters): Promise<unknown> {
    const args = flowQueryArgs(query, params);
    try {
      return await this.commandArgs(args);
    } catch (error) {
      this.throwFlowQueryError(error);
    }
  }

  private async executeFlowRecordQuery(request: {
    readonly query: string;
    readonly params: FlowQueryParameters;
  }): Promise<FlowRecord[]> {
    const response = await this.executeFlowQuery(request.query, request.params);
    return decodeFlowQueryRecords(response, (value) => flowRecordFromResp(value, this.codec));
  }

  private async executeExplain(
    prefix: "EXPLAIN " | "EXPLAIN ANALYZE ",
    query: string,
    params: FlowQueryParameters
  ): Promise<FlowExplainResult> {
    validateFlowQueryText(query);
    if (hasFlowExplainPrefix(query)) {
      throw new TypeError("query already contains an EXPLAIN prefix");
    }
    return decodeFlowExplainResult(await this.executeFlowQuery(prefix + query, params));
  }

  private throwFlowQueryError(error: unknown): never {
    if (error instanceof FerricStoreError) {
      const diagnostic = tryDecodeFlowQueryError(error.raw, error);
      if (diagnostic != null) throw diagnostic;
    }
    throw error;
  }
}
