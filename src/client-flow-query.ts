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

/**
 * @internal
 *
 * The methods that find Flows. Use them through {@link FerricStoreClient}.
 *
 * @example The last orders of a customer
 * ```ts
 * console.log(await client.list("order", { partitionKey: "customer-42" }));
 * ```
 */
export class FerricStoreFlowQueryClient extends FerricStoreManagementClient {
  /**
   * Finds or counts Flows with a query in FQL, the server's small query language.
   *
   * Use it for conditions and columns that {@link list} and {@link search} do not have. Three
   * questions are possible: pages of Flows or events (`RETURN RECORDS`), one Flow (`RETURN RECORD`)
   * and an exact number (`RETURN COUNT`). A page or a count must name its partition with
   * `partition_key = @…`.
   *
   * Write values as `@name` and pass them in `params`; never put them into the text. `LIMIT` is 1
   * to 100; the next page needs the cursor of the last one, which is good for five minutes.
   *
   * @param query - The query, beginning with `FROM runs` or `FROM events`.
   * @param params - The values for every `@name` in it.
   * @returns A page with its records and perhaps a cursor, or a count. In records the id is `id`,
   *   texts are bytes, and payloads and results are not included: read those with {@link get}.
   * @throws {@link FlowQueryError} when the query is wrong or too costly. Its `code`, `detail` and
   *   `hint` say what to change.
   *
   * @example Failed orders of a region, the newest first
   * ```ts
   * const page = await client.query(
   *   `FROM runs
   *    WHERE partition_key = @customer AND type = @type AND state = @state AND attribute.region = @region
   *    ORDER BY updated_at_ms DESC LIMIT 20
   *    RETURN RECORDS (run_id, updated_at_ms)`,
   *   { customer: "customer-42", type: "order", state: "failed", region: "eu" }
   * );
   * if (page.kind === "records") for (const record of page.records) console.log(String(record.id));
   * ```
   */
  async query(query: string, params: FlowQueryParameters = {}): Promise<FlowQueryResult> {
    validateFlowQueryText(query);
    if (hasFlowExplainPrefix(query)) {
      throw new TypeError("query does not accept EXPLAIN; use explain or explainAnalyze");
    }
    return decodeFlowQueryResult(await this.executeFlowQuery(query, params));
  }

  /**
   * Shows how the server would answer a query, without running it.
   *
   * Use it when a query is refused as too costly: it names the index that would be used, and what
   * is missing.
   *
   * @param query - The query as for {@link FerricStoreClient.query}, without the word `EXPLAIN`.
   * @param params - The values for every `@name` in it.
   * @returns The plan. For a refused query `status` is `"rejected"` and `diagnostic` says why.
   * @throws {@link FlowQueryError} when the query cannot be read at all.
   *
   * @example Will this query be allowed?
   * ```ts
   * const plan = await client.explain(
   *   "FROM runs WHERE partition_key = @customer AND state = @state ORDER BY updated_at_ms DESC LIMIT 20 RETURN RECORDS",
   *   { customer: "customer-42", state: "failed" }
   * );
   * console.log(plan.status, plan.diagnostic);
   * ```
   */
  async explain(query: string, params: FlowQueryParameters = {}): Promise<FlowExplainResult> {
    return await this.executeExplain("EXPLAIN ", query, params);
  }

  /**
   * Runs a query and shows how much work it was: the plan, and the real numbers beside the
   * estimates.
   *
   * @param query - The query as for {@link FerricStoreClient.query}, without the word `EXPLAIN`.
   * @param params - The values for every `@name` in it.
   * @returns The plan with `actual`. The found records are not included.
   * @throws {@link FlowQueryError} when the query is wrong or refused.
   *
   * @example How many entries does this report read?
   * ```ts
   * const plan = await client.explainAnalyze(
   *   "FROM runs WHERE partition_key = @customer AND type = @type ORDER BY updated_at_ms DESC LIMIT 100 RETURN RECORDS",
   *   { customer: "customer-42", type: "order" }
   * );
   * console.log(plan.actual);
   * ```
   */
  async explainAnalyze(
    query: string,
    params: FlowQueryParameters = {}
  ): Promise<FlowExplainResult> {
    return await this.executeExplain("EXPLAIN ANALYZE ", query, params);
  }

  /**
   * Shows which indexes queries can use, and whether they are ready.
   *
   * @param indexId - One index by its name. Left out: all of them.
   * @returns The indexes with their state and fields.
   * @throws {@link FlowQueryError} when there is no index of that name.
   *
   * @example Are all indexes built after an upgrade?
   * ```ts
   * const status = await client.queryIndexes();
   * console.log(status.indexes.map((index) => `${index.id}: ${index.state}`));
   * ```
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
   * Lists the Flows of a type in one partition and one state, the last changed first.
   *
   * @param type - The kind of work.
   * @param options - The partition (required), the state (`queued` by default, `"any"` for all),
   *   and how many: at most 100.
   * @returns The Flows, without their payloads. An empty list when there are none.
   * @throws `TypeError` without a partition, or for a count over 100. Use {@link query} with a
   *   cursor for more.
   *
   * @example The open orders of a customer
   * ```ts
   * const open = await client.list("order", { partitionKey: "customer-42", state: "queued" });
   * console.log(open.map((order) => order.id));
   * ```
   */
  async list(type: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(buildFlowListQuery(type, options));
  }

  /**
   * Finds Flows in one partition by their attributes or by facts about their states.
   *
   * @param type - The kind of work, or `"any"` when you search by attributes only.
   * @param options - The partition, and at least one attribute or state fact.
   * @returns At most 100 Flows, the last changed first, without their payloads. An empty list when
   *   none match.
   * @throws `TypeError` when neither attributes nor `stateMeta` are given.
   *
   * @example Orders from a campaign
   * ```ts
   * const found = await client.search("order", {
   *   partitionKey: "customer-42",
   *   state: "any",
   *   attributes: { campaign: "spring" }
   * });
   * ```
   */
  async search(type: string, options: SearchOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(buildFlowSearchQuery(type, options));
  }

  /**
   * Lists the Flows of a type that have ended, in whatever way, the latest first.
   *
   * @param type - The kind of work. It must be one type, not `"any"`.
   * @param options - The partition, a time range, and how many: at most 100. Attributes are not
   *   possible here.
   * @returns The completed, failed and cancelled Flows. An empty list when there are none.
   *
   * @example What was finished today?
   * ```ts
   * const midnight = new Date().setHours(0, 0, 0, 0);
   * const done = await client.terminals("order", { partitionKey: "customer-42", fromMs: midnight });
   * ```
   */
  async terminals(type: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(buildFlowTerminalQuery(type, options));
  }

  /**
   * Lists the failed Flows of a type, the latest first.
   *
   * @param type - The kind of work.
   * @param options - The partition, a time range, and how many: at most 100.
   * @returns The failed Flows. Read the error of one with `client.get(id, { payload: true })`.
   *
   * @example Why did they fail?
   * ```ts
   * for (const { id, partitionKey } of await client.failures("order", { partitionKey: "customer-42", count: 10 })) {
   *   const order = await client.get(id, { partitionKey, payload: true });
   *   console.log(id, order?.error);
   * }
   * ```
   */
  async failures(type: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(buildFlowFailureQuery(type, options));
  }

  /**
   * Lists the Flows that name one Flow as their parent.
   *
   * @param parentFlowId - The parent's id.
   * @param options - The partition of the children, and how many: at most 100. `state`,
   *   `terminalOnly` and `attributes` keep only some of them.
   * @returns The children. An empty list when there are none. {@link childResults} also brings what
   *   they returned.
   *
   * @example Which parcels belong to this order?
   * ```ts
   * const parcels = await client.byParent("order-1001", { partitionKey: "customer-42" });
   * ```
   */
  async byParent(parentFlowId: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(
      buildFlowLineageQuery("parent_flow_id", parentFlowId, options)
    );
  }

  /**
   * Lists a whole family: all Flows that come from one first Flow, however many steps down.
   *
   * @param rootFlowId - The first Flow's id.
   * @param options - The partition, and how many: at most 100. `state`, `terminalOnly` and
   *   `attributes` keep only some of them.
   * @returns The Flows. An empty list when there are none.
   *
   * @example Everything that one order started
   * ```ts
   * const family = await client.byRoot("order-1001", { partitionKey: "customer-42" });
   * ```
   */
  async byRoot(rootFlowId: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(
      buildFlowLineageQuery("root_flow_id", rootFlowId, options)
    );
  }

  /**
   * Lists the Flows that carry one correlation id, such as the id of a web request.
   *
   * @param correlationId - The id given as `correlationId` when they were made.
   * @param options - The partition, and how many: at most 100. `state`, `terminalOnly` and
   *   `attributes` keep only some of them.
   * @returns The Flows. An empty list when there are none.
   *
   * @example What did this request set off?
   * ```ts
   * const started = await client.byCorrelation("req-9", { partitionKey: "customer-42" });
   * ```
   */
  async byCorrelation(correlationId: string, options: ReadOptions): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(
      buildFlowLineageQuery("correlation_id", correlationId, options)
    );
  }

  /**
   * Lists Flows whose worker is gone: still `running`, although the lease has run out.
   *
   * Some of these for a moment are normal, because the next claim takes them over. If they stay, no
   * worker of that type is asking for work.
   *
   * @param type - The kind of work. It must be one type, not `"any"`.
   * @param options - The partition, and how long ago the lease must have ended.
   * @returns The Flows, the one that has waited longest first. An empty list when all is well.
   *
   * @example Raise an alarm after five minutes
   * ```ts
   * const abandoned = await client.stuck("video", { partitionKey: "customer-42", olderThanMs: 5 * 60_000 });
   * if (abandoned.length > 0) console.error("no worker takes over", abandoned.map((flow) => flow.id));
   * ```
   */
  async stuck(type: string, options: {
    /** The partition to look in. Required. */
    partitionKey: string;
    /** The most Flows to return, 1 to 100. 100 by default. */
    count?: number;
    /** Only Flows whose lease ended at least this long ago, in milliseconds. 0 by default. */
    olderThanMs?: number;
    /** Compare with this time in place of the current one, in milliseconds since 1970. For tests. */
    nowMs?: number;
  }): Promise<FlowRecord[]> {
    return await this.executeFlowRecordQuery(buildFlowStuckQuery(type, options));
  }

  /**
   * Turns the server's list of Flows into records. For the SDK's own use.
   *
   * @param values - The entries of the answer.
   * @returns The records.
   */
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
