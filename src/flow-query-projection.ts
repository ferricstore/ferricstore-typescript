import { Buffer } from "node:buffer";
import {
  FLOW_QUERY_MAX_BYTES,
  isFlowQueryAsciiWhitespaceCode,
  matchesFlowQueryAsciiKeyword,
  trimFlowQueryAsciiWhitespace,
  trimFlowQueryAsciiWhitespaceStart,
  validateFlowQueryText
} from "./flow-query-request.js";

const MAX_PROJECTION_FIELDS = 32;
const MAX_DYNAMIC_NAME_BYTES = 64;
const FIELD_BRAND = Symbol("FerricStoreFlowProjectionField");

/**
 * What a query returns: `"records"` for a page, `"record"` for one Flow. For
 * {@link projectFlowQuery}.
 *
 * @example One Flow
 * ```ts
 * const shape: FlowProjectionShape = "record";
 * const query = projectFlowQuery("FROM runs WHERE run_id = @id", shape, FlowProjection.run.state);
 * ```
 */
export type FlowProjectionShape = "record" | "records";

/**
 * A field of a Flow that a query can return. Take it from {@link FlowProjection.run}.
 *
 * @example Two fields
 * ```ts
 * const columns: FlowRunProjectionField[] = [FlowProjection.run.id, FlowProjection.run.attribute("region")];
 * ```
 */
export interface FlowRunProjectionField {
  /** Always `"runs"`: it fits queries with `FROM runs`. */
  readonly source: "runs";
  /** How the field is written in a query. */
  readonly selector: string;
  /**
   * Marks an object that {@link FlowProjection} made, so that a hand-written one does not
   * type-check.
   */
  readonly [FIELD_BRAND]: true;
}

/**
 * A field of a history event that a query can return. Take it from {@link FlowProjection.event}.
 *
 * @example Two fields
 * ```ts
 * const columns: FlowEventProjectionField[] = [FlowProjection.event.id, FlowProjection.event.field("event")];
 * ```
 */
export interface FlowEventProjectionField {
  /** Always `"events"`: it fits queries with `FROM events`. */
  readonly source: "events";
  /** How the field is written in a query. */
  readonly selector: string;
  /**
   * Marks an object that {@link FlowProjection} made, so that a hand-written one does not
   * type-check.
   */
  readonly [FIELD_BRAND]: true;
}

/**
 * A field that a query can return: of a Flow or of an event.
 *
 * @example How it is written
 * ```ts
 * const column: FlowProjectionField = FlowProjection.run.attribute("customer's region");
 * console.log(column.selector); // attribute['customer''s region']
 * ```
 */
export type FlowProjectionField = FlowRunProjectionField | FlowEventProjectionField;

function field<Source extends "runs" | "events">(
  source: Source,
  selector: string
): Source extends "runs" ? FlowRunProjectionField : FlowEventProjectionField {
  return Object.freeze({ source, selector, [FIELD_BRAND]: true }) as unknown as
    Source extends "runs" ? FlowRunProjectionField : FlowEventProjectionField;
}

/** The fields of a Flow, for queries with `FROM runs`. */
const run = Object.freeze({
  /** The Flow's id. It comes back as `id`. */
  id: field("runs", "run_id"),
  /** What kind of work it is. */
  type: field("runs", "type"),
  /** Where it is now. */
  state: field("runs", "state"),
  /** How many changes it has seen. */
  version: field("runs", "version"),
  /** 0, 1 or 2. */
  priority: field("runs", "priority"),
  /** The group it belongs to. */
  partitionKey: field("runs", "partition_key"),
  /** When it was made, in milliseconds since 1970. */
  createdAtMs: field("runs", "created_at_ms"),
  /** When it last changed, in milliseconds since 1970. */
  updatedAtMs: field("runs", "updated_at_ms"),
  /** When it is due, in milliseconds since 1970. */
  nextRunAtMs: field("runs", "next_run_at_ms"),
  /** Until when a worker holds it, in milliseconds since 1970. */
  leaseDeadlineMs: field("runs", "lease_deadline_ms"),
  /** How many times it was tried again. */
  attempts: field("runs", "attempts"),
  /** While it runs: the state it was claimed from. */
  runState: field("runs", "run_state"),
  /** How long it may take in all, in milliseconds. */
  maxActiveMs: field("runs", "max_active_ms"),
  /** The Flow it came from. */
  parentFlowId: field("runs", "parent_flow_id"),
  /** The first Flow of its family. */
  rootFlowId: field("runs", "root_flow_id"),
  /** Your own id for it. */
  correlationId: field("runs", "correlation_id"),
  /** All its attributes. Take single ones with `attribute(name)`, which makes smaller answers. */
  attributes: field("runs", "attributes"),
  /** All facts about its states. Take single ones with `stateMeta(state, name)`. */
  stateMetadata: field("runs", "state_meta"),
  /**
   * One attribute of a Flow.
   *
   * @param name - The attribute's name, up to 64 bytes.
   * @returns The field for {@link projectFlowQuery}.
   * @throws {@link TypeError} when the name is empty, too long or begins with `__`.
   *
   * @example The region of an order
   * ```ts
   * const region = FlowProjection.run.attribute("region");
   * ```
   */
  attribute(name: string): FlowRunProjectionField {
    return field("runs", `attribute[${quoteName(name, false)}]`);
  },
  /**
   * One fact about one state of a Flow.
   *
   * @param state - The state's name.
   * @param name - The fact's name, up to 64 bytes.
   * @returns The field for {@link projectFlowQuery}.
   * @throws {@link TypeError} when a name is empty or too long.
   *
   * @example Who reviewed it?
   * ```ts
   * const reviewer = FlowProjection.run.stateMeta("review", "reviewer");
   * ```
   */
  stateMeta(state: string, name: string): FlowRunProjectionField {
    return field(
      "runs",
      `state_meta[${quoteName(state, true)}][${quoteName(name, false)}]`
    );
  }
});

/** The fields of a history event, for queries with `FROM events`. */
const event = Object.freeze({
  /** The event's id. */
  id: field("events", "event_id"),
  /** Everything that was noted with the event. */
  fields: field("events", "fields"),
  /**
   * One of the things that were noted with the event, such as `event` or `worker`.
   *
   * @param name - Its name, up to 64 bytes.
   * @returns The field for {@link projectFlowQuery}.
   * @throws {@link TypeError} when the name is empty, too long or begins with `__`.
   *
   * @example The kind of event
   * ```ts
   * const kind = FlowProjection.event.field("event");
   * ```
   */
  field(name: string): FlowEventProjectionField {
    return field("events", `fields[${quoteName(name, false)}]`);
  }
});

/**
 * The fields a query can return, so that names are checked by the compiler and quoted correctly.
 *
 * Use it with {@link projectFlowQuery} when attribute names come from outside.
 *
 * @example Only the columns a table shows
 * ```ts
 * const { run } = FlowProjection;
 * const query = projectFlowQuery(
 *   "FROM runs WHERE partition_key = @customer ORDER BY updated_at_ms DESC LIMIT 50",
 *   "records",
 *   run.id, run.state, run.attribute("region")
 * );
 * const page = await client.query(query, { customer: "customer-42" });
 * ```
 */
export const FlowProjection = Object.freeze({ run, event });

/**
 * Adds the `RETURN` part to a query from a list of fields.
 *
 * Asking only for the fields you use makes answers smaller, and names are quoted for you.
 *
 * @param query - The query without `RETURN`, beginning with `FROM runs` or `FROM events`.
 * @param shape - `"records"` for a page, `"record"` for one Flow.
 * @param fields - 1 to 32 fields from {@link FlowProjection}, all of the kind the query asks for.
 * @returns The whole query for {@link FerricStoreClient.query}.
 * @throws {@link TypeError} when a field does not fit the query, is given twice, or the query has a
 *   `RETURN` already.
 *
 * @example The history of an order, only times and kinds
 * ```ts
 * const { event } = FlowProjection;
 * const query = projectFlowQuery(
 *   "FROM events WHERE run_id = @id ORDER BY event_id ASC LIMIT 100",
 *   "records",
 *   event.id, event.field("event")
 * );
 * const page = await client.query(query, { id: "order-1001" });
 * ```
 */
export function projectFlowQuery(
  query: string,
  shape: FlowProjectionShape,
  ...fields: readonly FlowProjectionField[]
): string {
  validateFlowQueryText(query);
  if (shape !== "record" && shape !== "records") {
    throw new TypeError("Flow query projection shape must be record or records");
  }
  if (fields.length === 0 || fields.length > MAX_PROJECTION_FIELDS) {
    throw new TypeError(
      `Flow query projection must contain 1..${MAX_PROJECTION_FIELDS} fields`
    );
  }
  if (!fields.every((item) => item?.[FIELD_BRAND])) {
    throw new TypeError("Flow query projection accepts only FlowProjection fields");
  }

  const source = querySource(query);
  if (fields.some((item) => item.source !== source)) {
    throw new TypeError(`Flow query projection fields must belong to ${source}`);
  }
  const selectors = fields.map((item) => item.selector);
  if (new Set(selectors).size !== selectors.length) {
    throw new TypeError("Flow query projection contains a duplicate field");
  }
  if (containsReturnKeyword(query)) {
    throw new TypeError("Flow query already contains a RETURN clause");
  }

  const base = stripOptionalTerminator(query);
  const result = `${base} RETURN ${shape.toUpperCase()} (${selectors.join(", ")})`;
  if (Buffer.byteLength(result, "utf8") > FLOW_QUERY_MAX_BYTES) {
    throw new TypeError(`FLOW.QUERY query exceeds ${FLOW_QUERY_MAX_BYTES} bytes`);
  }
  return result;
}

function stripOptionalTerminator(query: string): string {
  const trimmed = trimFlowQueryAsciiWhitespace(query);
  if (!trimmed.endsWith(";")) return trimmed;

  const base = trimFlowQueryAsciiWhitespace(trimmed.slice(0, -1));
  if (base.endsWith(";")) {
    throw new TypeError("Flow query accepts at most one trailing semicolon");
  }
  return base;
}

function querySource(query: string): "runs" | "events" {
  const source = trimFlowQueryAsciiWhitespaceStart(query);
  if (!matchesFlowQueryAsciiKeyword(source, 0, "FROM") ||
      !isFlowQueryAsciiWhitespaceCode(source.charCodeAt(4))) {
    throw new TypeError("Projected Flow query must start with FROM runs or FROM events");
  }
  let offset = 4;
  while (isFlowQueryAsciiWhitespaceCode(source.charCodeAt(offset))) offset += 1;
  for (const candidate of ["runs", "events"] as const) {
    if (matchesFlowQueryAsciiKeyword(source, offset, candidate.toUpperCase())) {
      const boundary = source[offset + candidate.length];
      if (boundary == null || isFlowQueryAsciiWhitespaceCode(boundary.charCodeAt(0))) {
        return candidate;
      }
    }
  }
  throw new TypeError("Projected Flow query must start with FROM runs or FROM events");
}

function containsReturnKeyword(query: string): boolean {
  let quoted = false;
  for (let index = 0; index < query.length;) {
    const character = query.charAt(index);
    if (character === "'") {
      if (quoted && query[index + 1] === "'") {
        index += 2;
        continue;
      }
      quoted = !quoted;
      index += 1;
      continue;
    }
    if (!quoted && /[A-Za-z_]/u.test(character)) {
      let end = index + 1;
      while (end < query.length && /[A-Za-z0-9_]/u.test(query.charAt(end))) end += 1;
      if (query.slice(index, end).toUpperCase() === "RETURN") return true;
      index = end;
      continue;
    }
    index += 1;
  }
  return false;
}

function quoteName(value: string, allowPrivate: boolean): string {
  if (typeof value !== "string") {
    throw new TypeError("Flow query projection metadata name must be text");
  }
  validateUnicodeScalarText(value);
  const size = Buffer.byteLength(value, "utf8");
  if (
    size === 0 ||
    size > MAX_DYNAMIC_NAME_BYTES ||
    (!allowPrivate && value.startsWith("__"))
  ) {
    throw new TypeError(
      `Flow query projection metadata names must be 1..${MAX_DYNAMIC_NAME_BYTES} UTF-8 bytes`
    );
  }
  return `'${value.replaceAll("'", "''")}'`;
}

function validateUnicodeScalarText(value: string): void {
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index);
    if (code >= 0xd800 && code <= 0xdbff) {
      const low = value.charCodeAt(index + 1);
      if (!(low >= 0xdc00 && low <= 0xdfff)) {
        throw new TypeError("Flow query projection metadata name must be valid UTF-8");
      }
      index += 1;
    } else if (code >= 0xdc00 && code <= 0xdfff) {
      throw new TypeError("Flow query projection metadata name must be valid UTF-8");
    }
  }
}
