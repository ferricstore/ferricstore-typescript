import { Buffer } from "node:buffer";
import type { CommandArgument } from "./internal.js";
import { append } from "./internal.js";
import { adminRecordResponse, appendAttributes } from "./client-helpers.js";
import type { FlowAdminRecord } from "./client-admin-options.js";

/** Options of `FerricStoreClient.fork` (FLOW.FORK, server 0.12.25+). */
export interface FlowForkOptions {
  /** The history event of the source to fork from. */
  toEvent: string;
  /** Fork group: 1-64 bytes of letters, digits, `.`, `_` and `-`. */
  group: string;
  /** Arm within the group: 1-32 bytes, same characters. */
  arm: string;
  /** Forks to create, 1-100 (default 1). A larger count adds the missing ones. */
  count?: number;
  /** The source's partition key. */
  partitionKey?: string;
  /** Refuse unless the source is at this version. */
  expectedVersion?: number;
  runAtMs?: number;
  /** Bounds each fork's active life and how long it is kept once terminal (default seven days). */
  ttlMs?: number;
  /** Merged over the event's attributes; names starting with `fork.` are reserved. */
  attributes?: Record<string, CommandArgument>;
  nowMs?: number;
}

/** The forks FLOW.FORK created (or found, on a retry). */
export interface FlowForkResult {
  ids: string[];
  /** `<source type>#fork:<group>:<arm>`; live claims of the source type never see it. */
  type: string;
  /** `__flow_fork__:<group>`; pass it to complete/transition the forks. */
  partitionKey: string;
  group: string;
  arm: string;
  sourceId: string;
  eventId: string;
}

export interface FlowForkRun {
  id: string;
  state: string;
  version: number;
  attempts: number;
  updatedAtMs: number;
}

export interface FlowForkArm {
  type: string;
  counts: Record<string, number>;
  runs: FlowForkRun[];
}

/** FLOW.FORK.GET: a fork group's runs by arm. */
export interface FlowForkGroup {
  group: string;
  partitionKey: string;
  arms: Record<string, FlowForkArm>;
}

/** FLOW.FORK.CANCEL: what closing a fork group did. */
export interface FlowForkCancelResult {
  group: string;
  cancelled: string[];
  alreadyTerminal: number;
  failed: [string, string][];
}

/** @internal */
export function flowForkArgs(id: string, options: FlowForkOptions): CommandArgument[] {
  const args: CommandArgument[] = [
    "FLOW.FORK", id, "TO_EVENT", options.toEvent, "GROUP", options.group, "ARM", options.arm
  ];
  append(args, "COUNT", options.count);
  append(args, "PARTITION", options.partitionKey);
  append(args, "EXPECTED_VERSION", options.expectedVersion);
  append(args, "RUN_AT", options.runAtMs);
  append(args, "TTL_MS", options.ttlMs);
  appendAttributes(args, options.attributes);
  append(args, "NOW", options.nowMs);
  return args;
}

/** @internal */
export function flowForkResult(value: unknown): FlowForkResult {
  const record = adminRecordResponse(value, "FLOW.FORK");
  return {
    ids: list(record.ids).map(text),
    type: text(record.type),
    partitionKey: text(record.partition_key),
    group: text(record.group),
    arm: text(record.arm),
    sourceId: text(record.source_id),
    eventId: text(record.event_id)
  };
}

/** @internal */
export function flowForkGroup(value: unknown): FlowForkGroup {
  const record = adminRecordResponse(value, "FLOW.FORK.GET");
  const arms: Record<string, FlowForkArm> = {};
  for (const [arm, summary] of Object.entries(objectOf(record.arms))) {
    const armRecord = objectOf(summary);
    const counts: Record<string, number> = {};
    for (const [state, count] of Object.entries(objectOf(armRecord.counts))) counts[state] = Number(count);
    arms[arm] = {
      type: text(armRecord.type),
      counts,
      runs: list(armRecord.runs).map((run) => {
        const runRecord = objectOf(run);
        return {
          id: text(runRecord.id),
          state: text(runRecord.state),
          version: Number(runRecord.version),
          attempts: Number(runRecord.attempts),
          updatedAtMs: Number(runRecord.updated_at_ms)
        };
      })
    };
  }
  return { group: text(record.group), partitionKey: text(record.partition_key), arms };
}

/** @internal */
export function flowForkCancelResult(value: unknown): FlowForkCancelResult {
  const record = adminRecordResponse(value, "FLOW.FORK.CANCEL");
  return {
    group: text(record.group),
    cancelled: list(record.cancelled).map(text),
    alreadyTerminal: Number(record.already_terminal ?? 0),
    failed: list(record.failed).map((pair) => {
      const [id, message] = list(pair);
      return [text(id), text(message)] as [string, string];
    })
  };
}

function text(value: unknown): string {
  if (Buffer.isBuffer(value) || value instanceof Uint8Array) return Buffer.from(value).toString("utf8");
  if (typeof value === "string") return value;
  if (typeof value === "number" || typeof value === "bigint" || typeof value === "boolean") return String(value);
  return "";
}

function list(value: unknown): unknown[] {
  return Array.isArray(value) ? value : [];
}

function objectOf(value: unknown): FlowAdminRecord {
  if (value instanceof Map) return Object.fromEntries([...value.entries()].map(([key, item]) => [text(key), item]));
  return value != null && typeof value === "object" && !Array.isArray(value) ? (value as FlowAdminRecord) : {};
}
