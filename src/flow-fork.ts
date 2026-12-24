import { Buffer } from "node:buffer";
import type { CommandArgument } from "./internal.js";
import { append } from "./internal.js";
import { adminRecordResponse, appendAttributes } from "./client-helpers.js";
import type { FlowAdminRecord } from "./client-admin-options.js";

/**
 * Which event to copy a Flow from, and what to call the experiment. For
 * {@link FerricStoreClient.fork}.
 *
 * @example Five runs with another prompt
 * ```ts
 * const [created] = await client.history("summary-7") as [Buffer, unknown][];
 * const options: FlowForkOptions = {
 *   toEvent: String(created?.[0]),
 *   group: "shorter-prompt",
 *   arm: "prompt-b",
 *   count: 5,
 *   attributes: { prompt: "b" }
 * };
 * await client.fork("summary-7", options);
 * ```
 */
export interface FlowForkOptions {
  /**
   * The history event to start from, by its id. The copies have the state and the values of that
   * moment.
   */
  toEvent: string;
  /** The experiment's name: 1 to 64 letters, digits, `.`, `_` and `-`. */
  group: string;
  /** The name of the way these copies try: 1 to 32 of the same characters. */
  arm: string;
  /**
   * How many copies, 1 to 100. 1 by default. Asking again with a larger number adds the missing
   * ones.
   */
  count?: number;
  /** The partition of the Flow to copy, when it was made with one. */
  partitionKey?: string;
  /** Copy only if the Flow is still at this version. Not checked by default. */
  expectedVersion?: number;
  /** No worker gets the copies before this time, in milliseconds since 1970. Now by default. */
  runAtMs?: number;
  /**
   * How long each copy may take, and how long it is kept afterwards, in milliseconds. 7 days by
   * default.
   */
  ttlMs?: number;
  /**
   * Attributes for the copies, added to those of the Flow. Names that begin with `fork.` are
   * reserved.
   */
  attributes?: Record<string, CommandArgument>;
  /**
   * A time to use in place of the current one. For tests; ferricstore2 ignores it unless the node
   * runs with `--client-clock true`.
   */
  nowMs?: number;
}

/**
 * The copies that {@link FerricStoreClient.fork} made, or found when the call was repeated.
 *
 * @example Claim the copies for the experiment
 * ```ts
 * const [created] = await client.history("summary-7") as [Buffer, unknown][];
 * const copies: FlowForkResult = await client.fork("summary-7", {
 *   toEvent: String(created?.[0]),
 *   group: "shorter-prompt",
 *   arm: "prompt-b"
 * });
 * const runs = await client.claimJobs("summary", {
 *   worker: "experiment-1",
 *   forkGroup: copies.group,
 *   forkArm: copies.arm
 * });
 * ```
 */
export interface FlowForkResult {
  /** The copies' ids. */
  ids: string[];
  /**
   * The type the server gave them: `<type>#fork:<group>:<arm>`. Claims of the real type never see
   * them; claim with `forkGroup` and `forkArm`.
   */
  type: string;
  /** Their partition, `__flow_fork__:<group>`. Pass it on when you read or finish a copy. */
  partitionKey: string;
  /** The experiment's name. */
  group: string;
  /** The name of the way they try. */
  arm: string;
  /** The Flow they were copied from. */
  sourceId: string;
  /** The event they start from. */
  eventId: string;
}

/**
 * One copy of an experiment, as {@link FerricStoreClient.forkGet} shows it.
 *
 * @example How many attempts did each copy need?
 * ```ts
 * const { arms } = await client.forkGet("shorter-prompt");
 * const runs: FlowForkRun[] = arms["prompt-b"]?.runs ?? [];
 * for (const run of runs) console.log(run.id, run.state, run.attempts);
 * ```
 */
export interface FlowForkRun {
  /** The copy's id. */
  id: string;
  /** Where it is now. */
  state: string;
  /** How many changes it has seen. */
  version: number;
  /** How many times it was tried again. */
  attempts: number;
  /** When it last changed, in milliseconds since 1970. */
  updatedAtMs: number;
}

/**
 * All copies that try the same way.
 *
 * @example Share of successful copies
 * ```ts
 * const { arms } = await client.forkGet("shorter-prompt");
 * const arm: FlowForkArm | undefined = arms["prompt-b"];
 * if (arm) console.log((arm.counts.completed ?? 0) / arm.runs.length);
 * ```
 */
export interface FlowForkArm {
  /** The type the server gave them. */
  type: string;
  /** How many copies are in which state. */
  counts: Record<string, number>;
  /** The copies themselves. */
  runs: FlowForkRun[];
}

/**
 * One experiment with all its arms, from {@link FerricStoreClient.forkGet}.
 *
 * @example Is it over?
 * ```ts
 * const group: FlowForkGroup = await client.forkGet("shorter-prompt");
 * const over = Object.values(group.arms).every((arm) => arm.runs.every((run) => run.state === "completed"));
 * console.log(over);
 * ```
 */
export interface FlowForkGroup {
  /** The experiment's name. */
  group: string;
  /** The partition of all its copies. */
  partitionKey: string;
  /** The arms by name. Empty when there is no such experiment. */
  arms: Record<string, FlowForkArm>;
}

/**
 * What {@link FerricStoreClient.forkCancel} has done.
 *
 * @example Report it
 * ```ts
 * const result: FlowForkCancelResult = await client.forkCancel("shorter-prompt");
 * console.log(`${result.cancelled.length} stopped, ${result.alreadyTerminal} had already ended`);
 * ```
 */
export interface FlowForkCancelResult {
  /** The experiment's name. */
  group: string;
  /** The ids of the copies that were called off. */
  cancelled: string[];
  /** How many had already ended. */
  alreadyTerminal: number;
  /** The copies that could not be cancelled: pairs of id and reason. */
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
