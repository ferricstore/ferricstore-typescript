import type { FerricStoreClient } from "./client.js";
import { valueMGetEntries } from "./client-values.js";
import { FerricStoreError } from "./errors.js";
import { append, field, text, type CommandArgument } from "./internal.js";

/**
 * How a child is doing: `"running"` until it ends, also while it waits, then `"completed"`,
 * `"failed"` or `"cancelled"`.
 *
 * @example Which children are missing?
 * ```ts
 * const group = await client.childResults("film-7");
 * const missing = group?.children.filter(({ status }: { status: ChildStatus }) => status !== "completed");
 * ```
 */
export type ChildStatus = "running" | "completed" | "failed" | "cancelled";

/**
 * One child of a group: how it is doing and, once it has ended, its result or error.
 *
 * @typeParam TResult - The type of the result after decoding.
 *
 * @example Collect what the children returned
 * ```ts
 * const group = await client.childResults<{ url: string }>("film-7");
 * const done = (group?.children ?? []).filter((child: ChildResult<{ url: string }>) => child.status === "completed");
 * console.log(done.map((child) => child.result?.url));
 * ```
 */
export interface ChildResult<TResult = unknown> {
  /** The child's id. */
  id: string;
  /** Its partition. */
  partitionKey?: string;
  /** How it is doing. See {@link ChildStatus}. */
  status: ChildStatus;
  /** What it returned, when it completed. */
  result?: TResult;
  /** What went wrong, when it failed or was cancelled. */
  error?: unknown;
}

/**
 * The children that one step started, in the order of their ids. From
 * {@link FerricStoreClient.childResults}.
 *
 * @typeParam TResult - The type of the results after decoding.
 *
 * @example Did all of them work?
 * ```ts
 * const group: ChildGroupResults | undefined = await client.childResults("film-7");
 * if (group && group.summary.failed > 0) console.warn(`${group.summary.failed} sizes failed`);
 * ```
 */
export interface ChildGroupResults<TResult = unknown> {
  /** The group's name. */
  groupId: string;
  /** What the parent waits for: all children, any one of them, or none. */
  wait: "all" | "any" | "none";
  /** Whether the wait ended with `success` or `failure`. Not set while the parent still waits. */
  resolved?: "success" | "failure";
  /** How many children there are, and how they ended. */
  summary: {
    /** How many children the group has. */
    total: number;
    /** How many completed. */
    completed: number;
    /** How many failed. */
    failed: number;
    /** How many were cancelled. */
    cancelled: number;
  };
  /** The children themselves. */
  children: ChildResult<TResult>[];
}

const CHILD_STATUSES = new Set<string>(["running", "completed", "failed", "cancelled"]);
const GROUP_WAITS = new Set<string>(["all", "any", "none"]);

/** @internal Reads one child group from the parent record and its child values in one read. */
export async function readChildResults<TResult>(
  client: FerricStoreClient,
  parentId: string,
  options: { readonly partitionKey?: string; readonly groupId?: string; readonly maxBytes?: number }
): Promise<ChildGroupResults<TResult> | undefined> {
  const groupId = options.groupId ?? "default";
  const args: CommandArgument[] = ["FLOW.GET", parentId];
  append(args, "PARTITION", options.partitionKey);
  const record = await client.commandArgs(args);
  if (record == null) return undefined;
  const group = field(field(record, "child_groups"), groupId);
  if (group == null) return undefined;

  const partitions = new Map(entries(field(group, "child_partitions"), "child group partitions"));
  const results = new Map(entries(field(group, "results"), "child group results"));
  const children: ChildResult<TResult>[] = [];
  const refs: string[] = [];
  const refTargets: { child: ChildResult<TResult>; key: "result" | "error" }[] = [];

  for (const [id, rawStatus] of entries(field(group, "children"), "child group children")) {
    const child: ChildResult<TResult> = { id, status: childStatus(rawStatus) };
    const partitionKey = partitions.get(id);
    if (partitionKey != null) child.partitionKey = text(partitionKey);
    const terminal = results.get(id);
    for (const [refField, key] of [["result_ref", "result"], ["error_ref", "error"]] as const) {
      const ref = field(terminal, refField);
      if (ref != null) {
        refs.push(text(ref));
        refTargets.push({ child, key });
      }
    }
    children.push(child);
  }

  const values = await valueMGetEntries(client, refs, { maxBytes: options.maxBytes });
  for (let index = 0; index < values.length; index += 1) {
    const value = values[index];
    const target = refTargets[index];
    if (value?.found === true && target != null) target.child[target.key] = value.value as TResult;
  }

  children.sort((left, right) => (left.id < right.id ? -1 : left.id > right.id ? 1 : 0));
  const resolved = field(group, "resolved");
  return {
    children,
    groupId,
    ...(resolved == null ? {} : { resolved: groupResolution(resolved) }),
    summary: {
      cancelled: count(group, "cancelled"),
      completed: count(group, "completed"),
      failed: count(group, "failed"),
      total: count(group, "total")
    },
    wait: groupWait(field(group, "wait"))
  };
}

function entries(source: unknown, context: string): [string, unknown][] {
  if (source == null) return [];
  if (source instanceof Map) return [...source.entries()].map(([key, value]) => [text(key), value]);
  if (typeof source === "object" && !Array.isArray(source)) return Object.entries(source);
  throw new FerricStoreError(`FLOW.GET ${context} returned an unexpected response`, { raw: source });
}

function childStatus(value: unknown): ChildStatus {
  const status = text(value);
  if (!CHILD_STATUSES.has(status)) {
    throw new FerricStoreError(`FLOW.GET child group returned unknown child status ${status}`, { raw: value });
  }
  return status as ChildStatus;
}

function groupWait(value: unknown): ChildGroupResults["wait"] {
  const wait = text(value);
  if (!GROUP_WAITS.has(wait)) {
    throw new FerricStoreError(`FLOW.GET child group returned unknown wait ${wait}`, { raw: value });
  }
  return wait as ChildGroupResults["wait"];
}

function groupResolution(value: unknown): "success" | "failure" {
  const resolved = text(value);
  if (resolved !== "success" && resolved !== "failure") {
    throw new FerricStoreError(`FLOW.GET child group returned unknown resolution ${resolved}`, { raw: value });
  }
  return resolved;
}

function count(group: unknown, name: string): number {
  const value = field(field(group, "summary"), name);
  const number = typeof value === "bigint" ? Number(value) : value;
  if (typeof number !== "number" || !Number.isSafeInteger(number) || number < 0) {
    throw new FerricStoreError(`FLOW.GET child group returned an invalid ${name} count`, { raw: value });
  }
  return number;
}
