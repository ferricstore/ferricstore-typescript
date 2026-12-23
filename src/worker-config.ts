import type { WorkerConfig } from "./types.js";
import { snapshotPreferredPartitions, validatePreferWindow } from "./claim-preference.js";
import { snapshotOwnStringArray } from "./string-array-snapshot.js";

type WorkflowWorkerConfig = WorkerConfig & { states?: string[] };

/** Captures the complete mutable worker input once, before asynchronous work begins. */
export function snapshotWorkerConfig<T extends WorkflowWorkerConfig>(options: T): T {
  const snapshot = { ...options };
  if (snapshot.partitionKeys != null) {
    snapshot.partitionKeys = snapshotOwnStringArray(snapshot.partitionKeys, "partitionKeys") as string[];
  }
  if (snapshot.preferPartitions != null && typeof snapshot.preferPartitions !== "function") {
    snapshot.preferPartitions = snapshotPreferredPartitions(snapshot.preferPartitions);
  }
  validatePreferWindow(snapshot.preferPartitions, snapshot.preferWindowMs);
  if (snapshot.claimValues != null) {
    snapshot.claimValues = snapshotOwnStringArray(snapshot.claimValues, "claimValues") as string[];
  }
  if (snapshot.states != null) {
    snapshot.states = snapshotOwnStringArray(snapshot.states, "states") as string[];
  }
  return Object.freeze(snapshot);
}
