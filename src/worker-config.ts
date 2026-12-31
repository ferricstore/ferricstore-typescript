import type { WorkerConfig } from "./types.js";
import {
  snapshotPreferredPartitions,
  snapshotPreferredStates,
  validatePreferWindow,
  validatePreferenceBounds
} from "./claim-preference.js";
import { snapshotOwnStringArray } from "./string-array-snapshot.js";
import { snapshotWorkerPoolOptions } from "./worker-heartbeat.js";

type WorkflowWorkerConfig = WorkerConfig & { states?: string[] };

/** Captures the complete mutable worker input once, before asynchronous work begins. */
export function snapshotWorkerConfig<T extends WorkflowWorkerConfig>(options: T): T {
  const snapshot = { ...options };
  if (snapshot.partitionKeys != null) {
    snapshot.partitionKeys = snapshotOwnStringArray(snapshot.partitionKeys, "partitionKeys") as string[];
  }
  if (snapshot.workerPool != null) {
    if (snapshot.preferPartitions != null) {
      throw new TypeError("workerPool and preferPartitions are mutually exclusive");
    }
    snapshot.workerPool = snapshotWorkerPoolOptions(snapshot.workerPool);
  }
  if (snapshot.preferPartitions != null && typeof snapshot.preferPartitions !== "function") {
    snapshot.preferPartitions = snapshotPreferredPartitions(snapshot.preferPartitions);
  }
  if (snapshot.preferStates != null && typeof snapshot.preferStates !== "function") {
    snapshot.preferStates = snapshotPreferredStates(snapshot.preferStates);
  }
  validatePreferWindow(
    snapshot.preferPartitions,
    snapshot.preferWindowMs,
    snapshot.preferStates,
    snapshot.workerPool != null
  );
  if (
    Array.isArray(snapshot.preferPartitions)
    && Array.isArray(snapshot.preferStates)
  ) {
    validatePreferenceBounds(snapshot.preferPartitions, snapshot.preferStates);
  }
  if (snapshot.claimValues != null) {
    snapshot.claimValues = snapshotOwnStringArray(snapshot.claimValues, "claimValues") as string[];
  }
  if (snapshot.states != null) {
    snapshot.states = snapshotOwnStringArray(snapshot.states, "states") as string[];
  }
  return Object.freeze(snapshot);
}
