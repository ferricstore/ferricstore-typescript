import type { CommandExecutor } from "./adapter-types.js";
import { TopologyNativeAdapterPool } from "./topology.js";

/**
 * Whether `executor` sends each command to the member owning its key: a
 * topology-aware pool, or an executor that says so.
 */
export async function routesByKey(executor: CommandExecutor): Promise<boolean> {
  return executor instanceof TopologyNativeAdapterPool || (await executor.routesByKey?.()) === true;
}
