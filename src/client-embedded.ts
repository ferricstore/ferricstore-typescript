import { ownResource, type FerricStoreClientBase } from "./client-base.js";
import type { FerricStoreClientFromUrlOptions } from "./client-options.js";
import { EmbeddedNode, type EmbeddedNodeOptions } from "./embedded-node.js";

/**
 * Options for `FerricStoreClient.embedded()`: the node's and the client's.
 *
 * @example Keep the data in one directory and store objects as JSON
 * ```ts
 * const client = await FerricStoreClient.embedded({ dataDir: "./data", codec: new JsonCodec() });
 * await client.create("order-1001", { type: "order", payload: { total: 41.5 } });
 * await client.close(); // stops the node too
 * ```
 */
export interface EmbeddedClientOptions extends EmbeddedNodeOptions, FerricStoreClientFromUrlOptions {}

const NODE_OPTION_NAMES: ReadonlySet<string> = new Set([
  "binaryPath", "clientClock", "dataDir", "maxInFlightBytes", "nodeArgs", "startTimeoutMs", "stopTimeoutMs"
]);

/**
 * @internal Starts an embedded node, connects a client with `connect`, and has
 * the client's `close()` stop the node.
 */
export async function embeddedClient<T extends FerricStoreClientBase>(
  options: EmbeddedClientOptions,
  connect: (url: string, options: FerricStoreClientFromUrlOptions) => Promise<T>
): Promise<T> {
  const clientOptions = Object.fromEntries(
    Object.entries(options).filter(([name]) => !NODE_OPTION_NAMES.has(name))
  ) as FerricStoreClientFromUrlOptions;
  const node = await EmbeddedNode.start(options);
  try {
    const client = await connect(node.url, clientOptions);
    ownResource(client, async () => await node.stop());
    return client;
  } catch (error) {
    await node.stop();
    throw error;
  }
}
