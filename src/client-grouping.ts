import { autoPartitionKeyForId } from "./internal.js";
import type { CreateItem } from "./types.js";

interface AutoPartitionItemGroup {
  /** The auto bucket every item falls in; absent for a whole AUTO batch. */
  readonly bucket: string | undefined;
  readonly indices: number[];
  readonly items: CreateItem[];
}

/** @internal Reject sparse producer arrays before any batch can be dispatched. */
export function assertDenseCreateItems(items: readonly CreateItem[], operation: string): void {
  for (let index = 0; index < items.length; index += 1) {
    if (!Object.hasOwn(items, index) || items[index] == null) {
      throw new TypeError(`${operation} items must be dense`);
    }
  }
}

/** @internal Group auto-partition producer items in one linear pass. */
export function groupAutoPartitionItems(items: readonly CreateItem[]): AutoPartitionItemGroup[] {
  const byBucket = new Map<string, AutoPartitionItemGroup>();
  for (let index = 0; index < items.length; index += 1) {
    const item = items[index];
    if (!Object.hasOwn(items, index) || item == null) {
      throw new TypeError("enqueueMany items must be dense");
    }
    const bucket = autoPartitionKeyForId(item.id);
    const existing = byBucket.get(bucket);
    if (existing == null) {
      byBucket.set(bucket, { bucket, indices: [index], items: [item] });
    } else {
      existing.indices.push(index);
      existing.items.push(item);
    }
  }
  return [...byBucket.values()];
}

/**
 * Most value bytes one AUTO request carries. Eight such requests in flight
 * (the default auto-partition concurrency) fill half the native client's
 * 64 MiB write queue, and each stays well under a 16 MiB frame.
 */
export const AUTO_BATCH_MAX_BYTES = 4 * 1024 * 1024;

/**
 * @internal Producer items in AUTO requests, in order: each closes at
 * `batchSize` items or before passing `maxBytes`; a bigger item goes alone.
 */
export function autoBatchGroups(
  items: readonly CreateItem[],
  batchSize: number,
  bytes: (item: CreateItem) => number,
  maxBytes = AUTO_BATCH_MAX_BYTES
): AutoPartitionItemGroup[] {
  const groups: AutoPartitionItemGroup[] = [];
  let group: AutoPartitionItemGroup | undefined;
  let groupBytes = 0;
  for (const [index, item] of items.entries()) {
    const size = bytes(item);
    if (group == null || group.items.length >= batchSize || groupBytes + size > maxBytes) {
      group = { bucket: undefined, indices: [], items: [] };
      groups.push(group);
      groupBytes = 0;
    }
    group.indices.push(index);
    group.items.push(item);
    groupBytes += size;
  }
  return groups;
}
