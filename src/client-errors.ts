import type { ClaimHydrationItem, FlowBatchCompletedItem } from "./client-options.js";
import { FerricStoreError } from "./errors.js";
import type { ClaimedItem } from "./types.js";

/**
 * Jobs were claimed, but reading the full record of one of them failed.
 *
 * It happens only with old servers that answer a claim with ids alone. All jobs in {@link claimed}
 * belong to you now: give them back or work on them, or they stay locked until their lease runs
 * out.
 *
 * @example Give the jobs back when the records cannot be read
 * ```ts
 * try {
 *   await client.claimDue("email", { worker: "worker-1", limit: 10 });
 * } catch (error) {
 *   if (!(error instanceof ClaimHydrationError)) throw error;
 *   await client.releaseMany(undefined, [...error.claimed], { reason: "record not readable" });
 * }
 * ```
 */
export class ClaimHydrationError extends FerricStoreError {
  /** Always `flow_claim_hydration_partial`. */
  override readonly code = "flow_claim_hydration_partial";
  /** Every job of the claim, with its lease. You hold them all. */
  readonly claimed: readonly ClaimedItem[];
  /** The position in {@link claimed} of the job whose record could not be read. */
  readonly failedIndex: number;
  /** The records that could be read, with their position in {@link claimed}. */
  readonly hydratedItems: readonly ClaimHydrationItem[];

  /**
   * Makes the error, for a test double.
   *
   * @param cause - Why the read failed.
   * @param claimed - Every job of the claim.
   * @param hydratedItems - The records that could be read.
   * @param failedIndex - The position of the job that could not be read.
   */
  constructor(
    cause: unknown,
    claimed: readonly ClaimedItem[],
    hydratedItems: readonly ClaimHydrationItem[],
    failedIndex: number
  ) {
    const detail = cause instanceof Error
      ? cause.message
      : typeof cause === "string"
        ? cause
        : "fallback read failed";
    super(
      `Legacy claim hydration failed after ${hydratedItems.length} of ${claimed.length} record(s): ${detail}`,
      { cause }
    );
    this.claimed = claimed;
    this.failedIndex = failedIndex;
    this.hydratedItems = hydratedItems;
  }
}

/**
 * A bulk operation stopped half-way: some items are done, the others are not or not known.
 *
 * Large bulk calls are sent in several commands. When one of them fails, the earlier ones have
 * taken
 * effect. {@link completedItems} tells you which, so you can continue with the rest.
 *
 * @example Send only what is missing
 * ```ts
 * const orders = Array.from({ length: 5_000 }, (_, n) => ({ id: `order-${n}` }));
 * try {
 *   await client.createMany("customer-42", orders, { type: "order", independent: true });
 * } catch (error) {
 *   if (!(error instanceof FlowBatchError)) throw error;
 *   const done = new Set(error.completedItems.map((item) => item.index));
 *   console.log(`${orders.filter((_, index) => !done.has(index)).length} orders still to send`);
 * }
 * ```
 */
export class FlowBatchError extends FerricStoreError {
  /** Always `flow_batch_partial`. */
  override readonly code = "flow_batch_partial";
  /** How many items have a confirmed result. */
  readonly completed: number;
  /** The confirmed results, each with its position in the list you passed. */
  readonly completedItems: readonly FlowBatchCompletedItem[];
  /** The bulk command that failed, such as `FLOW.CREATE_MANY`. */
  readonly operation: string;

  /**
   * Makes the error, for a test double.
   *
   * @param operation - The bulk command that failed.
   * @param cause - Why it failed.
   * @param completedItems - The items with a confirmed result.
   */
  constructor(operation: string, cause: unknown, completedItems: readonly FlowBatchCompletedItem[]) {
    const detail = cause instanceof Error
      ? cause.message
      : typeof cause === "string"
        ? cause
        : "batch execution failed";
    super(
      completedItems.length === 0
        ? `${operation} failed before any item result was confirmed: ${detail}`
        : `${operation} failed after ${completedItems.length} confirmed item result(s): ${detail}`,
      { cause }
    );
    this.completed = completedItems.length;
    this.completedItems = completedItems;
    this.operation = operation;
  }
}

export function confirmedFlowBatchItems(results: readonly unknown[]): FlowBatchCompletedItem[] {
  const completed: FlowBatchCompletedItem[] = [];
  for (let index = 0; index < results.length; index += 1) {
    if (Object.hasOwn(results, index)) {
      completed.push({ index, value: results[index] });
    }
  }
  return completed;
}
