import {
  append,
  appendBool,
  integer,
  type CommandArgument
} from "./internal.js";
import type {
  AdminListOptions,
  ApprovalListOptions,
  ApprovalRequestOptions,
  AttributeQueryOptions,
  BudgetCommitOptions,
  BudgetReserveOptions,
  CircuitOpenOptions,
  EffectCompensateOptions,
  EffectConfirmOptions,
  EffectFailOptions,
  EffectReserveOptions,
  EffectStatusOptions,
  FlowAdminRecord,
  FlowStatsOptions,
  GovernanceLedgerOptions,
  LimitAmountOptions,
  LimitLeaseOptions,
  LimitListOptions,
  LimitReleaseOptions
} from "./client-options.js";
import {
  adminListArgs,
  adminRecordList,
  adminRecordResponse,
  appendAttributeQueryOptions,
  appendAttributes,
  approvalListArgs,
  optionalAdminRecord
} from "./client-helpers.js";
import { FerricStoreScheduleClient } from "./client-schedules.js";
import { snapshotOwnStringArray } from "./string-array-snapshot.js";

/**
 * @internal
 *
 * The methods that count Flows and that guard what they do outside: effects, approvals, budgets,
 * limits and circuits. Use them through {@link FerricStoreClient}.
 *
 * @example Count failed orders
 * ```ts
 * console.log(await client.countByState("order", "failed"));
 * ```
 */
export class FerricStoreManagementClient extends FerricStoreScheduleClient {
  /**
   * Counts the Flows of a type in one state, also by partition and attribute.
   *
   * @param type - The kind of work.
   * @param options - The state (`queued` by default), the partition, and attributes.
   * @returns An object with `count`, and the `type`, `state` and `attributes` that were counted.
   *
   * @example Failed orders of one region
   * ```ts
   * const { count } = await client.stats("order", {
   *   state: "failed",
   *   partitionKey: "customer-42",
   *   attributes: { region: "eu" }
   * });
   * console.log(`${count} failed orders in the EU`);
   * ```
   */
  async stats(type: string, options: FlowStatsOptions = {}): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = ["FLOW.STATS", type];
    append(args, "STATE", options.state);
    append(args, "COUNT", options.count);
    append(args, "PARTITION", options.partitionKey);
    appendAttributes(args, options.attributes);
    appendBool(args, "CONSISTENT_PROJECTION", options.consistentProjection);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.STATS");
  }

  /**
   * Counts the Flows of a type in one state, and returns the number itself. The short form of
   * {@link stats}.
   *
   * @param type - The kind of work.
   * @param state - The state to count.
   * @param options - The partition and attributes. Left out: Flows that were made without a
   *   partition.
   * @returns The number, 0 when there are none.
   *
   * @example Warn when too many e-mails wait
   * ```ts
   * if (await client.countByState("email", "queued") > 10_000) console.warn("the mailers fall behind");
   * ```
   */
  async countByState(
    type: string,
    state: string,
    options: Omit<FlowStatsOptions, "state" | "count"> = {}
  ): Promise<number> {
    const stats = await this.stats(type, { ...options, state });
    if (!("count" in stats)) throw new TypeError("FLOW.STATS response missing count");
    return integer(stats.count);
  }

  /**
   * Lists which attribute names the Flows of a type have, and how many Flows have each.
   *
   * Only names that the type's policy lists in `indexedAttributes` are counted. Without a `state`,
   * only Flows in the state `queued` are looked at.
   *
   * @param type - The kind of work.
   * @param options - The state, the partition, and how many names at most.
   * @returns Objects with `name` and `count`. Names are bytes; use `String(name)`.
   *
   * @example What can I filter orders by?
   * ```ts
   * for (const { name, count } of await client.attributes("order", { state: "any" })) {
   *   console.log(String(name), count);
   * }
   * ```
   */
  async attributes(type: string, options: AttributeQueryOptions = {}): Promise<FlowAdminRecord[]> {
    const args: CommandArgument[] = ["FLOW.ATTRIBUTES", type];
    appendAttributeQueryOptions(args, options);
    return adminRecordList(await this.commandArgs(args), "FLOW.ATTRIBUTES");
  }

  /**
   * Lists the values of one attribute, and how many Flows have each. Good for a filter menu or a
   * small report.
   *
   * The type's policy must list the attribute in `indexedAttributes`. Without a `state`, only Flows
   * in the state `queued` are looked at.
   *
   * @param type - The kind of work.
   * @param attribute - The attribute's name.
   * @param options - The state, the partition, and how many values at most.
   * @returns Objects with `value` and `count`. Text values are bytes; use `String(value)`. An empty
   *   list when it is not indexed.
   *
   * @example Orders by region
   * ```ts
   * await client.installPolicy("order", { indexedAttributes: ["region"] });
   * for (const { value, count } of await client.attributeValues("order", "region", { state: "any" })) {
   *   console.log(String(value), count);
   * }
   * ```
   */
  async attributeValues(
    type: string,
    attribute: string,
    options: AttributeQueryOptions = {}
  ): Promise<FlowAdminRecord[]> {
    const args: CommandArgument[] = ["FLOW.ATTRIBUTE_VALUES", type, attribute];
    appendAttributeQueryOptions(args, options);
    return adminRecordList(await this.commandArgs(args), "FLOW.ATTRIBUTE_VALUES");
  }

  /**
   * Writes down what you are about to do in another system, before you do it.
   *
   * An effect is something outside that cannot be undone by the server, such as a charge. Reserve
   * it, do it, then {@link effectConfirm} it. If the worker dies in between, the next one sees from
   * the answer that it may have happened, and asks the other system before it charges again.
   *
   * @param id - The Flow's id. You hold it.
   * @param effectKey - The effect's name in this Flow, such as `charge`.
   * @param effectType - What kind it is, such as `payment`.
   * @param options - The claim's tokens, a hash of what will be done, and the key you give the
   *   other system. All four are required by the server.
   * @returns The effect. `decision` is `reserved` for a new one, and `already_reserved` when an
   *   earlier attempt got at least this far. Then `status` says how far: `reserved` (nobody knows
   *   whether it happened), `confirmed` (it did), `failed` or `compensated`.
   * @throws {@link FerricStoreError} when the same effect was reserved with another digest.
   *   `error.raw` has the server's `code`, `GOVERNANCE_CONFLICT`. FerricStore 0.12.26 sends the
   *   reason in a form this version cannot read; the message is then about a "duplicate map key".
   * @throws {@link StaleLeaseError} when you no longer hold the Flow.
   *
   * @example Charge a card once, whatever happens to the worker
   * ```ts
   * const effect = await client.effectReserve(job.id, "charge", "payment", {
   *   ...job,
   *   operationDigest: "sha256:amount=1999;currency=EUR",
   *   idempotencyKey: `${job.id}:charge`
   * });
   * if (String(effect.status) !== "confirmed") {
   *   const charge = await chargeCard(`${job.id}:charge`, 1_999);
   *   await client.effectConfirm(job.id, "charge", { ...job, externalId: charge.id });
   * }
   * ```
   */
  async effectReserve(
    id: string,
    effectKey: string,
    effectType: string,
    options: EffectReserveOptions
  ): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = [
      "FLOW.EFFECT.RESERVE", id, "EFFECT_KEY", effectKey, "EFFECT_TYPE", effectType
    ];
    append(args, "PARTITION", options.partitionKey);
    append(args, "LEASE_TOKEN", options.leaseToken);
    append(args, "FENCING", options.fencingToken);
    append(args, "OPERATION_DIGEST", options.operationDigest);
    append(args, "IDEMPOTENCY_KEY", options.idempotencyKey);
    append(args, "GOVERNANCE_SCOPE", options.governanceScope);
    append(args, "NOW", options.nowMs);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.EFFECT.RESERVE");
  }

  /**
   * Notes that a reserved effect has happened. This is final.
   *
   * @param id - The Flow's id. You hold it.
   * @param effectKey - The effect's name.
   * @param options - The claim's tokens, and what the other system calls it.
   * @returns The effect, with `decision` `confirmed`, or `already_applied` when it was confirmed
   *   before.
   * @throws {@link FlowNotFoundError} when it was never reserved.
   * @throws {@link FerricStoreError} when it has failed or been undone.
   * @throws {@link StaleLeaseError} when you no longer hold the Flow.
   *
   * @example The charge went through
   * ```ts
   * await client.effectConfirm(job.id, "charge", { ...job, externalId: "ch_123" });
   * ```
   */
  async effectConfirm(id: string, effectKey: string, options: EffectConfirmOptions = {}): Promise<FlowAdminRecord> {
    return await this.effectStatus("FLOW.EFFECT.CONFIRM", id, effectKey, options);
  }

  /**
   * Notes that a reserved effect did not happen. This is final.
   *
   * @param id - The Flow's id. You hold it.
   * @param effectKey - The effect's name.
   * @param options - The claim's tokens, and the other system's error.
   * @returns The effect as it is now.
   * @throws {@link FlowNotFoundError} when it was never reserved.
   * @throws {@link FerricStoreError} when it has already ended another way.
   * @throws {@link StaleLeaseError} when you no longer hold the Flow.
   *
   * @example The card was declined
   * ```ts
   * await client.effectFail(job.id, "charge", { ...job, error: "card_declined" });
   * ```
   */
  async effectFail(id: string, effectKey: string, options: EffectFailOptions = {}): Promise<FlowAdminRecord> {
    return await this.effectStatus("FLOW.EFFECT.FAIL", id, effectKey, options);
  }

  /**
   * Notes that a reserved effect was taken back before it was confirmed.
   *
   * A confirmed effect stays confirmed: to give money back, reserve a new effect such as `refund`.
   *
   * @param id - The Flow's id. You hold it.
   * @param effectKey - The effect's name.
   * @param options - The claim's tokens, and why.
   * @returns The effect as it is now.
   * @throws {@link FlowNotFoundError} when it was never reserved.
   * @throws {@link FerricStoreError} when it has already ended another way.
   * @throws {@link StaleLeaseError} when you no longer hold the Flow.
   *
   * @example The courier was cancelled in time
   * ```ts
   * await client.effectCompensate(job.id, "book-courier", { ...job, reason: "customer changed the address" });
   * ```
   */
  async effectCompensate(
    id: string,
    effectKey: string,
    options: EffectCompensateOptions = {}
  ): Promise<FlowAdminRecord> {
    return await this.effectStatus("FLOW.EFFECT.COMPENSATE", id, effectKey, options);
  }

  /**
   * Reads one effect of a Flow.
   *
   * @param id - The Flow's id.
   * @param effectKey - The effect's name.
   * @param options - The Flow's partition.
   * @returns The effect with its `status` and what was noted, or `null` when there is none.
   *
   * @example Was this order charged?
   * ```ts
   * const charge = await client.effectGet("order-1001", "charge");
   * console.log(charge ? String(charge.status) : "never tried");
   * ```
   */
  async effectGet(
    id: string,
    effectKey: string,
    options: {
      /** The Flow's partition, when it was made with one. */
      partitionKey?: string;
    } = {}
  ): Promise<FlowAdminRecord | null> {
    const args: CommandArgument[] = ["FLOW.EFFECT.GET", id, "EFFECT_KEY", effectKey];
    append(args, "PARTITION", options.partitionKey);
    return optionalAdminRecord(await this.commandArgs(args), "FLOW.EFFECT.GET");
  }

  private async effectStatus(
    command: string,
    id: string,
    effectKey: string,
    options: EffectStatusOptions & {
      externalId?: string;
      error?: string;
      reason?: string;
      latencyMs?: number;
    }
  ): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = [command, id, "EFFECT_KEY", effectKey];
    append(args, "PARTITION", options.partitionKey);
    append(args, "LEASE_TOKEN", options.leaseToken);
    append(args, "FENCING", options.fencingToken);
    append(args, "EXTERNAL_ID", options.externalId);
    append(args, "ERROR", options.error);
    append(args, "REASON", options.reason);
    append(args, "LATENCY_MS", options.latencyMs);
    append(args, "NOW", options.nowMs);
    return adminRecordResponse(await this.commandArgs(args), command);
  }

  /**
   * Asks a person for a decision, and keeps the question until it is answered.
   *
   * The approval is only a record: show it in your own screen, and when somebody decides, send the
   * Flow a {@link signal}. Nothing moves by itself.
   *
   * @param id - The approval's own id.
   * @param options - What it is about, which Flow asks, why, and until when.
   * @returns The approval, with `status` `pending`.
   * @throws {@link FerricStoreError} when the id is taken.
   *
   * @example Ask before a refund, and let the order wait
   * ```ts
   * await client.approvalRequest("refund-1001", { flowId: job.id, scope: "refunds", reason: "refund of 900 EUR" });
   * await client.transition(job.id, { ...job, fromState: "running", toState: "waiting-for-approval" });
   * ```
   */
  async approvalRequest(id: string, options: ApprovalRequestOptions): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = [
      "FLOW.APPROVAL.REQUEST", id, "FLOW_ID", options.flowId, "SCOPE", options.scope
    ];
    append(args, "REASON", options.reason);
    append(args, "REQUESTED_BY", options.requestedBy);
    append(args, "ASSIGNEES", options.assignees);
    append(args, "POLICY_HASH", options.policyHash);
    append(args, "POLICY_VERSION", options.policyVersion);
    append(args, "TIMEOUT_MS", options.timeoutMs);
    append(args, "EXPIRES_AT_MS", options.expiresAtMs);
    append(args, "NOW", options.nowMs);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.APPROVAL.REQUEST");
  }

  /**
   * Records a yes. Send the Flow a {@link signal} afterwards.
   *
   * @param id - The approval's id.
   * @param options - Who decided, and why.
   * @returns The approval, with `status` `approved`.
   * @throws {@link FlowNotFoundError} when there is no such approval.
   * @throws {@link FerricStoreError} when it was already decided, also in the same way, or has
   *   expired.
   *
   * @example The button in your back office
   * ```ts
   * await client.approvalApprove("refund-1001", { approver: "team-lead" });
   * await client.signal("order-1001", {
   *   signal: "refund-approved",
   *   ifState: "waiting-for-approval",
   *   transitionTo: "refund"
   * });
   * ```
   */
  async approvalApprove(
    id: string,
    options: {
      /** Who said yes. */
      approver: string;
      /** Why. Kept with the approval. */
      reason?: string;
      /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
      nowMs?: number;
    }
  ): Promise<FlowAdminRecord> {
    return await this.approvalStatus("FLOW.APPROVAL.APPROVE", id, options);
  }

  /**
   * Records a no. Send the Flow a {@link signal} afterwards.
   *
   * @param id - The approval's id.
   * @param options - Who decided, and why.
   * @returns The approval, with `status` `rejected`.
   * @throws {@link FlowNotFoundError} when there is no such approval.
   * @throws {@link FerricStoreError} when it was already decided, or has expired.
   *
   * @example Turn a refund down
   * ```ts
   * await client.approvalReject("refund-1001", { approver: "team-lead", reason: "outside the refund period" });
   * ```
   */
  async approvalReject(
    id: string,
    options: {
      /** Who said no. */
      approver: string;
      /** Why. Kept with the approval. */
      reason?: string;
      /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
      nowMs?: number;
    }
  ): Promise<FlowAdminRecord> {
    return await this.approvalStatus("FLOW.APPROVAL.REJECT", id, options);
  }

  private async approvalStatus(
    command: string,
    id: string,
    options: { approver: string; reason?: string; nowMs?: number }
  ): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = [command, id, "APPROVER", options.approver];
    append(args, "REASON", options.reason);
    append(args, "NOW", options.nowMs);
    return adminRecordResponse(await this.commandArgs(args), command);
  }

  /**
   * Reads one approval.
   *
   * @param id - The approval's id.
   * @returns The approval, with `status` `pending`, `approved`, `rejected` or `expired`. `null`
   *   when there is none.
   *
   * @example Has somebody decided?
   * ```ts
   * const approval = await client.approvalGet("refund-1001");
   * console.log(String(approval?.status));
   * ```
   */
  async approvalGet(id: string): Promise<FlowAdminRecord | null> {
    return optionalAdminRecord(await this.command("FLOW.APPROVAL.GET", id), "FLOW.APPROVAL.GET");
  }

  /**
   * Lists approvals, for example those that wait for a decision.
   *
   * @param options - Filters by status, subject or Flow, and how many at most.
   * @returns The approvals. An empty list when none match.
   *
   * @example Fill the inbox of the refunds team
   * ```ts
   * for (const approval of await client.approvalList({ status: "pending", scope: "refunds" })) {
   *   console.log(String(approval.id), String(approval.reason));
   * }
   * ```
   */
  async approvalList(options: ApprovalListOptions = {}): Promise<FlowAdminRecord[]> {
    const args = approvalListArgs("FLOW.APPROVAL.LIST", options);
    return adminRecordList(await this.commandArgs(args), "FLOW.APPROVAL.LIST");
  }

  /**
   * Counts effects, approvals, budgets, limits and circuits, for a status page.
   *
   * @param options - One subject, partition or Flow. Left out: everything.
   * @returns The numbers by area.
   *
   * @example The numbers for a dashboard
   * ```ts
   * console.log(await client.governanceOverview());
   * ```
   */
  async governanceOverview(options: ApprovalListOptions = {}): Promise<FlowAdminRecord> {
    const args = approvalListArgs("FLOW.GOVERNANCE.OVERVIEW", options);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.GOVERNANCE.OVERVIEW");
  }

  /**
   * Tells all workers to leave a broken service alone for a while.
   *
   * A circuit is a switch that you set and read; the server neither counts failures nor holds work
   * back. Workers ask {@link circuitGet} before they call the service.
   *
   * @param scope - The service, such as `payments`.
   * @param options - For how long.
   * @returns The circuit, with `status` `open`, `opened_at_ms` and `open_ms`.
   *
   * @example Three errors in a row: give the payment service a minute
   * ```ts
   * await client.circuitOpen("payments", { openMs: 60_000 });
   * ```
   */
  async circuitOpen(scope: string, options: CircuitOpenOptions = {}): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = ["FLOW.CIRCUIT.OPEN", scope];
    append(args, "OPEN_MS", options.openMs);
    append(args, "FAILURE_THRESHOLD", options.failureThreshold);
    append(args, "NOW", options.nowMs);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.CIRCUIT.OPEN");
  }

  /**
   * Tells all workers that a service works again.
   *
   * @param scope - The service.
   * @param options - A time to use, for tests.
   * @returns The circuit, with `status` `closed`.
   *
   * @example The test call went through
   * ```ts
   * await client.circuitClose("payments");
   * ```
   */
  async circuitClose(scope: string, options: {
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
  } = {}): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = ["FLOW.CIRCUIT.CLOSE", scope];
    append(args, "NOW", options.nowMs);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.CIRCUIT.CLOSE");
  }

  /**
   * Reads the switch of a service.
   *
   * The status stays `open` after the time is over: compare `opened_at_ms + open_ms` with the clock
   * yourself.
   *
   * @param scope - The service.
   * @returns The circuit, or `null` when it was never opened.
   *
   * @example Put a payment back while the service rests
   * ```ts
   * const circuit = await client.circuitGet("payments");
   * const restsUntil = Number(circuit?.opened_at_ms ?? 0) + Number(circuit?.open_ms ?? 0);
   * if (String(circuit?.status) === "open" && Date.now() < restsUntil) {
   *   await client.release(job.id, { ...job, reason: "payments resting", runAtMs: restsUntil });
   * }
   * ```
   */
  async circuitGet(scope: string): Promise<FlowAdminRecord | null> {
    return optionalAdminRecord(await this.command("FLOW.CIRCUIT.GET", scope), "FLOW.CIRCUIT.GET");
  }

  /**
   * Sets part of a budget aside before you spend it.
   *
   * A budget is an amount per time, such as tokens per day, that all workers share. Reserve what
   * the work may cost, then {@link budgetCommit} what it did cost, or {@link budgetRelease} it.
   *
   * @param scope - The budget's name, such as `tokens:customer-42`.
   * @param amount - How much to set aside, 1 or more, in any whole unit: cents, tokens.
   * @param options - The budget's size and window, needed the first time, and a name for the
   *   reservation.
   * @returns The reservation, with `reservation_id`.
   * @throws {@link FerricStoreError} when not that much is left. `error.retryAfterMs` says when the
   *   budget is full again.
   *
   * @example Two thousand tokens for a summary, or wait for the next window
   * ```ts
   * try {
   *   await client.budgetReserve("tokens:customer-42", 2_000, {
   *     limit: 1_000_000,
   *     windowMs: 86_400_000,
   *     reservationId: `${job.id}:summary`
   *   });
   * } catch (error) {
   *   if (!(error instanceof FerricStoreError) || error.retryAfterMs == null) throw error;
   *   await client.release(job.id, { ...job, reason: "budget used up", runAtMs: Date.now() + error.retryAfterMs });
   * }
   * ```
   */
  async budgetReserve(
    scope: string,
    amount: number,
    options: BudgetReserveOptions = {}
  ): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = ["FLOW.BUDGET.RESERVE", scope, "AMOUNT", amount];
    append(args, "LIMIT", options.limit);
    append(args, "WINDOW_MS", options.windowMs);
    append(args, "RESERVATION_ID", options.reservationId);
    append(args, "NOW", options.nowMs);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.BUDGET.RESERVE");
  }

  /**
   * Notes what the reserved work did cost, and gives the rest back to the budget.
   *
   * @param scope - The budget's name.
   * @param reservationId - The reservation's name.
   * @param actualAmount - What it cost. It may be more than was reserved.
   * @param options - Notes to keep with it.
   * @returns The reservation as it is now.
   * @throws {@link FlowNotFoundError} when there is no such reservation.
   *
   * @example Reserved 2,000, used 1,730
   * ```ts
   * await client.budgetCommit("tokens:customer-42", `${job.id}:summary`, 1_730);
   * ```
   */
  async budgetCommit(
    scope: string,
    reservationId: string,
    actualAmount: number,
    options: BudgetCommitOptions = {}
  ): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = [
      "FLOW.BUDGET.COMMIT", scope, "RESERVATION_ID", reservationId, "ACTUAL_AMOUNT", actualAmount
    ];
    append(args, "USAGE", options.usage);
    append(args, "NOW", options.nowMs);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.BUDGET.COMMIT");
  }

  /**
   * Gives a reservation back unused.
   *
   * @param scope - The budget's name.
   * @param reservationId - The reservation's name.
   * @param options - A time to use, for tests.
   * @returns The reservation as it is now.
   * @throws {@link FlowNotFoundError} when there is no such reservation.
   * @throws {@link FerricStoreError} when it was already committed.
   *
   * @example The model was not called after all
   * ```ts
   * await client.budgetRelease("tokens:customer-42", `${job.id}:summary`);
   * ```
   */
  async budgetRelease(
    scope: string,
    reservationId: string,
    options: {
      /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
      nowMs?: number;
    } = {}
  ): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = ["FLOW.BUDGET.RELEASE", scope, "RESERVATION_ID", reservationId];
    append(args, "NOW", options.nowMs);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.BUDGET.RELEASE");
  }

  /**
   * Reads one budget: its size, its window, and what is used.
   *
   * @param scope - The budget's name.
   * @returns The budget, or `null` when nothing was ever reserved from it.
   *
   * @example Show a customer what is left today
   * ```ts
   * const budget = await client.budgetGet("tokens:customer-42");
   * console.log(budget);
   * ```
   */
  async budgetGet(scope: string): Promise<FlowAdminRecord | null> {
    return optionalAdminRecord(await this.command("FLOW.BUDGET.GET", scope), "FLOW.BUDGET.GET");
  }

  /**
   * Lists budgets.
   *
   * @param options - One name, and how many at most.
   * @returns The budgets. An empty list when there are none.
   *
   * @example Everything that is being spent
   * ```ts
   * for (const budget of await client.budgetList({ limit: 100 })) console.log(String(budget.scope), budget);
   * ```
   */
  async budgetList(options: AdminListOptions = {}): Promise<FlowAdminRecord[]> {
    const args = adminListArgs("FLOW.BUDGET.LIST", options);
    return adminRecordList(await this.commandArgs(args), "FLOW.BUDGET.LIST");
  }

  /**
   * Takes credits from a limit that all workers share, such as 50 calls at a time to one service.
   *
   * A worker leases a handful of credits, then spends them without asking the others. When it
   * stops, they go back after `ttlMs`. To cap how many Flows run at once, use the type's policy
   * instead; no credits are needed for that.
   *
   * @param scope - The limit's name, such as `openai-calls`.
   * @param options - Who asks, how many credits, for how long, and the limit itself the first time.
   * @returns What you got. It can be fewer credits than you asked for.
   * @throws {@link FerricStoreError} when the limit is new and no `limit` was given.
   *
   * @example Ten of the fifty calls for this worker
   * ```ts
   * await client.limitLease("openai-calls", { shardId: 3, amount: 10, ttlMs: 60_000, limit: 50 });
   * ```
   */
  async limitLease(scope: string, options: LimitLeaseOptions): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = [
      "FLOW.LIMIT.LEASE", scope,
      "SHARD_ID", options.shardId,
      "AMOUNT", options.amount,
      "TTL_MS", options.ttlMs
    ];
    append(args, "LIMIT", options.limit);
    append(args, "NOW", options.nowMs);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.LIMIT.LEASE");
  }

  /**
   * Uses some of the credits you leased, before you make the call they stand for.
   *
   * @param scope - The limit's name.
   * @param options - The number you leased with, and how many credits.
   * @returns An object with `reservation_ids`, one for each credit. Give them to
   *   {@link limitRelease}.
   * @throws {@link FerricStoreError} with "Governance credits exhausted" when you have none left.
   *   Lease more, or wait.
   *
   * @example One credit for one call
   * ```ts
   * const spent = await client.limitSpend("openai-calls", { shardId: 3, amount: 1 });
   * try {
   *   await refreshExchangeRates();
   * } finally {
   *   await client.limitRelease("openai-calls", {
   *     shardId: 3,
   *     reservationIds: (spent.reservation_ids as unknown[]).map(String)
   *   });
   * }
   * ```
   */
  async limitSpend(scope: string, options: LimitAmountOptions): Promise<FlowAdminRecord> {
    const args: CommandArgument[] = [
      "FLOW.LIMIT.SPEND", scope, "SHARD_ID", options.shardId, "AMOUNT", options.amount
    ];
    append(args, "NOW", options.nowMs);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.LIMIT.SPEND");
  }

  /**
   * Gives spent credits back when the call is over, so that they can be used again.
   *
   * @param scope - The limit's name.
   * @param options - The number you leased with, and the ids from {@link limitSpend}.
   * @returns The whole limit as it is now, with `free` and the `leases` of all workers.
   * @throws `TypeError` when an id is empty or given twice, or when `amount` is not the number of
   *   ids.
   *
   * @example The call is over
   * ```ts
   * const spent = await client.limitSpend("openai-calls", { shardId: 3, amount: 1 });
   * const reservationIds = (spent.reservation_ids as unknown[]).map(String);
   * await client.limitRelease("openai-calls", { shardId: 3, reservationIds });
   * ```
   */
  async limitRelease(
    scope: string,
    options: LimitReleaseOptions
  ): Promise<FlowAdminRecord> {
    const reservationIds = snapshotOwnStringArray(
      options.reservationIds,
      "limitRelease reservationIds"
    );
    const seenReservationIds = new Set<string>();
    for (const reservationId of reservationIds) {
      if (
        typeof reservationId !== "string" ||
        reservationId.length === 0 ||
        seenReservationIds.has(reservationId)
      ) {
        throw new TypeError("limitRelease reservationIds must contain one unique non-empty id per credit");
      }
      seenReservationIds.add(reservationId);
    }
    if (reservationIds.length === 0) {
      throw new TypeError("limitRelease reservationIds must contain one unique non-empty id per credit");
    }
    if (
      options.amount != null &&
      (!Number.isSafeInteger(options.amount) || options.amount <= 0 || options.amount !== reservationIds.length)
    ) {
      throw new TypeError("limitRelease amount must match reservationIds.length");
    }
    const args: CommandArgument[] = [
      "FLOW.LIMIT.RELEASE", scope, "SHARD_ID", options.shardId
    ];
    append(args, "AMOUNT", options.amount);
    args.push("RESERVATION_IDS", reservationIds.length);
    for (const reservationId of reservationIds) args.push(reservationId);
    return adminRecordResponse(await this.commandArgs(args), "FLOW.LIMIT.RELEASE");
  }

  /**
   * Reads one limit: how many credits there are, and who has them.
   *
   * @param scope - The limit's name.
   * @param options - A time to use, for tests.
   * @returns The limit, or `null` when nothing was ever leased from it.
   *
   * @example Who uses the calls?
   * ```ts
   * console.log(await client.limitGet("openai-calls"));
   * ```
   */
  async limitGet(scope: string, options: {
    /** Show what is in use at this time, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
  } = {}): Promise<FlowAdminRecord | null> {
    const args: CommandArgument[] = ["FLOW.LIMIT.GET", scope];
    append(args, "NOW", options.nowMs);
    return optionalAdminRecord(await this.commandArgs(args), "FLOW.LIMIT.GET");
  }

  /**
   * Lists limits.
   *
   * @param options - One name, and how many at most.
   * @returns The limits. An empty list when there are none.
   *
   * @example All limits at a glance
   * ```ts
   * for (const limit of await client.limitList()) console.log(String(limit.scope), limit);
   * ```
   */
  async limitList(options: LimitListOptions = {}): Promise<FlowAdminRecord[]> {
    const args = adminListArgs("FLOW.LIMIT.LIST", options);
    return adminRecordList(await this.commandArgs(args), "FLOW.LIMIT.LIST");
  }

  /**
   * Reads what a Flow did outside: its effects and approvals, in the order they happened.
   *
   * Use it when somebody asks why a customer was charged.
   *
   * @param id - The Flow's id.
   * @param options - The partition, a time range, the order, and how many at most.
   * @returns The entries. An empty list when there are none.
   *
   * @example The record for an auditor
   * ```ts
   * for (const entry of await client.governanceLedger("order-1001")) console.log(entry);
   * ```
   */
  async governanceLedger(id: string, options: GovernanceLedgerOptions = {}): Promise<FlowAdminRecord[]> {
    const args: CommandArgument[] = ["FLOW.GOVERNANCE.LEDGER", id];
    append(args, "PARTITION", options.partitionKey);
    append(args, "LIMIT", options.limit);
    append(args, "FROM_MS", options.fromMs);
    append(args, "TO_MS", options.toMs);
    appendBool(args, "REV", options.rev);
    return adminRecordList(await this.commandArgs(args), "FLOW.GOVERNANCE.LEDGER");
  }
}
