import type {
  ScheduleFireDueOptions,
  ScheduleFireDueResult,
  ScheduleFireOptions,
  ScheduleFireResult,
  ScheduleListOptions,
  ScheduleOptions,
  ScheduleRecord
} from "./client-options.js";
import { FerricStoreClientCore } from "./client-core.js";
import { okLike } from "./client-helpers.js";
import { append, appendBool, type CommandArgument } from "./internal.js";
import {
  validateScheduleCreate,
  validateScheduleFire,
  validateScheduleFireDue,
  validateScheduleID,
  validateScheduleList,
  validateScheduleStatus
} from "./schedule-request.js";
import {
  optionalScheduleRecord,
  scheduleFireDueResponse,
  scheduleFireResponse,
  scheduleRecordList,
  scheduleRecordResponse
} from "./schedule-response.js";

/**
 * @internal
 *
 * The methods that make Flows at set times. Use them through {@link FerricStoreClient}.
 *
 * @example The next five schedules
 * ```ts
 * console.log(await client.scheduleList({ count: 5 }));
 * ```
 */
export class FerricStoreScheduleClient extends FerricStoreClientCore {
  /**
   * Makes a schedule: the server then creates a Flow at the times you say, also when your programs
   * are down.
   *
   * Use it in place of a cron job. A normal worker does the work, with retries and history as for
   * every Flow.
   *
   * @param id - The schedule's name.
   * @param options - When, and which Flow. Give one of `cron`, `everyMs`, `delayMs` and `atMs`.
   * @returns The schedule, with `next_run_at_ms`.
   * @throws {@link FlowAlreadyExistsError} when the name is taken and `overwrite` is not set.
   * @throws {@link FerricStoreError} when the cron expression or the timezone is wrong.
   *
   * @example Every night at two, but never two backups at once
   * ```ts
   * await client.scheduleCreate("nightly-backup", {
   *   cron: "0 2 * * *",
   *   timezone: "Europe/Rome",
   *   target: { type: "backup", payload: { kind: "full" } },
   *   overlapPolicy: "skip",
   *   overwrite: true
   * });
   * ```
   */
  async scheduleCreate(id: string, options: ScheduleOptions): Promise<ScheduleRecord> {
    validateScheduleCreate(id, options);
    const args: CommandArgument[] = ["FLOW.SCHEDULE.CREATE", id];
    append(args, "KIND", options.kind);
    append(args, "AT_MS", options.atMs);
    append(args, "DELAY_MS", options.delayMs);
    append(args, "START_AT_MS", options.startAtMs);
    append(args, "EVERY_MS", options.everyMs);
    append(args, "CRON", options.cron);
    append(args, "TIMEZONE", options.timezone);
    append(args, "TARGET", options.target);
    append(args, "CATCHUP_POLICY", options.catchupPolicy);
    append(args, "OVERLAP_POLICY", options.overlapPolicy);
    append(args, "OVERLAP_RETRY_MS", options.overlapRetryMs);
    append(args, "MAX_FIRES", options.maxFires);
    append(args, "END_AT_MS", options.endAtMs);
    appendBool(args, "OVERWRITE", options.overwrite);
    append(args, "NOW", options.nowMs);
    for (const [name, value] of Object.entries(options.extraOptions ?? {})) {
      args.push(name.toUpperCase(), value);
    }
    return scheduleRecordResponse(await this.commandArgs(args), "FLOW.SCHEDULE.CREATE");
  }

  /**
   * Reads one schedule.
   *
   * @param id - The schedule's name.
   * @returns The schedule, or `null` when there is none. A deleted one can still be read, as
   *   `cancelled`.
   *
   * @example When is the next backup?
   * ```ts
   * const schedule = await client.scheduleGet("nightly-backup");
   * if (schedule?.next_run_at_ms) console.log(new Date(schedule.next_run_at_ms).toISOString());
   * ```
   */
  async scheduleGet(id: string): Promise<ScheduleRecord | null> {
    validateScheduleID(id);
    return optionalScheduleRecord(
      await this.commandArgs(["FLOW.SCHEDULE.GET", id]),
      "FLOW.SCHEDULE.GET"
    );
  }

  /**
   * Makes the schedule's Flow now, besides the planned ones.
   *
   * @param id - The schedule's name.
   * @param options - Leave it out; its times are for tests.
   * @returns Whether a Flow was made, its id, and the schedule.
   * @throws {@link FlowNotFoundError} when there is no such schedule.
   * @throws {@link FerricStoreError} when it is paused or has ended.
   *
   * @example A button "run now"
   * ```ts
   * const { fired, target_id } = await client.scheduleFire("nightly-backup");
   * if (fired) console.log("started", target_id);
   * ```
   */
  async scheduleFire(id: string, options: ScheduleFireOptions = {}): Promise<ScheduleFireResult> {
    validateScheduleFire(id, options);
    const args: CommandArgument[] = ["FLOW.SCHEDULE.FIRE", id];
    append(args, "FIRE_AT_MS", options.fireAtMs);
    append(args, "NOW", options.nowMs);
    return scheduleFireResponse(await this.commandArgs(args));
  }

  /**
   * Stops a schedule until {@link scheduleResume}. Flows it has made are not touched.
   *
   * @param id - The schedule's name.
   * @param options - A time to use, for tests.
   * @returns The schedule, with `state` `paused`.
   * @throws {@link FlowNotFoundError} when there is no such schedule.
   * @throws {@link FerricStoreError} when it is not active, for example already paused.
   *
   * @example No backups during the move to a new disk
   * ```ts
   * await client.schedulePause("nightly-backup");
   * ```
   */
  async schedulePause(id: string, options: {
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
  } = {}): Promise<ScheduleRecord> {
    validateScheduleStatus(id, options.nowMs);
    return scheduleRecordResponse(
      await this.scheduleStatusResponse("FLOW.SCHEDULE.PAUSE", id, options.nowMs),
      "FLOW.SCHEDULE.PAUSE"
    );
  }

  /**
   * Starts a paused schedule again, from its next time on.
   *
   * @param id - The schedule's name.
   * @param options - A time to use, for tests.
   * @returns The schedule, with `state` `active`.
   * @throws {@link FlowNotFoundError} when there is no such schedule.
   * @throws {@link FerricStoreError} when it is not paused.
   *
   * @example The new disk is ready
   * ```ts
   * await client.scheduleResume("nightly-backup");
   * ```
   */
  async scheduleResume(id: string, options: {
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
  } = {}): Promise<ScheduleRecord> {
    validateScheduleStatus(id, options.nowMs);
    return scheduleRecordResponse(
      await this.scheduleStatusResponse("FLOW.SCHEDULE.RESUME", id, options.nowMs),
      "FLOW.SCHEDULE.RESUME"
    );
  }

  /**
   * Ends a schedule for good. Flows it has made are not touched.
   *
   * @param id - The schedule's name.
   * @param options - A time to use, for tests.
   * @throws {@link FlowNotFoundError} when there is no such schedule.
   *
   * @example The report is no longer wanted
   * ```ts
   * await client.scheduleDelete("daily-report");
   * ```
   */
  async scheduleDelete(id: string, options: {
    /** A time to use in place of the current one, for tests. See {@link MutateOptions.nowMs}. */
    nowMs?: number;
  } = {}): Promise<void> {
    validateScheduleStatus(id, options.nowMs);
    const response = await this.scheduleStatusResponse("FLOW.SCHEDULE.DELETE", id, options.nowMs);
    if (!okLike(response)) {
      throw new TypeError("FLOW.SCHEDULE.DELETE response must be OK");
    }
  }

  /**
   * Fires all schedules that are due, now and not at the server's next look.
   *
   * The server does this by itself, so you need it only in tests, or when its scheduler is switched
   * off.
   *
   * @param options - How many at most.
   * @returns How many Flows were made, how many times were skipped, and which schedules had errors.
   *
   * @example In a test: wait for nothing
   * ```ts
   * await client.scheduleCreate("test-report", { delayMs: 0, target: { type: "report" } });
   * const { fired } = await client.scheduleFireDue();
   * ```
   */
  async scheduleFireDue(options: ScheduleFireDueOptions = {}): Promise<ScheduleFireDueResult> {
    validateScheduleFireDue(options);
    const args: CommandArgument[] = ["FLOW.SCHEDULE.FIRE_DUE"];
    append(args, "NOW", options.nowMs);
    append(args, "WORKER", options.worker);
    append(args, "LEASE_MS", options.leaseMs);
    append(args, "BLOCK", options.blockMs);
    append(args, "LIMIT", options.limit);
    return scheduleFireDueResponse(await this.commandArgs(args));
  }

  /**
   * Lists schedules, the next one due first.
   *
   * @param options - Filters, and how many at most. Only `active` ones by default; `state: "all"`
   *   shows the rest too.
   * @returns The schedules. An empty list when none match.
   *
   * @example What is planned, and what is paused?
   * ```ts
   * for (const schedule of await client.scheduleList({ state: "all" })) {
   *   console.log(schedule.id, schedule.state, schedule.next_run_at_ms);
   * }
   * ```
   */
  async scheduleList(options: ScheduleListOptions = {}): Promise<ScheduleRecord[]> {
    validateScheduleList(options);
    const args: CommandArgument[] = ["FLOW.SCHEDULE.LIST"];
    append(args, "KIND", options.kind);
    append(args, "STATE", options.state);
    append(args, "TIMEZONE", options.timezone);
    append(args, "TARGET_TYPE", options.targetType);
    append(args, "FROM_MS", options.fromMs);
    append(args, "TO_MS", options.toMs);
    append(args, "COUNT", options.count);
    appendBool(args, "REV", options.rev);
    return scheduleRecordList(await this.commandArgs(args), "FLOW.SCHEDULE.LIST");
  }

  private async scheduleStatusResponse(
    command: string,
    id: string,
    now: number | undefined
  ): Promise<unknown> {
    const args: CommandArgument[] = [command, id];
    append(args, "NOW", now);
    return await this.commandArgs(args);
  }
}
