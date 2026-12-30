import { afterEach, describe, expect, it, vi } from "vitest";
import {
  ConnectionClosedError,
  FerricStoreClient,
  FerricStoreError,
  FlowPushSubscription,
  HTTPTransportError,
  JsonCodec,
  OverloadedError,
  QueueClient,
  ReconnectingExecutor,
  RequestTimeoutError,
  RerouteError,
  WorkflowClient,
  complete,
  type CommandArgument,
  type CommandExecutor,
  type FlowPushTransport,
  type LoginExpiringEvent
} from "../src/index.js";
import {
  recordServerClockSample,
  setConfiguredUsername
} from "../src/client-runtime-meta.js";
import { WorkerLoginKeeper } from "../src/worker-login-keeper.js";
import { ScriptedExecutor, claimed } from "./scripted-executor.js";

interface ScheduledTimer {
  cancelled: boolean;
  delayMs: number;
  fireAtMs: number;
  fn: () => void;
  unref(): void;
  cancel(): void;
}

class FakeClock {
  monoMs = 10_000;
  wallMs = 1_800_000_000_000;
  readonly timers: ScheduledTimer[] = [];

  setTimer = (fn: () => void, ms: number): ScheduledTimer => {
    const timer: ScheduledTimer = {
      cancel: () => {
        timer.cancelled = true;
      },
      cancelled: false,
      delayMs: ms,
      fireAtMs: this.monoMs + ms,
      fn,
      unref: () => undefined
    };
    this.timers.push(timer);
    return timer;
  };

  activeTimers(): ScheduledTimer[] {
    return this.timers.filter((timer) => !timer.cancelled);
  }

  async advanceBy(ms: number): Promise<void> {
    const target = this.monoMs + ms;
    for (;;) {
      const next = this.activeTimers()
        .filter((timer) => timer.fireAtMs <= target)
        .sort((a, b) => a.fireAtMs - b.fireAtMs)[0];
      if (next == null) break;
      const step = Math.max(0, next.fireAtMs - this.monoMs);
      this.monoMs += step;
      this.wallMs += step;
      next.cancelled = true;
      next.fn();
      await flushMicrotasks();
    }
    const remaining = Math.max(0, target - this.monoMs);
    this.monoMs += remaining;
    this.wallMs += remaining;
    await flushMicrotasks();
  }
}

async function flushMicrotasks(turns = 10): Promise<void> {
  for (let i = 0; i < turns; i += 1) {
    await Promise.resolve();
  }
}

afterEach(() => {
  vi.useRealTimers();
});

describe("WorkerLoginKeeper", () => {
  it("is a zero-command no-op when username is missing or default", async () => {
    for (const username of [undefined, "", "default"]) {
      const calls: CommandArgument[][] = [];
      const executor: CommandExecutor = {
        executeCommand: async (...args) => {
          calls.push([...args]);
          return null;
        }
      };
      const client = new FerricStoreClient(executor);
      if (username != null) setConfiguredUsername(client, username);

      const clock = new FakeClock();
      const keeper = new WorkerLoginKeeper(client, {
        nowMonoMs: () => clock.monoMs,
        nowWallMs: () => clock.wallMs,
        onDrain: () => undefined,
        setTimer: clock.setTimer
      });
      keeper.start();
      await flushMicrotasks();
      await keeper.stop();

      expect(calls).toEqual([]);
      expect(clock.activeTimers()).toEqual([]);
    }
  });

  it.each([
    ["maxExpiresAtMs is null", { expires_at_ms: 1_800_000_060_000, max_expires_at_ms: null, username: "worker.1" }],
    ["NOPERM", new FerricStoreError("NOPERM this user has no permissions to run the 'acl.renew' command")],
    ["ERR no temporary login", new FerricStoreError("ERR no temporary login 'permanent-user'; issue another")],
    ["ERR unknown subcommand", new FerricStoreError("ERR unknown subcommand 'renew'")],
    ["CLUSTER.UPGRADE FINALIZE", new FerricStoreError("ERR ACL RENEW needs format level 4; send CLUSTER.UPGRADE FINALIZE")]
  ])("silently disables with zero retries on initial probe refusal: %s", async (_label, response) => {
    const calls: CommandArgument[][] = [];
    const executor: CommandExecutor = {
      executeCommand: async (...args) => {
        calls.push([...args]);
        if (response instanceof Error) throw response;
        return response;
      }
    };
    const client = new FerricStoreClient(executor);
    setConfiguredUsername(client, "worker.1");

    const clock = new FakeClock();
    const drained: string[] = [];
    const events: LoginExpiringEvent[] = [];
    const keeper = new WorkerLoginKeeper(client, {
      nowMonoMs: () => clock.monoMs,
      nowWallMs: () => clock.wallMs,
      onDrain: (reason) => { drained.push(reason); },
      onLoginExpiring: (event) => { events.push(event); },
      setTimer: clock.setTimer
    });

    keeper.start();
    await flushMicrotasks();
    await clock.advanceBy(60_000);
    await keeper.stop();

    expect(calls).toEqual([["ACL", "RENEW", "worker.1", "TTL", "604800"]]);
    expect(drained).toEqual([]);
    expect(events).toEqual([]);
    expect(clock.activeTimers()).toEqual([]);
  });

  it("retries initial probe with 1s -> 2s -> 4s -> 8s -> 16s -> 30s backoff on transient failures", async () => {
    const failures = [
      new OverloadedError("BUSY shard busy"),
      new RerouteError("REROUTE moved"),
      new FerricStoreError("ERR flow store unavailable"),
      new ConnectionClosedError("possibly_sent"),
      new RequestTimeoutError(5_000, "possibly_sent"),
      new FerricStoreError("NOPERM ACL catalog projection unavailable"),
      new OverloadedError("BUSY still busy")
    ];
    let attempt = 0;
    const executor: CommandExecutor = {
      executeCommand: async () => {
        const current = failures[attempt];
        attempt += 1;
        if (current != null) throw current;
        return {
          expires_at_ms: 1_800_000_060_000,
          max_expires_at_ms: 1_800_000_060_000,
          username: "worker.1"
        };
      }
    };
    const client = new FerricStoreClient(executor);
    setConfiguredUsername(client, "worker.1");

    const clock = new FakeClock();
    const events: LoginExpiringEvent[] = [];
    const keeper = new WorkerLoginKeeper(client, {
      nowMonoMs: () => clock.monoMs,
      nowWallMs: () => clock.wallMs,
      onDrain: () => undefined,
      onLoginExpiring: (event) => { events.push(event); },
      setTimer: clock.setTimer
    });

    keeper.start();
    await flushMicrotasks();
    const expectedDelays = [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000];
    for (const expectedDelay of expectedDelays) {
      expect(clock.activeTimers().map((t) => t.delayMs)).toEqual([expectedDelay]);
      await clock.advanceBy(expectedDelay);
    }

    expect(attempt).toBe(8);
    expect(events).toEqual([{
      expiresAtMs: 1_800_000_060_000,
      maxExpiresAtMs: 1_800_000_060_000,
      reason: "max_lifetime_reached",
      username: "worker.1"
    }]);
    await keeper.stop();
  });

  it("uses 4-tier clock-skew-safe scheduling with jitter, headroom clamping, and immediate Flow-claim rescheduling", async () => {
    const serverNowStart = 1_900_000_000_000;
    const ttlMs = 10_000;
    const maxExpiresAtMs = serverNowStart + 25_000;
    const clock = new FakeClock();
    const initialMonoMs = clock.monoMs;
    const serverNow = (): number => serverNowStart + (clock.monoMs - initialMonoMs);
    // Client wall clock is 5 minutes BEHIND the server!
    clock.wallMs = serverNowStart - 300_000;

    let renewCalls = 0;
    const executor: CommandExecutor = {
      executeCommand: async () => {
        renewCalls += 1;
        const expiresAtMs = Math.min(serverNow() + ttlMs, maxExpiresAtMs);
        return {
          expires_at_ms: expiresAtMs,
          max_expires_at_ms: maxExpiresAtMs,
          username: "worker.skew"
        };
      }
    };
    const client = new FerricStoreClient(executor);
    setConfiguredUsername(client, "worker.skew");

    const drained: string[] = [];
    const events: LoginExpiringEvent[] = [];
    const keeper = new WorkerLoginKeeper(client, {
      nowMonoMs: () => clock.monoMs,
      nowWallMs: () => clock.wallMs,
      onDrain: (reason) => { drained.push(reason); },
      onLoginExpiring: (event) => { events.push(event); },
      rng: () => 0.5, // factor = 0.40 + 0.5 * 0.20 = 0.50
      setTimer: clock.setTimer
    });

    keeper.start();
    await flushMicrotasks();
    expect(renewCalls).toBe(1);
    // Uncalibrated Tier 4 sees wallRem = 310_000ms -> 155_000ms, clamped to headroom (15_000ms).
    expect(clock.activeTimers()[0]?.delayMs).toBe(15_000);

    // 1 second passes, worker claims a Flow -> Tier 2b calibrates exact server time!
    await clock.advanceBy(1_000);
    const leaseMs = 30_000;
    recordServerClockSample(client, {
      marginMs: 0,
      monoMs: clock.monoMs,
      serverNowMs: (serverNow() + leaseMs) - leaseMs,
      source: "flow_lease"
    });
    await flushMicrotasks();

    // Remaining time is now 9_000ms -> 9_000 * 0.50 = 4_500ms! Timer MUST reschedule immediately!
    expect(clock.activeTimers()).toHaveLength(1);
    expect(clock.activeTimers()[0]?.delayMs).toBe(4_500);

    // Jump local wall clock wildly by +5 hours; monotonic Tier 3 must be completely unaffected!
    clock.wallMs += 5 * 3_600_000;

    await clock.advanceBy(4_500);
    expect(renewCalls).toBe(2);
    // serverNow is +5500 -> expiresAtMs = +15500, headroom = 9500, remaining = 10000 -> delay = 5000.
    expect(clock.activeTimers()[0]?.delayMs).toBe(5_000);

    await clock.advanceBy(5_000);
    expect(renewCalls).toBe(3);
    // serverNow is +10500 -> expiresAtMs = +20500, headroom = 4500 < 5000 -> clamped to headroom 4500!
    expect(clock.activeTimers()[0]?.delayMs).toBe(4_500);

    await clock.advanceBy(4_500);
    expect(renewCalls).toBe(4);
    // serverNow is +15000 -> expiresAtMs = +25000 === maxExpiresAtMs -> pure server-clock drain!
    expect(drained).toEqual(["max_lifetime_reached"]);
    expect(events).toEqual([{
      expiresAtMs: maxExpiresAtMs,
      maxExpiresAtMs,
      reason: "max_lifetime_reached",
      username: "worker.skew"
    }]);
    expect(clock.activeTimers()).toEqual([]);
    await keeper.stop();
  });

  it("uses Tier 4 safe bounded fallback when uncalibrated client clock has proven skew (ahead of server or >7d behind)", async () => {
    const serverNow = 1_800_000_000_000;
    const clock = new FakeClock();
    // Client clock is 10 minutes AHEAD of server -> wallRem is negative!
    clock.wallMs = serverNow + 600_000;

    const executor: CommandExecutor = {
      executeCommand: async () => ({
        expires_at_ms: serverNow + 60_000,
        max_expires_at_ms: serverNow + 300_000,
        username: "worker.ahead"
      })
    };
    const client = new FerricStoreClient(executor);
    setConfiguredUsername(client, "worker.ahead");

    const keeper = new WorkerLoginKeeper(client, {
      nowMonoMs: () => clock.monoMs,
      nowWallMs: () => clock.wallMs,
      onDrain: () => undefined,
      rng: () => 0.5, // factor 0.50 -> 10_000 * 0.50 = 5_000
      setTimer: clock.setTimer
    });

    keeper.start();
    await flushMicrotasks();
    // Fallback remainingMs = min(10_000, max(1_000, 240_000)) = 10_000 -> delay = 5_000.
    expect(clock.activeTimers()[0]?.delayMs).toBe(5_000);
    await keeper.stop();
  });

  it("uses Tier 1 server-supplied remaining_ms and Tier 2a HTTP Date minus 1000ms margin", async () => {
    const clock = new FakeClock();
    clock.wallMs = 1_000_000_000_000; // wildly wrong local clock
    const executor: CommandExecutor = {
      executeCommand: async () => ({
        expires_at_ms: 1_900_000_020_000,
        max_expires_at_ms: 1_900_000_120_000,
        remaining_ms: 20_000,
        username: "worker.t1"
      })
    };
    const client = new FerricStoreClient(executor);
    setConfiguredUsername(client, "worker.t1");

    const keeper1 = new WorkerLoginKeeper(client, {
      nowMonoMs: () => clock.monoMs,
      nowWallMs: () => clock.wallMs,
      onDrain: () => undefined,
      rng: () => 0.0, // factor 0.40
      setTimer: clock.setTimer
    });
    keeper1.start();
    await flushMicrotasks();
    expect(clock.activeTimers()[0]?.delayMs).toBe(8_000); // 20_000 * 0.40
    await keeper1.stop();

    // Now test Tier 2a HTTP Date header with 1000ms conservative margin:
    const clock2 = new FakeClock();
    clock2.wallMs = 1_000_000_000_000;
    const executor2: CommandExecutor = {
      executeCommand: async () => ({
        expires_at_ms: 1_900_000_011_000,
        max_expires_at_ms: 1_900_000_111_000,
        username: "worker.http"
      })
    };
    const client2 = new FerricStoreClient(executor2);
    setConfiguredUsername(client2, "worker.http");
    recordServerClockSample(client2, {
      marginMs: 1_000,
      monoMs: clock2.monoMs,
      serverNowMs: 1_900_000_000_000,
      source: "http_date"
    });
    const keeper2 = new WorkerLoginKeeper(client2, {
      nowMonoMs: () => clock2.monoMs,
      nowWallMs: () => clock2.wallMs,
      onDrain: () => undefined,
      rng: () => 1.0, // factor 0.60
      setTimer: clock2.setTimer
    });
    keeper2.start();
    await flushMicrotasks();
    // remainingMs = (1_900_000_011_000 - 1_900_000_000_000) - 1_000 = 10_000 -> 10_000 * 0.60 = 6_000
    expect(clock2.activeTimers()[0]?.delayMs).toBe(6_000);
    await keeper2.stop();
  });

  it.each([
    ["WRONGPASS", new FerricStoreError("WRONGPASS invalid username-password pair or user is disabled.")],
    ["NOAUTH", new FerricStoreError("NOAUTH Authentication required.")],
    ["ERR no temporary login", new FerricStoreError("ERR no temporary login 'worker.revoked'; issue another")],
    ["NOPERM", new FerricStoreError("NOPERM this user has no permissions to run the 'acl.renew' command")],
    ["HTTP 401", new HTTPTransportError("Unauthorized", { statusCode: 401 })]
  ])("triggers drain and revoked_or_expired event once on active permanent refusal: %s", async (_label, failure) => {
    let calls = 0;
    const executor: CommandExecutor = {
      executeCommand: async () => {
        calls += 1;
        if (calls === 1) {
          return {
            expires_at_ms: 1_800_000_010_000,
            max_expires_at_ms: 1_800_000_060_000,
            remaining_ms: 10_000,
            username: "worker.revoked"
          };
        }
        throw failure;
      }
    };
    const client = new FerricStoreClient(executor);
    setConfiguredUsername(client, "worker.revoked");

    const clock = new FakeClock();
    const drained: string[] = [];
    const events: LoginExpiringEvent[] = [];
    const keeper = new WorkerLoginKeeper(client, {
      nowMonoMs: () => clock.monoMs,
      nowWallMs: () => clock.wallMs,
      onDrain: (reason) => { drained.push(reason); },
      onLoginExpiring: (event) => { events.push(event); },
      rng: () => 0.5,
      setTimer: clock.setTimer
    });

    keeper.start();
    await flushMicrotasks();
    await clock.advanceBy(5_000);

    expect(calls).toBe(2);
    expect(drained).toEqual(["revoked_or_expired"]);
    expect(events).toEqual([{
      expiresAtMs: 1_800_000_010_000,
      maxExpiresAtMs: 1_800_000_060_000,
      reason: "revoked_or_expired",
      username: "worker.revoked"
    }]);
    expect(clock.activeTimers()).toEqual([]);
    await keeper.stop();
  });

  it("QueueWorker.run() automatically drains at maxExpiresAtMs, finishes in-flight job, and survives throwing onLoginExpiring", async () => {
    let renewCount = 0;
    let claimedOnce = false;
    let completed = false;
    let releaseJob!: () => void;
    const jobStarted = new Promise<void>((resolve) => {
      releaseJob = resolve;
    });
    let allowFinish!: () => void;
    const waitToFinish = new Promise<void>((resolve) => {
      allowFinish = resolve;
    });

    const executor = new ScriptedExecutor({
      "ACL": () => {
        renewCount += 1;
        return {
          expires_at_ms: renewCount === 1 ? 1_800_000_000_250 : 1_800_000_000_500,
          max_expires_at_ms: 1_800_000_000_500,
          remaining_ms: renewCount === 1 ? 250 : 0,
          username: "qworker.abc"
        };
      },
      "FLOW.CLAIM_DUE": () => {
        if (claimedOnce) return [];
        claimedOnce = true;
        return [claimed("job-1", { payload: Buffer.from(JSON.stringify({ ok: true })), type: "mail" })];
      },
      "FLOW.COMPLETE": () => {
        completed = true;
        return Buffer.from("OK");
      },
      "FLOW.COMPLETE_MANY": () => {
        completed = true;
        return Buffer.from("OK");
      },
      "FLOW.EXTEND_LEASE": () => Buffer.from("OK")
    });
    const client = new FerricStoreClient(executor, { codec: new JsonCodec() });
    setConfiguredUsername(client, "qworker.abc");

    const events: LoginExpiringEvent[] = [];
    const worker = new QueueClient(client).queue("mail").worker({
      idleSleepMs: 10,
      onLoginExpiring: async (event) => {
        events.push(event);
        throw new Error("user callback exploded");
      }
    });

    const runPromise = worker.run(async () => {
      releaseJob();
      await waitToFinish;
      return "done";
    });

    await jobStarted;
    // Wait long enough for the second ACL RENEW (reaching maxExpiresAtMs) to trigger drain while job-1 is in flight!
    await new Promise((resolve) => setTimeout(resolve, 250));
    allowFinish();
    await runPromise;

    expect(completed).toBe(true);
    expect(renewCount).toBe(2);
    expect(events).toEqual([{
      expiresAtMs: 1_800_000_000_500,
      maxExpiresAtMs: 1_800_000_000_500,
      reason: "max_lifetime_reached",
      username: "qworker.abc"
    }]);
    await client.close();
  });

  it("WorkflowWorker.run() automatically drains at maxExpiresAtMs and fires onLoginExpiring once", async () => {
    let renewCount = 0;
    let claimedOnce = false;
    let finished = false;
    let released = false;
    const executor = new ScriptedExecutor({
      "ACL": () => {
        renewCount += 1;
        return {
          expires_at_ms: 1_800_000_000_500,
          max_expires_at_ms: 1_800_000_000_500,
          username: "wfworker.abc"
        };
      },
      "FLOW.CLAIM_DUE": () => {
        if (claimedOnce) return [];
        claimedOnce = true;
        return [claimed("wf-1", { run_state: Buffer.from("queued"), type: "order" })];
      },
      "FLOW.COMPLETE": () => {
        finished = true;
        return Buffer.from("OK");
      },
      "FLOW.RELEASE_MANY": () => {
        released = true;
        return Buffer.from("OK");
      }
    });
    const client = new FerricStoreClient(executor, { codec: new JsonCodec() });
    setConfiguredUsername(client, "wfworker.abc");

    const wf = new WorkflowClient(client).workflow({ initialState: "queued", type: "order" });
    wf.state("queued", async () => complete({ result: "ok" }));

    const events: LoginExpiringEvent[] = [];
    await wf.worker({
      idleSleepMs: 10,
      onLoginExpiring: (event) => { events.push(event); }
    }).run();

    expect(renewCount).toBe(1);
    expect(events).toHaveLength(1);
    expect(events[0]?.reason).toBe("max_lifetime_reached");
    // A claim overtaken by immediate drain is cleanly released back to the server (or completed if already running).
    expect(finished || released || !claimedOnce).toBe(true);
    await client.close();
  });

  it("FlowPushSubscription stops cleanly when login keeper triggers drain", async () => {
    let unsubscribed = false;
    const transport: FlowPushTransport = {
      executeProtocolCommand: async () => {
        unsubscribed = true;
        return Buffer.from("OK");
      },
      sendNoReplyProtocolCommand: async () => undefined,
      unregisterFlowPushSubscription: () => undefined
    };
    const subscription = new FlowPushSubscription(transport, 1n, 1);

    const executor: CommandExecutor = {
      executeCommand: async () => ({
        expires_at_ms: 1_800_000_000_500,
        max_expires_at_ms: 1_800_000_000_500,
        username: "pushworker.abc"
      })
    };
    const client = new FerricStoreClient(executor);
    setConfiguredUsername(client, "pushworker.abc");

    const events: LoginExpiringEvent[] = [];
    const keeper = new WorkerLoginKeeper(client, {
      onDrain: () => { void subscription.close(); },
      onLoginExpiring: (event) => { events.push(event); }
    });
    keeper.start();

    const batches: unknown[][] = [];
    for await (const batch of subscription) {
      batches.push(batch);
    }

    await keeper.stop();
    expect(batches).toEqual([]);
    expect(subscription.closed).toBe(true);
    expect(unsubscribed).toBe(true);
    expect(events).toHaveLength(1);
    expect(events[0]?.reason).toBe("max_lifetime_reached");
  });

  it("ReconnectingExecutor does not spin retries on permanent WRONGPASS/NOAUTH errors", async () => {
    let connectAttempts = 0;
    const firstExecutor: CommandExecutor = {
      executeCommand: async () => {
        throw new ConnectionClosedError("unsent");
      }
    };
    const reconnecting = new ReconnectingExecutor(
      async () => {
        connectAttempts += 1;
        if (connectAttempts === 1) return firstExecutor;
        throw new FerricStoreError("WRONGPASS invalid username-password pair or user is disabled.");
      },
      { baseDelayMs: 1, maxDelayMs: 5, maxRetries: 10 }
    );
    await reconnecting.ready();

    await expect(reconnecting.executeCommand("PING")).rejects.toThrow(/WRONGPASS/u);
    // Initial connect (1) + single reconnect attempt that got WRONGPASS (2) — MUST NOT retry 10 times!
    expect(connectAttempts).toBe(2);
    await reconnecting.close();
  });

  it("retries active renewal transient errors with 1s..30s backoff and recovers", async () => {
    let call = 0;
    const executor: CommandExecutor = {
      executeCommand: async () => {
        call += 1;
        if (call === 1) {
          return {
            expires_at_ms: 1_800_000_020_000,
            max_expires_at_ms: 1_800_000_120_000,
            remaining_ms: 20_000,
            username: "worker.retry"
          };
        }
        if (call === 2) throw new OverloadedError("BUSY overloaded");
        if (call === 3) throw new RerouteError("REROUTE shard moved");
        if (call === 4) throw new FerricStoreError("ERR flow store unavailable");
        if (call === 5) throw new ConnectionClosedError("possibly_sent");
        if (call === 6) throw new RequestTimeoutError(5_000, "possibly_sent");
        if (call === 7) throw new OverloadedError("BUSY still overloaded");
        return {
          expires_at_ms: 1_800_000_040_000,
          max_expires_at_ms: 1_800_000_120_000,
          remaining_ms: 20_000,
          username: "worker.retry"
        };
      }
    };
    const client = new FerricStoreClient(executor);
    setConfiguredUsername(client, "worker.retry");

    const clock = new FakeClock();
    const keeper = new WorkerLoginKeeper(client, {
      nowMonoMs: () => clock.monoMs,
      nowWallMs: () => clock.wallMs,
      onDrain: () => undefined,
      rng: () => 0.5,
      setTimer: clock.setTimer
    });

    keeper.start();
    await flushMicrotasks();
    expect(clock.activeTimers()[0]?.delayMs).toBe(10_000);
    await clock.advanceBy(10_000);

    for (const expectedDelay of [1_000, 2_000, 4_000, 8_000, 16_000, 30_000]) {
      expect(clock.activeTimers().map((t) => t.delayMs)).toEqual([expectedDelay]);
      await clock.advanceBy(expectedDelay);
    }

    // Recovered on call 8 and returned to normal 10s cadence!
    expect(call).toBe(8);
    expect(clock.activeTimers()[0]?.delayMs).toBe(10_000);
    await keeper.stop();
  });

  it("calibrates server clock automatically from claimDue lease_deadline_ms and stops cleanly on AbortSignal or client.close()", async () => {
    const serverNow = 1_900_000_000_000;
    const clock = new FakeClock();
    // Local wall clock is 10 minutes behind server -> uncalibrated Tier 4 overestimates remainingMs.
    clock.wallMs = serverNow - 600_000;

    const executor: CommandExecutor = {
      executeCommand: async (...args) => {
        if (args[0] === "ACL") {
          return {
            expires_at_ms: serverNow + 20_000,
            max_expires_at_ms: serverNow + 600_000,
            username: "worker.claimcal"
          };
        }
        return [{
          fencing_token: 1,
          id: Buffer.from("flow-cal-1"),
          lease_deadline_ms: serverNow + 30_000,
          lease_token: Buffer.from("w:1:1"),
          partition_key: Buffer.from("acme:1"),
          state: Buffer.from("running"),
          type: Buffer.from("mail"),
          version: 2
        }];
      }
    };
    const client = new FerricStoreClient(executor);
    setConfiguredUsername(client, "worker.claimcal");

    const controller = new AbortController();
    const keeper = new WorkerLoginKeeper(client, {
      nowWallMs: () => serverNow - 600_000,
      onDrain: () => undefined,
      rng: () => 0.5,
      setTimer: clock.setTimer,
      signal: controller.signal
    });

    keeper.start();
    await flushMicrotasks();
    // Uncalibrated: wallRem = 620_000 * 0.5 = 310_000ms (clamped only by 580_000 headroom -> 310_000).
    expect(clock.activeTimers()[0]?.delayMs).toBe(310_000);

    // Worker claims a Flow with leaseMs: 30_000 -> record.leaseExpiresAtMs is parsed and calibrates clock!
    const claimedJobs = await client.claimDue("mail", { leaseMs: 30_000, worker: "w" });
    expect(claimedJobs[0]?.leaseExpiresAtMs).toBe(serverNow + 30_000);
    await flushMicrotasks();

    // Calibrated remainingMs = ~20_000 * 0.5 = ~10_000ms! Timer MUST reschedule immediately from 310_000ms!
    expect(clock.activeTimers()).toHaveLength(1);
    const rescheduledDelay = clock.activeTimers()[0]?.delayMs ?? 0;
    expect(rescheduledDelay).toBeGreaterThanOrEqual(9_000);
    expect(rescheduledDelay).toBeLessThanOrEqual(10_500);

    controller.abort();
    await flushMicrotasks();
    expect(clock.activeTimers()).toEqual([]);

    // Also verify client.close() stops an active keeper immediately.
    const keeper2 = new WorkerLoginKeeper(client, {
      nowWallMs: () => serverNow - 600_000,
      onDrain: () => undefined,
      rng: () => 0.5,
      setTimer: clock.setTimer
    });
    keeper2.start();
    await flushMicrotasks();
    expect(clock.activeTimers()).toHaveLength(1);
    await client.close();
    await flushMicrotasks();
    expect(clock.activeTimers()).toEqual([]);
    await keeper.stop();
    await keeper2.stop();
  });
});
