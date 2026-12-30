import { inspect } from "node:util";
import { describe, expect, it } from "vitest";
import {
  FerricStoreClient,
  FerricStoreError,
  TemporaryLogin,
  type IssueTemporaryLoginOptions,
  type IssuedTemporaryLogin,
  type ListTemporaryLoginsOptions,
  type RevokeTemporaryLoginsOptions,
  type TemporaryLoginRenewal
} from "../src/index.js";
import { FakeExecutor } from "./fake-executor.js";

function issueMap(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    expires_at_ms: 1_800_000_600_000,
    max_expires_at_ms: 1_800_003_600_000,
    password: Buffer.from("super-secret-password-xyz"),
    username: Buffer.from("mailer.AbCd1234"),
    ...overrides
  };
}

describe("TemporaryLogin class", () => {
  it("exposes fields and canSelfRenew while redacting password in string, JSON, and inspect", () => {
    const login = new TemporaryLogin({
      expiresAtMs: 1_800_000_600_000,
      maxExpiresAtMs: 1_800_003_600_000,
      password: "super-secret-password-xyz",
      username: "mailer.AbCd1234"
    });

    expect(login.username).toBe("mailer.AbCd1234");
    expect(login.password).toBe("super-secret-password-xyz");
    expect(login.expiresAtMs).toBe(1_800_000_600_000);
    expect(login.maxExpiresAtMs).toBe(1_800_003_600_000);
    expect(login.canSelfRenew).toBe(true);

    const asString = login.toString();
    expect(asString).toContain("mailer.AbCd1234");
    expect(asString).toContain("[REDACTED]");
    expect(asString).not.toContain("super-secret-password-xyz");

    const asJsonObj = login.toJSON();
    expect(asJsonObj).toEqual({
      expiresAtMs: 1_800_000_600_000,
      maxExpiresAtMs: 1_800_003_600_000,
      password: "[REDACTED]",
      username: "mailer.AbCd1234"
    });
    const asJsonText = JSON.stringify(login);
    expect(asJsonText).toContain("[REDACTED]");
    expect(asJsonText).not.toContain("super-secret-password-xyz");

    const inspected = inspect(login);
    expect(inspected).toContain("[REDACTED]");
    expect(inspected).not.toContain("super-secret-password-xyz");

    expect(inspect.custom).toBe(Symbol.for("nodejs.util.inspect.custom"));
    const customInspect = login[inspect.custom]();
    expect(customInspect).toContain("[REDACTED]");
    expect(customInspect).not.toContain("super-secret-password-xyz");
  });

  it("reports canSelfRenew=false when maxExpiresAtMs is null", () => {
    const login = new TemporaryLogin({
      expiresAtMs: 1_800_000_600_000,
      maxExpiresAtMs: null,
      password: "secret-no-max-password",
      username: "login.NoMax1"
    });

    expect(login.canSelfRenew).toBe(false);
    expect(login.maxExpiresAtMs).toBeNull();
    expect(JSON.stringify(login)).not.toContain("secret-no-max-password");
    expect(inspect(login)).not.toContain("secret-no-max-password");
  });
});

describe("FerricStoreClient temporary login API", () => {
  it("emits ACL ISSUE with decimal TTL/MAX strings and repeated TYPE pairs", async () => {
    const executor = new FakeExecutor([issueMap()]);
    const client = new FerricStoreClient(executor);

    const options: IssueTemporaryLoginOptions = {
      maxSeconds: 3_600,
      name: "mailer_1.prod-eu",
      rules: ["~acme:*", "+@worker"],
      ttlSeconds: 600,
      types: ["mail", "sms", "push"]
    };
    const login = await client.issueTemporaryLogin(options);

    expect(executor.calls).toEqual([[
      "ACL",
      "ISSUE",
      "TTL",
      "600",
      "MAX",
      "3600",
      "NAME",
      "mailer_1.prod-eu",
      "TYPE",
      "mail",
      "TYPE",
      "sms",
      "TYPE",
      "push",
      "~acme:*",
      "+@worker"
    ]]);
    expect(login).toBeInstanceOf(TemporaryLogin);
    expect(login.username).toBe("mailer.AbCd1234");
    expect(login.password).toBe("super-secret-password-xyz");
    expect(login.expiresAtMs).toBe(1_800_000_600_000);
    expect(login.maxExpiresAtMs).toBe(1_800_003_600_000);
    expect(login.canSelfRenew).toBe(true);
  });

  it("omits optional clauses and handles Map responses with null max_expires_at_ms", async () => {
    const response = new Map<unknown, unknown>([
      [Buffer.from("username"), Buffer.from("login.MapUser")],
      [Buffer.from("password"), Buffer.from("map-secret-123")],
      [Buffer.from("expires_at_ms"), 1_800_000_120_000n],
      [Buffer.from("max_expires_at_ms"), null]
    ]);
    const executor = new FakeExecutor([response]);
    const client = new FerricStoreClient(executor);

    const login = await client.issueTemporaryLogin({
      rules: ["~tenant:*", "+@worker"],
      ttlSeconds: 120
    });

    expect(executor.calls).toEqual([[
      "ACL",
      "ISSUE",
      "TTL",
      "120",
      "~tenant:*",
      "+@worker"
    ]]);
    expect(login.username).toBe("login.MapUser");
    expect(login.password).toBe("map-secret-123");
    expect(login.expiresAtMs).toBe(1_800_000_120_000);
    expect(login.maxExpiresAtMs).toBeNull();
    expect(login.canSelfRenew).toBe(false);
  });

  it("validates issueTemporaryLogin arguments before sending commands", async () => {
    const executor = new FakeExecutor([]);
    const client = new FerricStoreClient(executor);

    await expect(client.issueTemporaryLogin({ rules: ["+ping"], ttlSeconds: 0 })).rejects.toThrow(/ttlSeconds/i);
    await expect(client.issueTemporaryLogin({ rules: ["+ping"], ttlSeconds: -5 })).rejects.toThrow(/ttlSeconds/i);
    await expect(client.issueTemporaryLogin({ rules: ["+ping"], ttlSeconds: 604_801 })).rejects.toThrow(/ttlSeconds/i);
    await expect(client.issueTemporaryLogin({ rules: ["+ping"], ttlSeconds: 1.5 })).rejects.toThrow(/ttlSeconds/i);
    await expect(client.issueTemporaryLogin({ maxSeconds: 59, rules: ["+ping"], ttlSeconds: 60 })).rejects.toThrow(/maxSeconds/i);
    await expect(client.issueTemporaryLogin({ maxSeconds: 604_801, rules: ["+ping"], ttlSeconds: 60 })).rejects.toThrow(/maxSeconds/i);
    await expect(client.issueTemporaryLogin({ name: "", rules: ["+ping"], ttlSeconds: 60 })).rejects.toThrow(/name/i);
    await expect(client.issueTemporaryLogin({ name: "a".repeat(65), rules: ["+ping"], ttlSeconds: 60 })).rejects.toThrow(/name/i);
    await expect(client.issueTemporaryLogin({ name: "bad name!", rules: ["+ping"], ttlSeconds: 60 })).rejects.toThrow(/name/i);
    await expect(client.issueTemporaryLogin({ rules: ["+ping"], ttlSeconds: 60, types: [""] })).rejects.toThrow(/type/i);
    await expect(client.issueTemporaryLogin({ rules: ["+ping"], ttlSeconds: 60, types: ["x".repeat(129)] })).rejects.toThrow(/type/i);
    await expect(client.issueTemporaryLogin({ rules: ["+ping"], ttlSeconds: 60, types: ["é".repeat(65)] })).rejects.toThrow(/type/i);
    await expect(client.issueTemporaryLogin({ rules: [], ttlSeconds: 60 })).rejects.toThrow(/rules/i);
    await expect(client.issueTemporaryLogin({ rules: [""], ttlSeconds: 60 })).rejects.toThrow(/rules/i);

    const sparseRules: string[] = [];
    sparseRules[1] = "+ping";
    await expect(client.issueTemporaryLogin({ rules: sparseRules, ttlSeconds: 60 })).rejects.toThrow(/rules/i);

    expect(executor.calls).toEqual([]);
  });

  it("emits ACL RENEW with decimal TTL string and parses optional server clock fields", async () => {
    const executor = new FakeExecutor([
      {
        expires_at_ms: 1_800_000_900_000,
        max_expires_at_ms: 1_800_003_600_000,
        username: Buffer.from("mailer.AbCd1234")
      },
      {
        expires_at_ms: 1_800_001_200_000,
        max_expires_at_ms: null,
        remaining_ms: 300_000,
        server_now_ms: 1_800_000_900_000,
        ttl_ms: 300_000,
        username: "mailer.AbCd1234"
      }
    ]);
    const client = new FerricStoreClient(executor);

    const first: TemporaryLoginRenewal = await client.renewTemporaryLogin("mailer.AbCd1234", 300);
    expect(first).toEqual({
      expiresAtMs: 1_800_000_900_000,
      maxExpiresAtMs: 1_800_003_600_000,
      username: "mailer.AbCd1234"
    });

    const second = await client.renewTemporaryLogin("mailer.AbCd1234", 604_800);
    expect(second).toEqual({
      expiresAtMs: 1_800_001_200_000,
      maxExpiresAtMs: null,
      remainingMs: 300_000,
      serverNowMs: 1_800_000_900_000,
      ttlMs: 300_000,
      username: "mailer.AbCd1234"
    });

    expect(executor.calls).toEqual([
      ["ACL", "RENEW", "mailer.AbCd1234", "TTL", "300"],
      ["ACL", "RENEW", "mailer.AbCd1234", "TTL", "604800"]
    ]);

    await expect(client.renewTemporaryLogin("", 60)).rejects.toThrow(/username/i);
    await expect(client.renewTemporaryLogin("u1", 0)).rejects.toThrow(/ttlSeconds/i);
    await expect(client.renewTemporaryLogin("u1", 604_801)).rejects.toThrow(/ttlSeconds/i);
  });

  it("emits ACL REVOKE variants and rejects invalid or ambiguous combinations", async () => {
    const executor = new FakeExecutor([2, 5, 3]);
    const client = new FerricStoreClient(executor);

    const specific: RevokeTemporaryLoginsOptions = { usernames: ["u1", "u2"] };
    await expect(client.revokeTemporaryLogins(specific)).resolves.toBe(2);
    await expect(client.revokeTemporaryLogins({ all: true })).resolves.toBe(5);
    await expect(client.revokeTemporaryLogins({ all: true, issuedBy: "scaler" })).resolves.toBe(3);

    expect(executor.calls).toEqual([
      ["ACL", "REVOKE", "u1", "u2"],
      ["ACL", "REVOKE", "ALL"],
      ["ACL", "REVOKE", "ALL", "BY", "scaler"]
    ]);

    const invalidCases: unknown[] = [
      {},
      { all: false },
      { usernames: [] },
      { usernames: [""] },
      { all: true, usernames: ["u1"] },
      { issuedBy: "scaler", usernames: ["u1"] },
      { issuedBy: "scaler" },
      { all: false, issuedBy: "scaler" },
      { all: true, issuedBy: "" }
    ];
    for (const invalid of invalidCases) {
      await expect(
        client.revokeTemporaryLogins(invalid as RevokeTemporaryLoginsOptions)
      ).rejects.toThrow(TypeError);
    }
    expect(executor.calls).toHaveLength(3);
  });

  it("emits ACL ISSUED variants and parses IssuedTemporaryLogin records", async () => {
    const rawRow = {
      expires_at_ms: 1_800_000_600_000,
      issuer: Buffer.from("scaler"),
      max_expires_at_ms: 1_800_003_600_000,
      rules: Buffer.from("type mail ~acme:* +@worker"),
      username: Buffer.from("mailer.AbCd1234")
    };
    const rawNoMax = new Map<unknown, unknown>([
      ["username", "login.NoMax"],
      ["issuer", "default"],
      ["expires_at_ms", 1_800_000_200_000],
      ["max_expires_at_ms", null],
      ["rules", "~* +@worker"]
    ]);
    const executor = new FakeExecutor([[rawRow], [rawRow, rawNoMax], []]);
    const client = new FerricStoreClient(executor);

    const own: IssuedTemporaryLogin[] = await client.listTemporaryLogins();
    expect(own).toEqual([{
      expiresAtMs: 1_800_000_600_000,
      issuer: "scaler",
      maxExpiresAtMs: 1_800_003_600_000,
      rules: "type mail ~acme:* +@worker",
      username: "mailer.AbCd1234"
    }]);

    const allOpts: ListTemporaryLoginsOptions = { all: true };
    const all = await client.listTemporaryLogins(allOpts);
    expect(all).toHaveLength(2);
    expect(all[1]).toEqual({
      expiresAtMs: 1_800_000_200_000,
      issuer: "default",
      maxExpiresAtMs: null,
      rules: "~* +@worker",
      username: "login.NoMax"
    });

    await expect(client.listTemporaryLogins({ issuedBy: "scaler" })).resolves.toEqual([]);

    expect(executor.calls).toEqual([
      ["ACL", "ISSUED"],
      ["ACL", "ISSUED", "ALL"],
      ["ACL", "ISSUED", "BY", "scaler"]
    ]);

    await expect(client.listTemporaryLogins({ all: true, issuedBy: "scaler" })).rejects.toThrow(TypeError);
    await expect(client.listTemporaryLogins({ issuedBy: "" })).rejects.toThrow(TypeError);
  });

  it("maps older server and unfinalized cluster upgrade errors to clear non-retryable FerricStoreError", async () => {
    const executor = new FakeExecutor([
      new FerricStoreError("ERR unknown subcommand 'issue'"),
      new FerricStoreError("ERR ACL ISSUE needs format level 4; every voter is ready, send CLUSTER.UPGRADE FINALIZE"),
      new FerricStoreError("ERR unknown subcommand 'renew'"),
      new FerricStoreError("ERR unknown subcommand 'revoke'"),
      new FerricStoreError("ERR unknown subcommand 'issued'")
    ]);
    const client = new FerricStoreClient(executor);

    for (const run of [
      () => client.issueTemporaryLogin({ rules: ["+ping"], ttlSeconds: 60 }),
      () => client.issueTemporaryLogin({ rules: ["+ping"], ttlSeconds: 60 }),
      () => client.renewTemporaryLogin("mailer.abc", 60),
      () => client.revokeTemporaryLogins({ usernames: ["mailer.abc"] }),
      () => client.listTemporaryLogins()
    ]) {
      try {
        await run();
        expect.unreachable("expected temporary login call to fail");
      } catch (error) {
        expect(error).toBeInstanceOf(FerricStoreError);
        const fsError = error as FerricStoreError;
        expect(fsError.retryable).toBe(false);
        expect(fsError.safeToRetry).toBe(false);
        expect(fsError.message).toMatch(/0\.2\.17|CLUSTER\.UPGRADE FINALIZE/u);
      }
    }
  });

  it("treats lease_deadline_ms=0 on completed or unclaimed Flow records as undefined", async () => {
    const executor = new FakeExecutor([
      {
        fencing_token: 1,
        id: Buffer.from("done-1"),
        lease_deadline_ms: 0,
        lease_token: Buffer.alloc(0),
        partition_key: Buffer.from("acme:1"),
        state: Buffer.from("completed"),
        type: Buffer.from("mail"),
        version: 3
      }
    ]);
    const client = new FerricStoreClient(executor);

    const record = await client.get("done-1", { partitionKey: "acme:1" });
    expect(record?.state).toBe("completed");
    expect(record?.leaseExpiresAtMs).toBeUndefined();
  });
});
