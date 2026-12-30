import { Buffer } from "node:buffer";
import { inspect } from "node:util";
import { FerricStoreError } from "./errors.js";
import { field, integer, text, type CommandArgument } from "./internal.js";
import { snapshotOwnStringArray } from "./string-array-snapshot.js";

/** Maximum temporary login TTL or hard lifetime cap accepted by the server, in seconds (7 days). */
export const MAX_TEMPORARY_LOGIN_TTL_SECONDS = 604_800;

const NAME_PATTERN = /^[A-Za-z0-9._-]+$/u;
const MAX_NAME_LENGTH = 64;
const MAX_TYPE_UTF8_BYTES = 128;
const REDACTED_PASSWORD = "[REDACTED]";
const CUSTOM_INSPECT_SYMBOL: typeof inspect.custom = inspect.custom;

/**
 * Redacted plain-object representation returned by {@link TemporaryLogin.toJSON}.
 *
 * @example Serialize a temporary login safely for structured logs
 * ```ts
 * const login = await client.issueTemporaryLogin({ ttlSeconds: 60, rules: ["~acme:*", "+@worker"] });
 * const safe = login.toJSON();
 * console.log(safe.username, safe.password); // "<username>" "[REDACTED]"
 * ```
 */
export interface TemporaryLoginJSON {
  /** The generated temporary username. */
  readonly username: string;
  /** Always `"[REDACTED]"`, never the raw secret. */
  readonly password: "[REDACTED]";
  /** Server Unix expiry timestamp in milliseconds. */
  readonly expiresAtMs: number;
  /** Server Unix hard expiry cap in milliseconds, or `null` when issued without `maxSeconds`. */
  readonly maxExpiresAtMs: number | null;
}

/**
 * A newly issued short-lived login returned by {@link FerricStoreClient.issueTemporaryLogin}.
 *
 * Access the secret directly via {@link password} when building worker credentials. Formatting
 * helpers ({@link toString}, {@link toJSON}, and Node's `util.inspect`) always redact
 * {@link password} as `"[REDACTED]"` so secrets are not leaked into logs.
 *
 * @example Issue a scoped temporary login and log it safely
 * ```ts
 * const login = await client.issueTemporaryLogin({
 *   ttlSeconds: 300,
 *   maxSeconds: 3_600,
 *   name: "mailer",
 *   types: ["email"],
 *   rules: ["~acme:*", "+@worker"]
 * });
 * console.log(login.canSelfRenew, JSON.stringify(login)); // true, password is "[REDACTED]"
 * ```
 */
export class TemporaryLogin {
  /** The generated temporary username (for example `mailer.AbCd1234`). */
  readonly username: string;
  /**
   * The raw generated password for authenticating the temporary worker. Pass it directly to
   * connection options; never log it.
   */
  readonly password: string;
  /** Server Unix timestamp in milliseconds when this login currently expires. */
  readonly expiresAtMs: number;
  /**
   * Server Unix timestamp in milliseconds beyond which the login cannot be renewed, or `null` when
   * issued without `maxSeconds`.
   */
  readonly maxExpiresAtMs: number | null;

  /**
   * Creates a {@link TemporaryLogin} instance. Applications receive these from
   * {@link FerricStoreClient.issueTemporaryLogin}; tests may construct one directly.
   *
   * @param fields - The username, password, and server-clock expiry bounds.
   */
  constructor(fields: {
    /** The generated temporary username. */
    readonly username: string;
    /** The generated password. */
    readonly password: string;
    /** Server Unix expiry timestamp in milliseconds. */
    readonly expiresAtMs: number;
    /** Server Unix hard expiry cap in milliseconds, or `null` when not self-renewable. */
    readonly maxExpiresAtMs: number | null;
  }) {
    this.username = fields.username;
    this.password = fields.password;
    this.expiresAtMs = fields.expiresAtMs;
    this.maxExpiresAtMs = fields.maxExpiresAtMs;
    Object.freeze(this);
  }

  /**
   * Whether a worker authenticating with this login can automatically renew it up to
   * {@link maxExpiresAtMs} (`true` when `maxSeconds` was specified at issue time).
   */
  get canSelfRenew(): boolean {
    return this.maxExpiresAtMs !== null;
  }

  /**
   * Returns a human-readable summary with {@link password} redacted as `"[REDACTED]"`.
   *
   * @returns A redacted string safe for logs.
   *
   * @example Safe string interpolation
   * ```ts
   * const login = await client.issueTemporaryLogin({ ttlSeconds: 60, rules: ["~acme:*", "+@worker"] });
   * console.log(`issued ${login}`); // password is "[REDACTED]"
   * ```
   */
  toString(): string {
    return `TemporaryLogin { username: ${JSON.stringify(this.username)}, password: "${REDACTED_PASSWORD}", expiresAtMs: ${this.expiresAtMs}, maxExpiresAtMs: ${String(this.maxExpiresAtMs)} }`;
  }

  /**
   * Returns a JSON-serializable object with {@link password} redacted as `"[REDACTED]"`.
   *
   * @returns A redacted object for `JSON.stringify`.
   *
   * @example Safe JSON serialization
   * ```ts
   * const login = await client.issueTemporaryLogin({ ttlSeconds: 60, rules: ["~acme:*", "+@worker"] });
   * console.log(JSON.stringify(login)); // {"username":...,"password":"[REDACTED]",...}
   * ```
   */
  toJSON(): TemporaryLoginJSON {
    return {
      expiresAtMs: this.expiresAtMs,
      maxExpiresAtMs: this.maxExpiresAtMs,
      password: REDACTED_PASSWORD,
      username: this.username
    };
  }

  /**
   * Custom Node.js `util.inspect` hook that always redacts {@link password} as `"[REDACTED]"`.
   *
   * @returns A redacted string for `console.log` and `util.inspect`.
   *
   * @example Safe console inspection
   * ```ts
   * const login = await client.issueTemporaryLogin({ ttlSeconds: 60, rules: ["~acme:*", "+@worker"] });
   * console.log(login); // password is "[REDACTED]"
   * ```
   */
  [CUSTOM_INSPECT_SYMBOL](): string {
    return this.toString();
  }
}

/**
 * Result of renewing a temporary login via {@link FerricStoreClient.renewTemporaryLogin}.
 *
 * @example Check the extended expiry timestamp
 * ```ts
 * const login = await client.issueTemporaryLogin({ ttlSeconds: 60, maxSeconds: 300, rules: ["~acme:*", "+@worker"] });
 * const renewal: TemporaryLoginRenewal = await client.renewTemporaryLogin(login.username, 120);
 * console.log(renewal.username, renewal.expiresAtMs, renewal.maxExpiresAtMs);
 * ```
 */
export interface TemporaryLoginRenewal {
  /** The renewed temporary username. */
  readonly username: string;
  /** Updated server Unix expiry timestamp in milliseconds. */
  readonly expiresAtMs: number;
  /** Server Unix hard expiry cap in milliseconds, or `null` when issued without `maxSeconds`. */
  readonly maxExpiresAtMs: number | null;
  /** Optional server Unix timestamp in milliseconds reported by newer servers. */
  readonly serverNowMs?: number;
  /** Optional effective renewal TTL in milliseconds reported by newer servers. */
  readonly ttlMs?: number;
  /** Optional remaining login lifetime in milliseconds reported by newer servers. */
  readonly remainingMs?: number;
}

/**
 * Metadata for an active temporary login returned by {@link FerricStoreClient.listTemporaryLogins}.
 *
 * @example Inspect active temporary logins
 * ```ts
 * const logins: IssuedTemporaryLogin[] = await client.listTemporaryLogins();
 * for (const entry of logins) console.log(entry.username, entry.issuer, entry.rules);
 * ```
 */
export interface IssuedTemporaryLogin {
  /** The temporary login's generated username. */
  readonly username: string;
  /** The permanent user that issued this temporary login. */
  readonly issuer: string;
  /** Server Unix expiry timestamp in milliseconds. */
  readonly expiresAtMs: number;
  /** Server Unix hard expiry cap in milliseconds, or `null` when issued without `maxSeconds`. */
  readonly maxExpiresAtMs: number | null;
  /** Normalized ACL rules attached to the temporary login. */
  readonly rules: string;
}

/**
 * Parameters for {@link FerricStoreClient.issueTemporaryLogin}.
 *
 * @example Issue a self-renewable worker login scoped to two Flow types and one tenant prefix
 * ```ts
 * const options: IssueTemporaryLoginOptions = {
 *   ttlSeconds: 300,
 *   maxSeconds: 3_600,
 *   name: "mailer",
 *   types: ["email", "sms"],
 *   rules: ["~acme:*", "+@worker"]
 * };
 * const login = await client.issueTemporaryLogin(options);
 * console.log(login.username);
 * ```
 */
export interface IssueTemporaryLoginOptions {
  /** Initial lifetime in seconds: a whole number from `1` to `604_800` (7 days). */
  readonly ttlSeconds: number;
  /**
   * Hard lifetime cap in seconds: a whole number from {@link ttlSeconds} to `604_800` (7 days).
   * Setting `maxSeconds` allows workers authenticating with this login to self-renew automatically
   * until the cap is reached.
   */
  readonly maxSeconds?: number;
  /**
   * Optional username prefix (1 to 64 ASCII characters matching `[A-Za-z0-9._-]+`). The server
   * appends a dot and random suffix.
   */
  readonly name?: string;
  /**
   * Optional Flow types the temporary login may access. Each type must be non-empty and at most
   * 128 UTF-8 bytes.
   */
  readonly types?: readonly string[];
  /**
   * Non-empty list of ACL rules (for example `["~acme:*", "+@worker"]`). Each rule must be a
   * non-empty string.
   */
  readonly rules: readonly string[];
}

/**
 * Parameters for {@link FerricStoreClient.revokeTemporaryLogins}.
 *
 * Provide either `{ usernames: [...] }` to revoke specific logins, or `{ all: true, issuedBy? }`
 * to revoke all temporary logins (yours by default, or another issuer's when `issuedBy` is set).
 *
 * @example Revoke one temporary login by username
 * ```ts
 * const login = await client.issueTemporaryLogin({ ttlSeconds: 60, rules: ["~acme:*", "+@worker"] });
 * const options: RevokeTemporaryLoginsOptions = { usernames: [login.username] };
 * console.log(await client.revokeTemporaryLogins(options));
 * ```
 */
export type RevokeTemporaryLoginsOptions =
  | {
      /** Specific temporary usernames to revoke (non-empty list of non-empty strings). */
      readonly usernames: readonly string[];
      /** Must not be `true` when `usernames` is set. */
      readonly all?: false;
      /** Cannot be combined with `usernames`. */
      readonly issuedBy?: never;
    }
  | {
      /** Revoke every active temporary login (in your scope, or for `issuedBy`). */
      readonly all: true;
      /** Optional permanent issuer username whose temporary logins should be revoked. */
      readonly issuedBy?: string;
      /** Cannot be combined with `all: true`. */
      readonly usernames?: never;
    };

/**
 * Filter options for {@link FerricStoreClient.listTemporaryLogins}.
 *
 * @example List all temporary logins across issuers
 * ```ts
 * const options: ListTemporaryLoginsOptions = { all: true };
 * console.log((await client.listTemporaryLogins(options)).length);
 * ```
 */
export interface ListTemporaryLoginsOptions {
  /** List active temporary logins issued by all users. Cannot be combined with `issuedBy`. */
  readonly all?: boolean;
  /** List active temporary logins issued by one permanent user. Cannot be combined with `all: true`. */
  readonly issuedBy?: string;
}

/**
 * Notification delivered to a worker's `onLoginExpiring` callback when its temporary login reaches
 * its maximum lifetime or is revoked/expired and the worker begins draining.
 *
 * Never contains the login's password.
 *
 * @example Trigger credential replacement when a worker's temporary login begins draining
 * ```ts
 * const handleExpiring = (event: LoginExpiringEvent): void => {
 *   console.log(event.username, event.reason, event.expiresAtMs);
 * };
 * const worker = queue.worker({ onLoginExpiring: handleExpiring });
 * console.log(worker.options.onLoginExpiring === handleExpiring);
 * ```
 */
export interface LoginExpiringEvent {
  /** The temporary login's username that is expiring or no longer valid. */
  readonly username: string;
  /** Last known server Unix expiry timestamp in milliseconds. */
  readonly expiresAtMs: number;
  /** Server Unix hard lifetime cap in milliseconds, or `null` if unknown. */
  readonly maxExpiresAtMs: number | null;
  /**
   * Why the worker is stopping: `"max_lifetime_reached"` when self-renewal reached
   * `maxExpiresAtMs`, or `"revoked_or_expired"` when the server refused the login.
   */
  readonly reason: "max_lifetime_reached" | "revoked_or_expired";
}

/** @internal Validate and encode `ACL ISSUE` arguments. */
export function buildIssueTemporaryLoginArgs(options: IssueTemporaryLoginOptions): CommandArgument[] {
  if (typeof options !== "object" || options == null) {
    throw new TypeError("issueTemporaryLogin options must be an object");
  }
  const ttlSeconds = validateTtlSeconds(options.ttlSeconds, "ttlSeconds");
  const args: CommandArgument[] = ["ACL", "ISSUE", "TTL", String(ttlSeconds)];

  if (options.maxSeconds != null) {
    const maxSeconds = validateTtlSeconds(options.maxSeconds, "maxSeconds");
    if (maxSeconds < ttlSeconds) {
      throw new RangeError("maxSeconds must be greater than or equal to ttlSeconds");
    }
    args.push("MAX", String(maxSeconds));
  }

  if (options.name != null) {
    if (typeof options.name !== "string" || options.name.length === 0 || options.name.length > MAX_NAME_LENGTH || !NAME_PATTERN.test(options.name)) {
      throw new TypeError("name must be 1 to 64 ASCII characters matching [A-Za-z0-9._-]+");
    }
    args.push("NAME", options.name);
  }

  if (options.types != null) {
    const types = snapshotOwnStringArray(options.types, "issueTemporaryLogin types");
    for (const typeName of types) {
      const byteLength = Buffer.byteLength(typeName, "utf8");
      if (byteLength === 0 || byteLength > MAX_TYPE_UTF8_BYTES) {
        throw new TypeError("each type must be a non-empty string of at most 128 UTF-8 bytes");
      }
      // Critical wire rule: emit each type as its own TYPE <t> pair.
      args.push("TYPE", typeName);
    }
  }

  const rules = snapshotOwnStringArray(options.rules, "issueTemporaryLogin rules");
  if (rules.length === 0) {
    throw new TypeError("issueTemporaryLogin rules must be a non-empty array of non-empty strings");
  }
  for (const rule of rules) {
    if (rule.length === 0) {
      throw new TypeError("issueTemporaryLogin rules must contain only non-empty strings");
    }
    args.push(rule);
  }

  return args;
}

/** @internal Validate and encode `ACL RENEW` arguments. */
export function buildRenewTemporaryLoginArgs(username: string, ttlSeconds: number): CommandArgument[] {
  if (typeof username !== "string" || username.length === 0) {
    throw new TypeError("username must be a non-empty string");
  }
  const ttl = validateTtlSeconds(ttlSeconds, "ttlSeconds");
  return ["ACL", "RENEW", username, "TTL", String(ttl)];
}

/** @internal Validate and encode `ACL REVOKE` arguments. */
export function buildRevokeTemporaryLoginsArgs(options: RevokeTemporaryLoginsOptions): CommandArgument[] {
  if (typeof options !== "object" || options == null) {
    throw new TypeError("revokeTemporaryLogins options must be an object");
  }
  const raw = options as Record<string, unknown>;
  const hasUsernames = raw.usernames !== undefined;
  const all = raw.all;
  const hasIssuedBy = raw.issuedBy !== undefined;

  if (all != null && typeof all !== "boolean") {
    throw new TypeError("revokeTemporaryLogins all must be a boolean");
  }
  if (all === true && hasUsernames) {
    throw new TypeError("revokeTemporaryLogins cannot combine all: true with usernames");
  }
  if (hasUsernames && hasIssuedBy) {
    throw new TypeError("revokeTemporaryLogins cannot combine usernames with issuedBy");
  }
  if (all === true) {
    if (hasIssuedBy) {
      if (typeof raw.issuedBy !== "string" || raw.issuedBy.length === 0) {
        throw new TypeError("revokeTemporaryLogins issuedBy must be a non-empty string");
      }
      return ["ACL", "REVOKE", "ALL", "BY", raw.issuedBy];
    }
    return ["ACL", "REVOKE", "ALL"];
  }
  if (!hasUsernames) {
    throw new TypeError("revokeTemporaryLogins requires either usernames or all: true");
  }
  if (hasIssuedBy) {
    throw new TypeError("revokeTemporaryLogins issuedBy requires all: true");
  }
  const usernames = snapshotOwnStringArray(
    raw.usernames as readonly string[],
    "revokeTemporaryLogins usernames"
  );
  if (usernames.length === 0 || usernames.some((name) => name.length === 0)) {
    throw new TypeError("revokeTemporaryLogins usernames must be a non-empty array of non-empty strings");
  }
  return ["ACL", "REVOKE", ...usernames];
}

/** @internal Validate and encode `ACL ISSUED` arguments. */
export function buildListTemporaryLoginsArgs(options: ListTemporaryLoginsOptions = {}): CommandArgument[] {
  if (typeof options !== "object" || options == null) {
    throw new TypeError("listTemporaryLogins options must be an object");
  }
  if (options.all != null && typeof options.all !== "boolean") {
    throw new TypeError("listTemporaryLogins all must be a boolean");
  }
  if (options.all === true && options.issuedBy != null) {
    throw new TypeError("listTemporaryLogins cannot combine all: true with issuedBy");
  }
  if (options.issuedBy != null) {
    if (typeof options.issuedBy !== "string" || options.issuedBy.length === 0) {
      throw new TypeError("listTemporaryLogins issuedBy must be a non-empty string");
    }
    return ["ACL", "ISSUED", "BY", options.issuedBy];
  }
  return options.all === true ? ["ACL", "ISSUED", "ALL"] : ["ACL", "ISSUED"];
}

/** @internal Decode `ACL ISSUE` response into a redacted {@link TemporaryLogin}. */
export function parseTemporaryLoginResponse(response: unknown): TemporaryLogin {
  assertRecord(response, "ACL ISSUE");
  return new TemporaryLogin({
    expiresAtMs: requiredSafeIntField(response, "expires_at_ms", "ACL ISSUE"),
    maxExpiresAtMs: nullableSafeIntField(response, "max_expires_at_ms", "ACL ISSUE"),
    password: requiredStringField(response, "password", "ACL ISSUE"),
    username: requiredStringField(response, "username", "ACL ISSUE")
  });
}

/** @internal Decode `ACL RENEW` response (including optional future server clock fields). */
export function parseTemporaryLoginRenewalResponse(response: unknown): TemporaryLoginRenewal {
  assertRecord(response, "ACL RENEW");
  const serverNowMs = optionalNonNegativeSafeIntField(response, "server_now_ms");
  const ttlMs = optionalNonNegativeSafeIntField(response, "ttl_ms");
  const remainingMs = optionalNonNegativeSafeIntField(response, "remaining_ms");
  return {
    expiresAtMs: requiredSafeIntField(response, "expires_at_ms", "ACL RENEW"),
    maxExpiresAtMs: nullableSafeIntField(response, "max_expires_at_ms", "ACL RENEW"),
    ...(remainingMs == null ? {} : { remainingMs }),
    ...(serverNowMs == null ? {} : { serverNowMs }),
    ...(ttlMs == null ? {} : { ttlMs }),
    username: requiredStringField(response, "username", "ACL RENEW")
  };
}

/** @internal Decode `ACL ISSUED` response into typed rows. */
export function parseIssuedTemporaryLoginsResponse(response: unknown): IssuedTemporaryLogin[] {
  if (!Array.isArray(response)) {
    throw new TypeError("ACL ISSUED returned an unexpected response");
  }
  const rows: IssuedTemporaryLogin[] = [];
  for (let index = 0; index < response.length; index += 1) {
    if (!Object.hasOwn(response, index)) {
      throw new TypeError(`ACL ISSUED response item ${index} is missing`);
    }
    const item: unknown = response[index];
    assertRecord(item, "ACL ISSUED item");
    rows.push({
      expiresAtMs: requiredSafeIntField(item, "expires_at_ms", "ACL ISSUED item"),
      issuer: requiredStringField(item, "issuer", "ACL ISSUED item"),
      maxExpiresAtMs: nullableSafeIntField(item, "max_expires_at_ms", "ACL ISSUED item"),
      rules: requiredRulesField(item, "ACL ISSUED item"),
      username: requiredStringField(item, "username", "ACL ISSUED item")
    });
  }
  return rows;
}

/** @internal Map older-server and unfinalized-upgrade server errors to clear non-retryable errors. */
export function mapTemporaryLoginError(error: unknown, commandLabel: string): never {
  if (error instanceof Error) {
    const raw = error instanceof FerricStoreError ? error.raw : error;
    if (/unknown subcommand ['"]?(?:issue|renew|revoke|issued)['"]?/iu.test(error.message)) {
      throw new FerricStoreError(
        `${commandLabel} is not supported by this server (requires ferricstore2 v0.2.17 or newer): ${error.message}`,
        { cause: error, raw, retryable: false, safeToRetry: false }
      );
    }
    if (/needs format level|CLUSTER\.UPGRADE\s+FINALIZE/iu.test(error.message)) {
      throw new FerricStoreError(
        `${commandLabel} requires the cluster upgrade to be finalized (send CLUSTER.UPGRADE FINALIZE): ${error.message}`,
        { cause: error, raw, retryable: false, safeToRetry: false }
      );
    }
  }
  throw error;
}

function validateTtlSeconds(value: number, name: string): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value)) {
    throw new TypeError(`${name} must be a safe integer between 1 and ${MAX_TEMPORARY_LOGIN_TTL_SECONDS}`);
  }
  if (value < 1 || value > MAX_TEMPORARY_LOGIN_TTL_SECONDS) {
    throw new RangeError(`${name} must be between 1 and ${MAX_TEMPORARY_LOGIN_TTL_SECONDS}`);
  }
  return value;
}

function assertRecord(value: unknown, context: string): void {
  const isMap = value instanceof Map;
  const isPlain = typeof value === "object" && value != null && !Array.isArray(value) &&
    !Buffer.isBuffer(value) && !(value instanceof Uint8Array);
  if (!isMap && !isPlain) {
    throw new TypeError(`${context} returned an unexpected response`);
  }
}

function requiredStringField(source: unknown, key: string, context: string): string {
  const raw = field(source, key);
  if (typeof raw !== "string" && !Buffer.isBuffer(raw) && !(raw instanceof Uint8Array)) {
    throw new TypeError(`${context} is missing required ${key}`);
  }
  const value = text(raw);
  if (value.length === 0) {
    throw new TypeError(`${context} is missing required ${key}`);
  }
  return value;
}

function requiredRulesField(source: unknown, context: string): string {
  const raw = field(source, "rules");
  if (typeof raw === "string" || Buffer.isBuffer(raw) || raw instanceof Uint8Array) {
    return text(raw);
  }
  if (Array.isArray(raw)) {
    return (raw as readonly unknown[]).map((item) => text(item)).join(" ");
  }
  throw new TypeError(`${context} is missing required rules`);
}

function requiredSafeIntField(source: unknown, key: string, context: string): number {
  const raw = field(source, key);
  if (raw == null || raw === "") {
    throw new TypeError(`${context} is missing required ${key}`);
  }
  return integer(raw);
}

function nullableSafeIntField(source: unknown, key: string, context: string): number | null {
  const raw = field(source, key);
  if (raw == null) return null;
  if (raw === "") {
    throw new TypeError(`${context} has invalid ${key}`);
  }
  return integer(raw);
}

function optionalNonNegativeSafeIntField(source: unknown, key: string): number | undefined {
  const raw = field(source, key);
  if (raw == null || raw === "") return undefined;
  try {
    const parsed = integer(raw);
    return parsed >= 0 ? parsed : undefined;
  } catch {
    return undefined;
  }
}
