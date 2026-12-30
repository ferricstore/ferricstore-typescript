import { FerricStoreAdministrationClient } from "./client-administration.js";
import { integer } from "./internal.js";
import {
  buildIssueTemporaryLoginArgs,
  buildListTemporaryLoginsArgs,
  buildRenewTemporaryLoginArgs,
  buildRevokeTemporaryLoginsArgs,
  mapTemporaryLoginError,
  parseIssuedTemporaryLoginsResponse,
  parseTemporaryLoginRenewalResponse,
  parseTemporaryLoginResponse,
  type IssueTemporaryLoginOptions,
  type IssuedTemporaryLogin,
  type ListTemporaryLoginsOptions,
  type RevokeTemporaryLoginsOptions,
  type TemporaryLogin,
  type TemporaryLoginRenewal
} from "./temporary-logins.js";

/**
 * @internal
 *
 * Temporary login management methods (`ACL ISSUE`, `ACL RENEW`, `ACL REVOKE`, `ACL ISSUED`).
 * Reached through {@link FerricStoreClient}.
 *
 * @example Issue and revoke a short-lived worker login
 * ```ts
 * const login = await client.issueTemporaryLogin({ ttlSeconds: 60, rules: ["~acme:*", "+@worker"] });
 * await client.revokeTemporaryLogins({ usernames: [login.username] });
 * ```
 */
export class FerricStoreTemporaryLoginClient extends FerricStoreAdministrationClient {
  /**
   * Issues a short-lived, least-privilege temporary login for a worker or job (`ACL ISSUE`).
   *
   * Requires `ferricstore2 v0.2.17` or newer and `+acl|issue` (or admin) permissions. Any cluster
   * member accepts this command. When `maxSeconds` is set, SDK workers authenticating with the
   * returned credentials automatically renew the login until `maxExpiresAtMs` is reached and then
   * drain gracefully.
   *
   * @param options - Lifetime (`ttlSeconds`), optional hard cap (`maxSeconds`), optional username
   *   prefix (`name`), optional Flow type allow-list (`types`), and required ACL `rules`.
   * @returns A {@link TemporaryLogin} whose `password` is redacted in `toString()`, `toJSON()`,
   *   and `util.inspect()`.
   * @throws `TypeError` or `RangeError` for invalid arguments before sending any command.
   * @throws {@link FerricStoreError} when the server does not support temporary logins, the
   *   cluster upgrade has not been finalized, or the caller lacks permission.
   *
   * @example Issue a self-renewable login for mail workers
   * ```ts
   * const login = await client.issueTemporaryLogin({
   *   ttlSeconds: 300,
   *   maxSeconds: 3_600,
   *   name: "mailer",
   *   types: ["email"],
   *   rules: ["~acme:*", "+@worker"]
   * });
   * console.log(login.username, login.canSelfRenew);
   * ```
   */
  async issueTemporaryLogin(options: IssueTemporaryLoginOptions): Promise<TemporaryLogin> {
    const args = buildIssueTemporaryLoginArgs(options);
    try {
      return parseTemporaryLoginResponse(await this.commandArgs(args));
    } catch (error) {
      mapTemporaryLoginError(error, "ACL ISSUE");
    }
  }

  /**
   * Extends the expiry of an active temporary login (`ACL RENEW`).
   *
   * Issuers and admins may extend logins they control. A temporary login issued with `maxSeconds`
   * may also renew itself; the server caps self-renewal at the original `ttlSeconds` step and
   * `maxExpiresAtMs`. Any cluster member accepts this command.
   *
   * @param username - The temporary login's username.
   * @param ttlSeconds - Requested TTL extension in seconds (`1` to `604_800`).
   * @returns The updated expiry bounds in server Unix milliseconds.
   * @throws `TypeError` or `RangeError` for an empty username or out-of-range TTL.
   * @throws {@link FerricStoreError} when the login does not exist, was revoked, or the server
   *   does not support `ACL RENEW`.
   *
   * @example Renew an active temporary login
   * ```ts
   * const login = await client.issueTemporaryLogin({
   *   ttlSeconds: 60,
   *   maxSeconds: 600,
   *   rules: ["~acme:*", "+@worker"]
   * });
   * const renewed = await client.renewTemporaryLogin(login.username, 120);
   * console.log(renewed.username, renewed.expiresAtMs);
   * ```
   */
  async renewTemporaryLogin(username: string, ttlSeconds: number): Promise<TemporaryLoginRenewal> {
    const args = buildRenewTemporaryLoginArgs(username, ttlSeconds);
    try {
      return parseTemporaryLoginRenewalResponse(await this.commandArgs(args));
    } catch (error) {
      mapTemporaryLoginError(error, "ACL RENEW");
    }
  }

  /**
   * Immediately revokes one or more temporary logins (`ACL REVOKE`), disconnecting active sessions
   * that authenticate with them.
   *
   * Pass `{ usernames: [...] }` to revoke specific logins, `{ all: true }` to revoke all logins
   * issued by the current user, or `{ all: true, issuedBy }` (admin) to revoke all logins issued
   * by a specific user. Any cluster member accepts this command.
   *
   * @param options - Specific usernames or an `all: true` revocation selector.
   * @returns How many temporary logins were revoked.
   * @throws `TypeError` for missing, empty, or conflicting options.
   * @throws {@link FerricStoreError} when the server refuses the command or does not support
   *   `ACL REVOKE`.
   *
   * @example Revoke a temporary login when a worker finishes early
   * ```ts
   * const login = await client.issueTemporaryLogin({ ttlSeconds: 60, rules: ["~acme:*", "+@worker"] });
   * const revoked = await client.revokeTemporaryLogins({ usernames: [login.username] });
   * console.log(revoked); // 1
   * ```
   */
  async revokeTemporaryLogins(options: RevokeTemporaryLoginsOptions): Promise<number> {
    const args = buildRevokeTemporaryLoginsArgs(options);
    try {
      return integer(await this.commandArgs(args));
    } catch (error) {
      mapTemporaryLoginError(error, "ACL REVOKE");
    }
  }

  /**
   * Lists active temporary logins (`ACL ISSUED`).
   *
   * With no options, lists temporary logins issued by the current user. Pass `{ all: true }` to
   * list logins across all issuers, or `{ issuedBy }` to filter by one issuer.
   *
   * @param options - Optional issuer filter (`all` or `issuedBy`).
   * @returns Active temporary login records (without passwords).
   * @throws `TypeError` when both `all: true` and `issuedBy` are given, or `issuedBy` is empty.
   * @throws {@link FerricStoreError} when the caller lacks permission or the server does not
   *   support `ACL ISSUED`.
   *
   * @example List temporary logins issued by this client
   * ```ts
   * const active = await client.listTemporaryLogins();
   * console.log(active.length);
   * ```
   */
  async listTemporaryLogins(options: ListTemporaryLoginsOptions = {}): Promise<IssuedTemporaryLogin[]> {
    const args = buildListTemporaryLoginsArgs(options);
    try {
      return parseIssuedTemporaryLoginsResponse(await this.commandArgs(args));
    } catch (error) {
      mapTemporaryLoginError(error, "ACL ISSUED");
    }
  }
}
