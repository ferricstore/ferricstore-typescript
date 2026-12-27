/**
 * Keeps the conversations of the OpenAI Agents SDK in FerricStore, so that an agent remembers them
 * after a restart and on every server of your application.
 *
 * Install `@openai/agents` next to this package. Legacy key-value adapter retained for semver
 * compatibility; not supported by `ferricstore2`.
 *
 * @example An agent that remembers a customer
 * ```ts
 * import { Agent, run } from "@openai/agents";
 * import { FerricStoreClient } from "@ferricstore/ferricstore";
 * import { FerricStoreSession } from "@ferricstore/ferricstore/openai-agents";
 *
 * const client = await FerricStoreClient.fromUrl("ferric://127.0.0.1:6388");
 * const agent = new Agent({ name: "Support", instructions: "Help with orders." });
 * const session = new FerricStoreSession(client, { sessionId: "customer-42" });
 *
 * await run(agent, "My order is order-1001.", { session });
 * const answer = await run(agent, "When will it arrive?", { session }); // knows which order
 * ```
 *
 * @packageDocumentation
 */

import { createHash, randomUUID } from "node:crypto";

import type {
  AgentInputItem,
  Session,
  SessionHistoryRewriteArgs,
  SessionHistoryRewriteAwareSession,
  SessionHistoryTransaction,
  SessionHistoryTransactionArgs,
  SessionHistoryTransactionAwareSession
} from "@openai/agents";

import {
  normalizeKeyPrefix,
  readAtomicValue,
  type FerricStoreCommandClient,
  type FerricStoreLockOptions,
  withMutationLocks
} from "./agent-persistence/durability.js";
import {
  cloneSnapshot,
  decodeSnapshot,
  encodeSnapshot,
  legacySnapshotDigest,
  snapshotDigest,
  snapshotsEqual
} from "./agent-persistence/snapshot.js";

const SESSION_FORMAT_VERSION = 1;
const SESSION_STATE_FIELD = "state";
const RECEIPT_DIGEST_VERSION = "v2:";

interface StoredSessionState {
  readonly formatVersion: typeof SESSION_FORMAT_VERSION;
  readonly items: AgentInputItem[];
  readonly operations: Record<string, string>;
  readonly sessionId: string;
}

/**
 * Which conversation a {@link FerricStoreSession} is, and where it is kept.
 *
 * @example A conversation per customer, apart from the test system
 * ```ts
 * const options: FerricStoreSessionOptions = { sessionId: "customer-42", keyPrefix: "support:prod:session" };
 * const session = new FerricStoreSession(client, options);
 * ```
 */
export interface FerricStoreSessionOptions extends FerricStoreLockOptions {
  /**
   * The conversation's name. The same name gives the same history everywhere. A new random one when
   * left out: keep `session.sessionId` to find it again.
   */
  sessionId?: string;
  /** What a new conversation begins with. Ignored when it exists already. */
  initialItems?: AgentInputItem[];
  /**
   * What the keys on the server begin with. `openai:agents:session` by default. Give each
   * application its own.
   */
  keyPrefix?: string;
  /**
   * Only for history written by the first version of this adapter on servers with another language
   * setting: those settings, such as `["de-DE"]`. They let a repeated transaction be recognised.
   */
  legacyReceiptLocales?: string[];
}

/**
 * One conversation of an agent, kept in FerricStore. Give it to `run()` of the OpenAI Agents SDK as
 * `session`.
 *
 * Several processes can use the same conversation: a change is stored as a whole or not at all, and
 * a reader never sees half of it. It keeps the conversation only. When the agent's run itself must
 * survive a crash, with retries and timers, run it in a Flow.
 *
 * Legacy key-value adapter retained for semver compatibility; not supported by `ferricstore2`.
 *
 * @example Continue yesterday's conversation
 * ```ts
 * import { Agent, run } from "@openai/agents";
 * import { FerricStoreSession } from "@ferricstore/ferricstore/openai-agents";
 *
 * const agent = new Agent({ name: "Support", instructions: "Help with orders." });
 * const session = new FerricStoreSession(client, { sessionId: "customer-42" });
 * const result = await run(agent, "Is there news about my order?", { session });
 * console.log(result.finalOutput);
 * ```
 */
export class FerricStoreSession implements
  Session,
  SessionHistoryRewriteAwareSession,
  SessionHistoryTransactionAwareSession {
  /** The client that sends the commands. */
  readonly client: FerricStoreCommandClient;
  /** The conversation's name: yours, or the random one that was made. */
  readonly sessionId: string;
  /** What the keys on the server begin with. */
  readonly keyPrefix: string;
  private readonly initialItems: AgentInputItem[];
  private readonly lockOptions: FerricStoreLockOptions;
  private readonly legacyReceiptLocales: readonly string[];
  private readonly sessionKey: string;
  private readonly stateKey: string;
  private readonly lockKey: string;

  /**
   * Names a conversation. Nothing is sent yet: a new one is stored with its first change.
   *
   * @param client - A client connected to a FerricStore server.
   * @param options - Which conversation, and where it is kept.
   * @throws `TypeError` when `sessionId` is empty or `keyPrefix` has no usable character.
   *
   * @example A new conversation whose name is kept for later
   * ```ts
   * const session = new FerricStoreSession(client);
   * await client.kv.set("customer:42:conversation", session.sessionId);
   * ```
   */
  constructor(client: FerricStoreCommandClient, options: FerricStoreSessionOptions = {}) {
    this.client = client;
    this.sessionId = options.sessionId ?? randomUUID();
    if (typeof this.sessionId !== "string" || this.sessionId.trim().length === 0) {
      throw new TypeError("sessionId must be a non-empty string");
    }
    this.keyPrefix = normalizeKeyPrefix(options.keyPrefix ?? "openai:agents:session", "openai:agents:session");
    this.initialItems = snapshotItems(options.initialItems ?? [], "initialItems");
    this.lockOptions = {
      lockRetryMs: options.lockRetryMs,
      lockTtlMs: options.lockTtlMs,
      lockWaitMs: options.lockWaitMs
    };
    if (options.legacyReceiptLocales != null && !Array.isArray(options.legacyReceiptLocales)) {
      throw new TypeError("legacyReceiptLocales must be an array");
    }
    try {
      this.legacyReceiptLocales = Intl.getCanonicalLocales(options.legacyReceiptLocales ?? []);
    } catch (error) {
      throw new TypeError("legacyReceiptLocales contains an invalid locale", { cause: error });
    }
    const digest = createHash("sha256").update(this.sessionId, "utf8").digest("hex");
    this.sessionKey = `${this.keyPrefix}:{oais:${digest}}:session`;
    this.stateKey = `${this.sessionKey}:atomic-state`;
    this.lockKey = `${this.keyPrefix}:{oais:${digest}}:mutation-lock`;
  }

  /**
   * Gives the conversation's name, and stores the conversation if it is new.
   *
   * @returns The name.
   *
   * @example Make sure it exists
   * ```ts
   * const session = new FerricStoreSession(client, {
   *   sessionId: "customer-42",
   *   initialItems: [{ role: "user", content: "I am a premium customer." }]
   * });
   * await session.getSessionId(); // the first item is stored now
   * ```
   */
  async getSessionId(): Promise<string> {
    await this.mutate(async (state) => state);
    return this.sessionId;
  }

  /**
   * Reads the conversation, oldest first.
   *
   * @param limit - Only this many of the newest items. All of them when left out.
   * @returns The items; empty for a new conversation without `initialItems`.
   * @throws `TypeError` when `limit` is not a whole number.
   *
   * @example Show the last ten in a chat window
   * ```ts
   * const session = new FerricStoreSession(client, { sessionId: "customer-42" });
   * for (const item of await session.getItems(10)) console.log(item);
   * ```
   */
  async getItems(limit?: number): Promise<AgentInputItem[]> {
    if (limit != null && limit <= 0) return [];
    if (limit != null && !Number.isSafeInteger(limit)) {
      throw new TypeError("limit must be a safe integer");
    }
    const state = await this.readState();
    const items = limit == null ? state.items : state.items.slice(Math.max(state.items.length - limit, 0));
    return cloneSnapshot(items);
  }

  /**
   * Adds items at the end. `run()` does this for you; call it to add what happened outside of the
   * agent.
   *
   * @param items - What to add, oldest first.
   * @throws `Error` when other processes hold the conversation for longer than `lockWaitMs`.
   *
   * @example A person took over for a moment
   * ```ts
   * const session = new FerricStoreSession(client, { sessionId: "customer-42" });
   * await session.addItems([{ role: "user", content: "[A colleague refunded the shipping costs.]" }]);
   * ```
   */
  async addItems(items: AgentInputItem[]): Promise<void> {
    if (items.length === 0) return;
    const additions = snapshotItems(items, "items");
    await this.mutate(async (state) => ({
      ...state,
      items: [...state.items, ...additions]
    }));
  }

  /**
   * Replaces the whole conversation by a shorter one. For the compaction of the OpenAI Agents SDK,
   * which calls it when a conversation gets too long for the model.
   *
   * The old items are gone for good.
   *
   * @param items - The new conversation.
   *
   * @example Keep a summary only
   * ```ts
   * const session = new FerricStoreSession(client, { sessionId: "customer-42" });
   * await session.replaceHistoryWithCompaction([
   *   { role: "user", content: "Summary so far: order-1001 is late, the customer wants a refund." }
   * ]);
   * ```
   */
  async replaceHistoryWithCompaction(items: AgentInputItem[]): Promise<void> {
    const replacement = snapshotItems(items, "items");
    await this.mutate(async (state) => ({ ...state, items: replacement }));
  }

  /**
   * Removes the newest item.
   *
   * @returns The removed item, or `undefined` when the conversation is empty.
   *
   * @example Let the customer reword the last question
   * ```ts
   * const session = new FerricStoreSession(client, { sessionId: "customer-42" });
   * const removed = await session.popItem();
   * ```
   */
  async popItem(): Promise<AgentInputItem | undefined> {
    let popped: AgentInputItem | undefined;
    await this.mutate(async (state) => {
      popped = state.items.at(-1);
      return popped == null ? state : { ...state, items: state.items.slice(0, -1) };
    });
    return popped == null ? undefined : cloneSnapshot(popped);
  }

  /**
   * Empties the conversation. Its name stays usable, and `initialItems` do not come back.
   *
   * @example The customer asked to forget everything
   * ```ts
   * await new FerricStoreSession(client, { sessionId: "customer-42" }).clearSession();
   * ```
   */
  async clearSession(): Promise<void> {
    await this.mutate(async (state) => ({ ...state, items: [], operations: {} }));
  }

  /**
   * Corrects tool calls that are already in the conversation. The OpenAI Agents SDK calls it when
   * somebody changed the arguments of a tool call while approving it.
   *
   * @param args - The corrections: each names a tool call and what to put in its place.
   * @throws `TypeError` for a kind of correction this version does not know.
   *
   * @example The approved refund was smaller
   * ```ts
   * const session = new FerricStoreSession(client, { sessionId: "customer-42" });
   * await session.applyHistoryMutations({
   *   mutations: [{
   *     type: "replace_function_call",
   *     callId: "call-7",
   *     replacement: { type: "function_call", callId: "call-7", name: "refund", arguments: '{"cents":500}' }
   *   }]
   * });
   * ```
   */
  async applyHistoryMutations(args: SessionHistoryRewriteArgs): Promise<void> {
    if (args == null || !Array.isArray(args.mutations)) {
      throw new TypeError("session history mutations are invalid");
    }
    if (args.mutations.length === 0) return;
    const mutations = cloneSnapshot(args.mutations);
    await this.mutate(async (state) => {
      let items = cloneSnapshot(state.items);
      for (const mutation of mutations) {
        if (mutation.type !== "replace_function_call") {
          throw new TypeError("unsupported session history mutation");
        }
        const replacement = snapshotItem(mutation.replacement, "mutation replacement");
        let keptReplacement = false;
        const next: AgentInputItem[] = [];
        for (const item of items) {
          if (item.type === "function_call" && item.callId === mutation.callId) {
            if (!keptReplacement) {
              next.push(replacement);
              keptReplacement = true;
            }
          } else {
            next.push(item);
          }
        }
        items = next;
      }
      return { ...state, items };
    });
  }

  /**
   * Changes the end of the conversation exactly once, also when the call is repeated after a lost
   * answer. The OpenAI Agents SDK calls it for its own retries.
   *
   * @param args - The change and its `operationId`. Repeating the same change under the same id
   *   does nothing.
   * @throws `Error` when the id was used for another change, or when the end of the conversation is
   *   not what `expectedSuffix` says. Nothing is changed then.
   *
   * @example Add a message once
   * ```ts
   * const session = new FerricStoreSession(client, { sessionId: "customer-42" });
   * await session.applyHistoryTransaction({
   *   operationId: "delivery-notice-1001",
   *   transaction: { type: "append_items", items: [{ role: "user", content: "[The parcel has arrived.]" }] }
   * });
   * ```
   */
  async applyHistoryTransaction(args: SessionHistoryTransactionArgs): Promise<void> {
    const { operationId, transaction } = snapshotTransactionArgs(args);
    const digest = `${RECEIPT_DIGEST_VERSION}${snapshotDigest(transaction)}`;
    const legacyDigests = new Set([
      snapshotDigest(transaction),
      legacySnapshotDigest(transaction),
      ...this.legacyReceiptLocales.map((locale) => legacySnapshotDigest(transaction, locale))
    ]);
    await this.mutate(async (state) => {
      const existing = Object.getOwnPropertyDescriptor(state.operations, operationId)?.value as unknown;
      if (existing != null) {
        if (typeof existing !== "string") throw new Error("corrupt session history operation receipt");
        if (existing === digest) return state;
        if (!legacyDigests.has(existing)) {
          throw new Error("session history operation was already applied with a different transaction");
        }
        return { ...state, operations: { ...state.operations, [operationId]: digest } };
      }

      let items: AgentInputItem[];
      if (transaction.type === "append_items") {
        items = [...state.items, ...transaction.items];
      } else {
        const suffixStart = state.items.length - transaction.expectedSuffix.length;
        const actualSuffix = suffixStart < 0 ? [] : state.items.slice(suffixStart);
        if (suffixStart < 0 || !snapshotsEqual(actualSuffix, transaction.expectedSuffix)) {
          throw new Error("session history suffix no longer matches the transaction precondition");
        }
        items = [...state.items.slice(0, suffixStart), ...transaction.replacement];
      }
      return {
        ...state,
        items,
        operations: { ...state.operations, [operationId]: digest }
      };
    });
  }

  private async mutate(
    operation: (state: StoredSessionState) => Promise<StoredSessionState>
  ): Promise<void> {
    await withMutationLocks(this.client, [this.lockKey], async (lease) => {
      for (let attempt = 0; attempt < 8; attempt += 1) {
        lease.assertOwned();
        const snapshot = await this.readMutationState();
        const next = await operation(snapshot.state);
        if (await lease.compareAndSet(this.stateKey, snapshot.expected, encodeSnapshot(next))) return;
      }
      throw new Error("concurrent FerricStore OpenAI Agents session mutation did not converge");
    }, this.lockOptions);
  }

  private async readState(): Promise<StoredSessionState> {
    return (await this.readMutationState()).state;
  }

  private async readMutationState(): Promise<{ expected: Buffer | undefined; state: StoredSessionState }> {
    const expected = await readAtomicValue(this.client, this.stateKey, "OpenAI Agents atomic session state");
    const value = expected ?? await this.client.command("HGET", this.sessionKey, SESSION_STATE_FIELD);
    if (value == null) return { expected, state: this.emptyState() };
    const state = decodeSnapshot<StoredSessionState>(value, "OpenAI Agents session state");
    if (
      state == null ||
      typeof state !== "object" ||
      state.formatVersion !== SESSION_FORMAT_VERSION ||
      state.sessionId !== this.sessionId ||
      !Array.isArray(state.items) ||
      state.operations == null ||
      typeof state.operations !== "object" ||
      Array.isArray(state.operations) ||
      Object.values(state.operations).some((digest) => typeof digest !== "string")
    ) {
      throw new Error("unsupported or corrupt FerricStore OpenAI Agents session state");
    }
    return { expected, state };
  }

  private emptyState(): StoredSessionState {
    return {
      formatVersion: SESSION_FORMAT_VERSION,
      items: cloneSnapshot(this.initialItems),
      operations: {},
      sessionId: this.sessionId
    };
  }
}

function snapshotTransactionArgs(args: SessionHistoryTransactionArgs): {
  operationId: string;
  transaction: SessionHistoryTransaction;
} {
  if (args == null || typeof args !== "object") throw new TypeError("session history transaction is invalid");
  if (typeof args.operationId !== "string" || args.operationId.trim().length === 0) {
    throw new TypeError("session history transaction operationId must be a non-empty string");
  }
  const transaction = cloneSnapshot(args.transaction);
  if (transaction == null || typeof transaction !== "object") {
    throw new TypeError("session history transaction must be an object");
  }
  if (transaction.type === "append_items") {
    if (!Array.isArray(transaction.items)) throw new TypeError("session history append items are invalid");
    return {
      operationId: args.operationId,
      transaction: { type: "append_items", items: snapshotItems(transaction.items, "transaction items") }
    };
  }
  if (transaction.type === "replace_suffix") {
    if (!Array.isArray(transaction.expectedSuffix) || !Array.isArray(transaction.replacement)) {
      throw new TypeError("session history suffix transaction is invalid");
    }
    return {
      operationId: args.operationId,
      transaction: {
        type: "replace_suffix",
        expectedSuffix: snapshotItems(transaction.expectedSuffix, "transaction expectedSuffix"),
        replacement: snapshotItems(transaction.replacement, "transaction replacement")
      }
    };
  }
  throw new TypeError("unsupported session history transaction type");
}

function snapshotItems(items: AgentInputItem[], name: string): AgentInputItem[] {
  if (!Array.isArray(items)) throw new TypeError(`${name} must be an array`);
  return items.map((item) => snapshotItem(item, name));
}

function snapshotItem(item: AgentInputItem, name: string): AgentInputItem {
  if (item == null || typeof item !== "object" || Array.isArray(item)) {
    throw new TypeError(`${name} contains an invalid agent item`);
  }
  return cloneSnapshot(item);
}

export type {
  AgentInputItem,
  Session,
  SessionHistoryRewriteAwareSession,
  SessionHistoryTransactionAwareSession
} from "@openai/agents";
