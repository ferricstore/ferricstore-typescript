import { Buffer } from "node:buffer";
import { FerricStoreError } from "./errors.js";
import type { CompactResponseOpcodes } from "./native-negotiation.js";
import nativeProtocol from "./native-protocol-manifest.json" with { type: "json" };

export const MAGIC = nativeProtocol.magic;
export const REQUEST_VERSION = nativeProtocol.requestVersion;
export const RESPONSE_VERSION = nativeProtocol.responseVersion;
export const HEADER_SIZE = nativeProtocol.headerSize;
export const DEFAULT_MAX_FRAME_BYTES = 16 * 1024 * 1024;

export const FLAG_CUSTOM_PAYLOAD = nativeProtocol.flagCustomPayload;
export const FLAG_COMPRESSED = nativeProtocol.flagCompressed;
export const FLAG_NO_REPLY = 0x10;
export const FLAG_MORE_CHUNKS = nativeProtocol.flagMoreChunks;

export const STATUS_OK = nativeProtocol.statusOk;
export const DEFAULT_MAX_VALUE_ITEMS = nativeProtocol.defaultMaxValueItems;
export const DEFAULT_MAX_VALUE_DEPTH = nativeProtocol.defaultMaxValueDepth;
export const MAX_FRAMES_PER_DECODE = nativeProtocol.maxFramesPerDecode;

export interface DecodeValueOptions {
  readonly allowDuplicateMapKeys?: boolean;
  readonly maxDepth?: number;
  readonly maxItems?: number;
}

export interface DecodeValueLimits {
  readonly allowDuplicateMapKeys: boolean;
  readonly maxDepth: number;
  readonly maxItems: number;
}

export interface DecodeValueBudget {
  remainingItems: number;
}

export interface EncodeValueBudget extends DecodeValueBudget {
  readonly maxBytes: number;
  remainingBytes: number;
}

export type EncodeValuePlan =
  | { readonly byteLength: 1; readonly tag: 0 | 1 | 2 }
  | { readonly byteLength: 9; readonly tag: 3; readonly value: bigint }
  | { readonly byteLength: 9; readonly tag: 8; readonly value: bigint }
  | { readonly byteLength: 9; readonly tag: 7; readonly value: number }
  | {
      readonly byteLength: number;
      readonly tag: 4;
      readonly value: string | Buffer | Uint8Array;
      readonly valueByteLength: number;
    }
  | { readonly byteLength: number; readonly items: readonly EncodeValuePlan[]; readonly tag: 5 }
  | { readonly byteLength: number; readonly entries: readonly EncodeMapEntryPlan[]; readonly tag: 6 };

export interface EncodeMapEntryPlan {
  readonly key: string;
  readonly keyByteLength: number;
  readonly value: EncodeValuePlan;
}

export class RequestFrameTooLargeError extends FerricStoreError {}

/**
 * The number of each command in the native protocol.
 *
 * You need it only to read a network trace or to write an executor of your own; the client's
 * methods choose the number for you. Commands without a number are sent as text inside
 * `COMMAND_EXEC`.
 *
 * @example Name the command in a trace
 * ```ts
 * const seen = 0x0203;
 * const [name] = Object.entries(COMMAND_OPCODES).find(([, opcode]) => opcode === seen) ?? [];
 * console.log(name); // "FLOW.CLAIM_DUE"
 * ```
 */
export const COMMAND_OPCODES = {
  /** Asks the server for its version and what it can do. */
  "HELLO": 0x0001,
  /** Signs in with a user name and a password. */
  "AUTH": 0x0002,
  /** Asks whether the server answers: `client.ping()`. */
  "PING": 0x0003,
  /** Gives this connection a name for the server's lists. */
  "CLIENT.SETNAME": 0x0004,
  /** Asks what the server knows about this connection. */
  "CLIENT.INFO": 0x0005,
  /** Asks which server of a cluster owns one key. */
  "ROUTE": 0x0006,
  /** Asks how the data is spread over a cluster. */
  "SHARDS": 0x0007,
  /** The server says how busy it is. */
  "BACKPRESSURE": 0x0008,
  /** Ends the connection in good order. */
  "QUIT": 0x0009,
  /** The server announces that it will close the connection, for example before a restart. */
  "GOAWAY": 0x000a,
  /** Asks which protocol options the server has. */
  "OPTIONS": 0x000b,
  /** Opens a connection and agrees on options and events. */
  "STARTUP": 0x000c,
  /** Allows the other side to send more. */
  "WINDOW_UPDATE": 0x000d,
  /** Carries many commands in one request: `client.pipeline()`. */
  "PIPELINE": 0x000e,
  /** Asks for the owners of many keys at once. */
  "ROUTE_BATCH": 0x000f,
  /** The server reports something nobody asked for now, such as a changed cluster. */
  "EVENT": 0x0010,
  /** Asks for such reports. */
  "SUBSCRIBE_EVENTS": 0x0011,
  /** Stops them. */
  "UNSUBSCRIBE_EVENTS": 0x0012,
  /** Carries any command as text, for those without a number of their own. */
  "COMMAND_EXEC": 0x0100,
  /** Reads a value: `client.kv.get()`. */
  "GET": 0x0101,
  /** Writes a value: `client.kv.set()`. */
  "SET": 0x0102,
  /** Removes keys: `client.kv.del()`. */
  "DEL": 0x0103,
  /** Reads several values: `client.kv.mget()`. */
  "MGET": 0x0104,
  /** Writes several values: `client.kv.mset()`. */
  "MSET": 0x0105,
  /** Changes a value only if it is still what you have read. */
  "CAS": 0x0106,
  /** Takes a lock that several programs share. */
  "LOCK": 0x0107,
  /** Gives a lock back. */
  "UNLOCK": 0x0108,
  /** Keeps a lock for longer. */
  "EXTEND": 0x0109,
  /** Counts an event against a limit: `client.rateLimitAdd()`. */
  "RATELIMIT.ADD": 0x010a,
  /** Reads a cached value or hands out the task to compute it: `client.fetchOrCompute()`. */
  "FETCH_OR_COMPUTE": 0x010b,
  /** Hands in the computed value: `client.fetchOrComputeResult()`. */
  "FETCH_OR_COMPUTE_RESULT": 0x010c,
  /** Reports that computing it failed: `client.fetchOrComputeError()`. */
  "FETCH_OR_COMPUTE_ERROR": 0x010d,
  /** Writes fields of a hash: `client.hash.hset()`. */
  "HSET": 0x0110,
  /** Reads one field of a hash: `client.hash.hget()`. */
  "HGET": 0x0111,
  /** Reads several fields of a hash: `client.hash.hmget()`. */
  "HMGET": 0x0112,
  /** Reads a whole hash: `client.hash.hgetall()`. */
  "HGETALL": 0x0113,
  /** Adds items at the front of a list: `client.lists.lpush()`. */
  "LPUSH": 0x0120,
  /** Adds items at the end of a list: `client.lists.rpush()`. */
  "RPUSH": 0x0121,
  /** Takes items from the front of a list: `client.lists.lpop()`. */
  "LPOP": 0x0122,
  /** Takes items from the end of a list: `client.lists.rpop()`. */
  "RPOP": 0x0123,
  /** Reads a part of a list: `client.lists.lrange()`. */
  "LRANGE": 0x0124,
  /** Adds members to a set. */
  "SADD": 0x0130,
  /** Removes members from a set. */
  "SREM": 0x0131,
  /** Reads all members of a set. */
  "SMEMBERS": 0x0132,
  /** Asks whether something is in a set. */
  "SISMEMBER": 0x0133,
  /** Adds members with a score to a sorted set. */
  "ZADD": 0x0140,
  /** Removes members from a sorted set. */
  "ZREM": 0x0141,
  /** Reads a part of a sorted set in order. */
  "ZRANGE": 0x0142,
  /** Reads one member's score. */
  "ZSCORE": 0x0143,
  /** Makes a Flow: `client.create()`. */
  "FLOW.CREATE": 0x0201,
  /** Reads a Flow: `client.get()`. */
  "FLOW.GET": 0x0202,
  /** Takes Flows that are due: `client.claimDue()`. */
  "FLOW.CLAIM_DUE": 0x0203,
  /** Finishes a Flow with success: `client.complete()`. */
  "FLOW.COMPLETE": 0x0204,
  /** Moves a Flow to another state: `client.transition()`. */
  "FLOW.TRANSITION": 0x0205,
  /** Reports a failed attempt: `client.retry()`. */
  "FLOW.RETRY": 0x0206,
  /** Ends a Flow without success: `client.fail()`. */
  "FLOW.FAIL": 0x0207,
  /** Calls a Flow off: `client.cancel()`. */
  "FLOW.CANCEL": 0x0208,
  /** Keeps a claimed Flow for longer: `client.extendLease()`. */
  "FLOW.EXTEND_LEASE": 0x0209,
  /** Reads a Flow's events: `client.history()`. */
  "FLOW.HISTORY": 0x020a,
  /** Stores a shared or a named value: `client.valuePut()`. */
  "FLOW.VALUE.PUT": 0x020b,
  /** Reads values by their references: `client.valueMGet()`. */
  "FLOW.VALUE.MGET": 0x020c,
  /** Tells a Flow that something happened: `client.signal()`. */
  "FLOW.SIGNAL": 0x020d,
  /** Makes many Flows: `client.createMany()`. */
  "FLOW.CREATE_MANY": 0x020f,
  /** Finishes many Flows: `client.completeMany()`. */
  "FLOW.COMPLETE_MANY": 0x0210,
  /** Moves many Flows: `client.transitionMany()`. */
  "FLOW.TRANSITION_MANY": 0x0211,
  /** Reports failed attempts of many Flows: `client.retryMany()`. */
  "FLOW.RETRY_MANY": 0x0212,
  /** Ends many Flows without success: `client.failMany()`. */
  "FLOW.FAIL_MANY": 0x0213,
  /** Calls many Flows off: `client.cancelMany()`. */
  "FLOW.CANCEL_MANY": 0x0214,
  /** Takes over Flows whose lease has run out: `client.reclaim()`. */
  "FLOW.RECLAIM": 0x0215,
  /** Puts a Flow back to an earlier event: `client.rewind()`. */
  "FLOW.REWIND": 0x0216,
  /** Counts the Flows of a type: `client.info()`. */
  "FLOW.INFO": 0x021c,
  /** Sets the rules of a type: `client.installPolicy()`. */
  "FLOW.POLICY.SET": 0x021e,
  /** Reads the rules of a type: `client.policyGet()`. */
  "FLOW.POLICY.GET": 0x021f,
  /** Starts Flows for a parent: `client.spawnChildren()`. */
  "FLOW.SPAWN_CHILDREN": 0x0220,
  /** Removes Flows whose time is over: `client.retentionCleanup()`. */
  "FLOW.RETENTION_CLEANUP": 0x0221,
  /** Goes to the next step and keeps the Flow: `client.advance()` and `client.step()`. */
  "FLOW.STEP_CONTINUE": 0x0222,
  /** Makes a Flow and claims it: `client.startAndClaim()`. */
  "FLOW.START_AND_CLAIM": 0x0223,
  /** Records finished Flows with their steps: `client.runStepsMany()`. */
  "FLOW.RUN_STEPS_MANY": 0x0224,
  /** Makes a schedule: `client.scheduleCreate()`. */
  "FLOW.SCHEDULE.CREATE": 0x0225,
  /** Reads a schedule: `client.scheduleGet()`. */
  "FLOW.SCHEDULE.GET": 0x0226,
  /** Ends a schedule: `client.scheduleDelete()`. */
  "FLOW.SCHEDULE.DELETE": 0x0227,
  /** Fires all schedules that are due: `client.scheduleFireDue()`. */
  "FLOW.SCHEDULE.FIRE_DUE": 0x0228,
  /** Lists schedules: `client.scheduleList()`. */
  "FLOW.SCHEDULE.LIST": 0x0229,
  /** Fires one schedule now: `client.scheduleFire()`. */
  "FLOW.SCHEDULE.FIRE": 0x022a,
  /** Stops a schedule for a while: `client.schedulePause()`. */
  "FLOW.SCHEDULE.PAUSE": 0x022b,
  /** Starts it again: `client.scheduleResume()`. */
  "FLOW.SCHEDULE.RESUME": 0x022c,
  /** Counts Flows in one state: `client.stats()`. */
  "FLOW.STATS": 0x022d,
  /** Lists attribute names: `client.attributes()`. */
  "FLOW.ATTRIBUTES": 0x022e,
  /** Lists the values of one attribute: `client.attributeValues()`. */
  "FLOW.ATTRIBUTE_VALUES": 0x022f,
  /** Finds or counts Flows with a query: `client.query()`. */
  "FLOW.QUERY": 0x0231,
  /** Notes what is about to be done outside: `client.effectReserve()`. */
  "FLOW.EFFECT.RESERVE": 0x0240,
  /** Notes that it was done: `client.effectConfirm()`. */
  "FLOW.EFFECT.CONFIRM": 0x0241,
  /** Notes that it was not done: `client.effectFail()`. */
  "FLOW.EFFECT.FAIL": 0x0242,
  /** Notes that it was taken back: `client.effectCompensate()`. */
  "FLOW.EFFECT.COMPENSATE": 0x0243,
  /** Reads one effect: `client.effectGet()`. */
  "FLOW.EFFECT.GET": 0x0244,
  /** Reads what a Flow did outside: `client.governanceLedger()`. */
  "FLOW.GOVERNANCE.LEDGER": 0x0245,
  /** Asks a person for a decision: `client.approvalRequest()`. */
  "FLOW.APPROVAL.REQUEST": 0x0246,
  /** Records a yes: `client.approvalApprove()`. */
  "FLOW.APPROVAL.APPROVE": 0x0247,
  /** Records a no: `client.approvalReject()`. */
  "FLOW.APPROVAL.REJECT": 0x0248,
  /** Reads one approval: `client.approvalGet()`. */
  "FLOW.APPROVAL.GET": 0x0249,
  /** Tells workers to leave a service alone: `client.circuitOpen()`. */
  "FLOW.CIRCUIT.OPEN": 0x024a,
  /** Tells them that it works again: `client.circuitClose()`. */
  "FLOW.CIRCUIT.CLOSE": 0x024b,
  /** Reads that switch: `client.circuitGet()`. */
  "FLOW.CIRCUIT.GET": 0x024c,
  /** Sets part of a budget aside: `client.budgetReserve()`. */
  "FLOW.BUDGET.RESERVE": 0x024d,
  /** Reads one budget: `client.budgetGet()`. */
  "FLOW.BUDGET.GET": 0x024e,
  /** Takes credits from a shared limit: `client.limitLease()`. */
  "FLOW.LIMIT.LEASE": 0x024f,
  /** Uses some of them: `client.limitSpend()`. */
  "FLOW.LIMIT.SPEND": 0x0250,
  /** Gives used ones back: `client.limitRelease()`. */
  "FLOW.LIMIT.RELEASE": 0x0251,
  /** Reads one limit: `client.limitGet()`. */
  "FLOW.LIMIT.GET": 0x0252,
  /** Lists approvals: `client.approvalList()`. */
  "FLOW.APPROVAL.LIST": 0x0253,
  /** Counts effects, approvals, budgets, limits and circuits: `client.governanceOverview()`. */
  "FLOW.GOVERNANCE.OVERVIEW": 0x0254,
  /** Lists budgets: `client.budgetList()`. */
  "FLOW.BUDGET.LIST": 0x0255,
  /** Lists limits: `client.limitList()`. */
  "FLOW.LIMIT.LIST": 0x0256,
  /** Notes what reserved work did cost: `client.budgetCommit()`. */
  "FLOW.BUDGET.COMMIT": 0x0257,
  /** Gives a reservation back: `client.budgetRelease()`. */
  "FLOW.BUDGET.RELEASE": 0x0258,
  /** Copies a Flow for an experiment: `client.fork()`. */
  "FLOW.FORK": 0x0259,
  /** Shows how an experiment is doing: `client.forkGet()`. */
  "FLOW.FORK.GET": 0x025a,
  /** Calls an experiment off: `client.forkCancel()`. */
  "FLOW.FORK.CANCEL": 0x025b,
  /** Hands a claimed Flow back undone: `client.release()`. */
  "FLOW.RELEASE": 0x0261,
  /** Hands many back: `client.releaseMany()`. */
  "FLOW.RELEASE_MANY": 0x0262,
  /** Announces a live worker in a pool and learns its preferred partitions: `client.workerHeartbeat()`. */
  "FLOW.WORKER_HEARTBEAT": 0x0263,
  /** Removes a stopping worker from its pool immediately: `client.workerLeave()`. */
  "FLOW.WORKER_LEAVE": 0x0264,
  /** Lists live workers in a pool: `client.listWorkers()`. */
  "FLOW.WORKERS": 0x0265,
  /** Reads S3 Flow archive totals, backlog and errors: `client.archiveStatus()`. */
  "FLOW.ARCHIVE.STATUS": 0x0266,
  /** Reads one archived Flow from S3: `client.archiveGet()`. */
  "FLOW.ARCHIVE.GET": 0x0267,
  /** Lists archived Flows of a type: `client.archiveList()`. */
  "FLOW.ARCHIVE.LIST": 0x0268,
  /** Brings an archived Flow back onto the node: `client.archiveRestore()`. */
  "FLOW.ARCHIVE.RESTORE": 0x0269,
  /** Permanently erases a Flow from the S3 archive: `client.archiveErase()`. */
  "FLOW.ARCHIVE.ERASE": 0x026a,
  /** Asks whether a cluster is well. */
  "CLUSTER.HEALTH": 0x0301,
  /** Reads a cluster's numbers. */
  "CLUSTER.STATS": 0x0302,
  /** Asks which slot a key belongs to. */
  "CLUSTER.KEYSLOT": 0x0303,
  /** Asks which server has which slots. */
  "CLUSTER.SLOTS": 0x0304,
  /** Reads the members of a cluster and their roles. */
  "CLUSTER.STATUS": 0x0305,
  /** Adds a server to a cluster. */
  "CLUSTER.JOIN": 0x0306,
  /** Takes a server out of its cluster. */
  "CLUSTER.LEAVE": 0x0307,
  /** Hands the lead to another server. */
  "CLUSTER.FAILOVER": 0x0308,
  /** Makes a server a voting member. */
  "CLUSTER.PROMOTE": 0x0309,
  /** Takes a server's vote away. */
  "CLUSTER.DEMOTE": 0x030a,
  /** Asks which role a server has. */
  "CLUSTER.ROLE": 0x030b,
  /** Reads what the server knows about a key: `client.keyInfo()`. */
  "FERRICSTORE.KEY_INFO": 0x030c,
  /** Reads or changes a server setting while it runs. */
  "FERRICSTORE.CONFIG": 0x030d,
  /** Shows which keys are used most. */
  "FERRICSTORE.HOTNESS": 0x030e,
  /** Reads the server's numbers for monitoring. */
  "FERRICSTORE.METRICS": 0x030f,
  /** Removes large values that nothing uses any more. */
  "FERRICSTORE.BLOBGC": 0x0310,
  /** Asks which new abilities all servers of a cluster have. */
  "CLUSTER.FEATURES": 0x0311,
  /** Switches new abilities on after all servers were upgraded. */
  "CLUSTER.FEATURES.RAISE": 0x0312
} as const;

export const OPCODES = {
  startup: COMMAND_OPCODES.STARTUP,
  auth: COMMAND_OPCODES.AUTH,
  ping: COMMAND_OPCODES.PING,
  clientSetName: COMMAND_OPCODES["CLIENT.SETNAME"],
  clientInfo: COMMAND_OPCODES["CLIENT.INFO"],
  route: COMMAND_OPCODES.ROUTE,
  routeBatch: COMMAND_OPCODES.ROUTE_BATCH,
  shards: COMMAND_OPCODES.SHARDS,
  backpressure: COMMAND_OPCODES.BACKPRESSURE,
  goaway: COMMAND_OPCODES.GOAWAY,
  event: COMMAND_OPCODES.EVENT,
  windowUpdate: COMMAND_OPCODES.WINDOW_UPDATE,
  subscribeEvents: COMMAND_OPCODES.SUBSCRIBE_EVENTS,
  unsubscribeEvents: COMMAND_OPCODES.UNSUBSCRIBE_EVENTS,
  options: COMMAND_OPCODES.OPTIONS,
  quit: COMMAND_OPCODES.QUIT,
  commandExec: COMMAND_OPCODES.COMMAND_EXEC,
  get: COMMAND_OPCODES.GET,
  set: COMMAND_OPCODES.SET,
  del: COMMAND_OPCODES.DEL,
  mget: COMMAND_OPCODES.MGET,
  mset: COMMAND_OPCODES.MSET,
  pipeline: COMMAND_OPCODES.PIPELINE,
  flowCreate: COMMAND_OPCODES["FLOW.CREATE"],
  flowGet: COMMAND_OPCODES["FLOW.GET"],
  flowClaimDue: COMMAND_OPCODES["FLOW.CLAIM_DUE"],
  flowComplete: COMMAND_OPCODES["FLOW.COMPLETE"],
  flowTransition: COMMAND_OPCODES["FLOW.TRANSITION"],
  flowRetry: COMMAND_OPCODES["FLOW.RETRY"],
  flowRelease: COMMAND_OPCODES["FLOW.RELEASE"],
  flowReleaseMany: COMMAND_OPCODES["FLOW.RELEASE_MANY"],
  flowWorkerHeartbeat: COMMAND_OPCODES["FLOW.WORKER_HEARTBEAT"],
  flowWorkerLeave: COMMAND_OPCODES["FLOW.WORKER_LEAVE"],
  flowWorkers: COMMAND_OPCODES["FLOW.WORKERS"],
  flowArchiveStatus: COMMAND_OPCODES["FLOW.ARCHIVE.STATUS"],
  flowArchiveGet: COMMAND_OPCODES["FLOW.ARCHIVE.GET"],
  flowArchiveList: COMMAND_OPCODES["FLOW.ARCHIVE.LIST"],
  flowArchiveRestore: COMMAND_OPCODES["FLOW.ARCHIVE.RESTORE"],
  flowArchiveErase: COMMAND_OPCODES["FLOW.ARCHIVE.ERASE"],
  flowFail: COMMAND_OPCODES["FLOW.FAIL"],
  flowValuePut: COMMAND_OPCODES["FLOW.VALUE.PUT"],
  flowValueMGet: COMMAND_OPCODES["FLOW.VALUE.MGET"],
  flowSignal: COMMAND_OPCODES["FLOW.SIGNAL"],
  flowCreateMany: COMMAND_OPCODES["FLOW.CREATE_MANY"],
  flowCompleteMany: COMMAND_OPCODES["FLOW.COMPLETE_MANY"],
  flowCompleteAndClaim: 0x025c,
  flowPushSubscribe: 0x025d,
  flowPushCredit: 0x025e,
  flowPushUnsubscribe: 0x025f,
  flowPushBatch: 0x0260,
  flowTransitionMany: COMMAND_OPCODES["FLOW.TRANSITION_MANY"],
  flowRetryMany: COMMAND_OPCODES["FLOW.RETRY_MANY"],
  flowFailMany: COMMAND_OPCODES["FLOW.FAIL_MANY"],
  flowReclaim: COMMAND_OPCODES["FLOW.RECLAIM"],
  flowPolicySet: COMMAND_OPCODES["FLOW.POLICY.SET"],
  flowPolicyGet: COMMAND_OPCODES["FLOW.POLICY.GET"],
  flowSpawnChildren: COMMAND_OPCODES["FLOW.SPAWN_CHILDREN"],
  flowStepContinue: COMMAND_OPCODES["FLOW.STEP_CONTINUE"],
  flowStartAndClaim: COMMAND_OPCODES["FLOW.START_AND_CLAIM"],
  flowRunStepsMany: COMMAND_OPCODES["FLOW.RUN_STEPS_MANY"],
  flowQuery: COMMAND_OPCODES["FLOW.QUERY"]
} as const;

export const COMPACT_FLOW_CLAIM_JOBS = 0x80;
export const COMPACT_OK_LIST = 0x81;
export const COMPACT_KV_GET = 0x82;
export const COMPACT_KV_MGET = 0x83;
export const COMPACT_FLOW_RECORD = 0x84;
export const COMPACT_FLOW_RECORD_LIST = 0x85;
export const COMPACT_BINARY_LIST_LIST = 0x86;
export const COMPACT_BINARY_MAP_LIST = 0x87;
export const COMPACT_INTEGER_LIST = 0x88;
export const COMPACT_KV_MGET_FIXED = 0x89;
export const COMPACT_FLOW_COMPLETE_AND_CLAIM = 0x8a;
export const COMPACT_FLOW_PUSH_BATCH = 0x8b;
export const COMPACT_FLOW_CREATE_MANY_REQUEST = 0x90;
export const COMPACT_FLOW_CLAIM_DUE_REQUEST = 0x91;
/** Set in a compact claim's partition mode: a window and the preferred partitions follow. */
export const COMPACT_CLAIM_PREFERENCE = 0x80;
/** Set in a compact claim's partition mode: a window and the preferred states follow (ADR-066). */
export const COMPACT_CLAIM_STATE_PREFERENCE = 0x40;
export const COMPACT_FLOW_COMPLETE_MANY_REQUEST = 0x92;
export const COMPACT_FLOW_COMPLETE_MANY_OK_REQUEST = 0x93;
export const COMPACT_PIPELINE_REQUEST = 0x94;
export const COMPACT_PIPELINE_RESPONSE = 0x95;
export const COMPACT_FLOW_CREATE_MANY_PARTITION_REQUEST = 0x96;
export const COMPACT_FLOW_RETRY_MANY_REQUEST = 0x97;
export const COMPACT_FLOW_RETRY_MANY_OK_REQUEST = 0x98;
export const COMPACT_FLOW_CANCEL_MANY_REQUEST = 0x99;
export const COMPACT_FLOW_CANCEL_MANY_OK_REQUEST = 0x9a;
export const COMPACT_FLOW_TRANSITION_MANY_REQUEST = 0x9b;
export const COMPACT_FLOW_TRANSITION_MANY_OK_REQUEST = 0x9c;
export const COMPACT_FLOW_VALUE_MGET_REQUEST = 0x9d;
export const COMPACT_FLOW_CREATE_MANY_MIXED_REQUEST = 0x9e;
export const COMPACT_FLOW_COMPLETE_AND_CLAIM_REQUEST = 0x9f;
export const COMPACT_FLOW_QUERY_RESULT = 0xa0;
export const COMPACT_FLOW_PUSH_SUBSCRIBE_REQUEST = 0xa1;
export const COMPACT_FLOW_PUSH_CREDIT_REQUEST = 0xa2;
export const COMPACT_FLOW_PUSH_UNSUBSCRIBE_REQUEST = 0xa3;
export const COMPACT_PIPELINE_DECODED = Symbol("ferricstore.compactPipelineDecoded");
export const NULL_U32 = 0xffff_ffff;
export const MIN_I64 = -9_223_372_036_854_775_808n;
export const MAX_I64 = 9_223_372_036_854_775_807n;
export const MAX_U64 = 18_446_744_073_709_551_615n;
export const MAX_SAFE_INTEGER_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);
export const MIN_SAFE_INTEGER_BIGINT = BigInt(Number.MIN_SAFE_INTEGER);

export const FLOW_RECORD_FIELD_KEYS = [
  "",
  "id",
  "type",
  "state",
  "version",
  "priority",
  "partition_key",
  "payload_ref",
  "result_ref",
  "error_ref",
  "payload",
  "result",
  "error",
  "created_at_ms",
  "updated_at_ms",
  "next_run_at_ms",
  "lease_deadline_ms",
  "lease_owner",
  "lease_token",
  "fencing_token",
  "attempts",
  "history_max_events",
  "history_hot_max_events",
  "child_groups",
  "parent_flow_id",
  "parent_partition_key",
  "root_flow_id",
  "correlation_id",
  "terminal_retention_until_ms",
  "ttl_ms",
  "retention_ttl_ms",
  "run_state",
  "value_refs",
  "values",
  "payload_omitted",
  "payload_size",
  "result_omitted",
  "result_size",
  "error_omitted",
  "error_size",
  "max_attempts",
  "attributes"
] as const;

/**
 * One request of the native protocol: its number, its data and where it goes.
 *
 * You meet it only when you write an executor of your own.
 *
 * @example What an executor receives for a ping
 * ```ts
 * const ping: ProtocolCommand = { opcode: COMMAND_OPCODES.PING, payload: {} };
 * ```
 */
export interface ProtocolCommand {
  /** The command's number. See {@link COMMAND_OPCODES}. */
  readonly opcode: number;
  /** The command's data. A map is encoded by the SDK, bytes are sent as they are. */
  readonly payload: unknown;
  /** Bits that say how the payload is written. None by default. */
  readonly flags?: number;
  /** The lane on the connection. Requests of one lane are answered in order; 0 by default. */
  readonly laneId?: number;
  /** @internal Correlated compact claim shape used to decode a direct response without guessing. */
  readonly compactClaimMode?: CompactClaimMode;
  /** @internal Exact top-level item count expected from a compact collection response. */
  readonly compactResponseItems?: number;
  /** @internal Correlated compact claim shapes for native pipeline response items. */
  readonly pipelineClaimModes?: readonly (CompactClaimMode | undefined)[];
  /** @internal Parsed routing metadata retained when a command uses COMMAND_EXEC. */
  readonly routing?: ProtocolRoutingHints;
  /** @internal Server-side blocking duration used to derive a safe response timeout. */
  readonly serverBlockMs?: number;
  /** @internal Minimum request timeout in ms (e.g., 60,000 ms for `FLOW.ARCHIVE.ERASE`). */
  readonly minTimeoutMs?: number;
  /** @internal Explicit per-command request timeout override in ms. */
  readonly timeoutOverrideMs?: number;
}

export type CompactClaimMode = "base" | "attrs" | "state" | "stateAttrs";

export interface ResponseDecodeHints {
  readonly compactClaimMode?: CompactClaimMode;
  readonly compactResponseItems?: number;
  readonly compactResponseOpcodes?: CompactResponseOpcodes;
  readonly pipelineClaimModes?: readonly (CompactClaimMode | undefined)[];
}

export interface ProtocolRoutingHints {
  readonly flowPartitionKey?: unknown;
  readonly flowPartitionKeys?: readonly unknown[];
}

export interface ResponseFrame {
  readonly flags: number;
  readonly laneId: number;
  readonly opcode: number;
  readonly requestId: bigint;
  readonly bodyLength: number;
  readonly body: Buffer;
}
