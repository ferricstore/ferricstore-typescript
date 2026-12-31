export {
  NativeAdapter,
  HTTPAdapter,
  type CommandExecutor,
  type ExecutePipelineOptions,
  type NativeAdapterOptions,
  type NativeClientOptions,
  type NativeProtocolEvent,
  type HTTPAdapterOptions,
  type ReconnectOptions,
  type TopologyNativeAdapterOptions
} from "./adapters.js";
export {
  FlowPushSubscription,
  type FlowPushPreferenceUpdate,
  type FlowPushTransport,
  type OpenFlowPushOptions
} from "./native-push-subscription.js";
export type { PreferredPartitions, PreferredStates } from "./claim-preference.js";
export { httpCommandDisposition, type HTTPCommandDisposition } from "./http-command-policy.js";
export {
  ReconnectingExecutor,
  isReconnectableClosedConnectionError
} from "./reconnecting-executor.js";
export {
  RoutingTopology,
  TopologyNativeAdapterPool,
  type EndpointPolicy,
  type RoutingEndpoint,
  type RoutingRoute
} from "./topology.js";
export {
  ClaimHydrationError,
  FerricStoreClient,
  FlowBatchError,
  type AdminListOptions,
  type AdvanceOptions,
  type ApprovalListOptions,
  type ApprovalRequestOptions,
  type AttributeQueryOptions,
  type AutoBatchOptions,
  type BudgetCommitOptions,
  type BudgetReserveOptions,
  type CancelOptions,
  type CircuitOpenOptions,
  type ClaimHydrationItem,
  type ClaimDueOptions,
  type CompleteJobsAndClaimJobsResult,
  type CompleteManyOptions,
  type CompleteOptions,
  type CreateManyOptions,
  type CreateOptions,
  type EffectCompensateOptions,
  type EffectConfirmOptions,
  type EffectFailOptions,
  type EffectReserveOptions,
  type EffectStatusOptions,
  type ExtendLeaseOptions,
  type FailOptions,
  type FerricStoreClientFromUrlOptions,
  type FerricStoreClientOptions,
  type FlowAdminRecord,
  type FlowBatchCompletedItem,
  type FlowStatsOptions,
  type FlowPolicyOptions,
  type FlowStateMode,
  type FlowStatePolicy,
  type FlowStatePolicyLike,
  type HistoryOptions,
  type GovernanceLedgerOptions,
  type InvocationCreateOptions,
  type LimitAmountOptions,
  type LimitLeaseOptions,
  type LimitListOptions,
  type LimitReleaseOptions,
  type LeaseMutationOptions,
  type ManagementPairs,
  type MutateOptions,
  type ReadOptions,
  type ReclaimOptions,
  type RequestContext,
  type RequestContextOptions,
  type ReleaseManyOptions,
  type ReleaseOptions,
  type RetryOptions,
  type RunStepsItem,
  type RunStepsManyOptions,
  type ScheduleFireDueOptions,
  type ScheduleFireDueResult,
  type ScheduleFireOptions,
  type ScheduleFireResult,
  type ScheduleListOptions,
  type ScheduleOptions,
  type ScheduleRecord,
  type ScheduleCatchupPolicy,
  type ScheduleKind,
  type ScheduleOverlapPolicy,
  type ScheduleState,
  type SearchOptions,
  type SearchStateMeta,
  type StartAndClaimOptions,
  type StepOptions,
  type StepResult,
  type StepContinueOptions,
  type TransitionOptions
} from "./client.js";
export type {
  ListWorkersOptions,
  LiveWorkerInfo,
  WorkerHeartbeatOptions,
  WorkerHeartbeatResult,
  WorkerLeaveOptions,
  WorkerPoolList,
  WorkerPoolOptions
} from "./worker-heartbeat.js";
export type {
  ArchiveClassStatus,
  ArchiveEraseNodeState,
  ArchiveEraseOptions,
  ArchiveEraseResult,
  ArchiveFlowMetadata,
  ArchiveGetOptions,
  ArchiveListOptions,
  ArchiveListPage,
  ArchiveRestoreOptions,
  ArchiveStatus,
  ArchiveStatusOptions,
  ArchiveUnreadablePack,
  ArchivedFlowRecord,
  ArchivedFlowSummary
} from "./flow-archive.js";
export { JsonCodec, RawCodec, type Codec } from "./codecs.js";
export { EmbeddedNode, embeddedBinaryPath, type EmbeddedNodeOptions } from "./embedded-node.js";
export type { EmbeddedClientOptions } from "./client-embedded.js";
export {
  FlowQueryError,
  formatFlowQueryErrorMessage,
  type FlowExplainCapabilities,
  type FlowExplainResult,
  type FlowQueryCountResult,
  type FlowQueryErrorFormatOptions,
  type FlowQueryErrorPosition,
  type FlowQueryIndex,
  type FlowQueryIndexBuild,
  type FlowQueryIndexCoverage,
  type FlowQueryIndexField,
  type FlowQueryIndexFormat,
  type FlowQueryInteger,
  type FlowQueryIndexProgress,
  type FlowQueryIndexRegistry,
  type FlowQueryIndexRetirement,
  type FlowQueryIndexServices,
  type FlowQueryIndexServiceState,
  type FlowQueryIndexStatistics,
  type FlowQueryIndexStatus,
  type FlowQueryIndexValidation,
  type FlowQueryPage,
  type FlowQueryParameter,
  type FlowQueryParameters,
  type FlowQueryQuality,
  type FlowQueryRecord,
  type FlowQueryRecordsResult,
  type FlowQueryResult,
  type FlowQueryUsage
} from "./flow-query-types.js";
export {
  FlowProjection,
  projectFlowQuery,
  type FlowEventProjectionField,
  type FlowProjectionField,
  type FlowProjectionShape,
  type FlowRunProjectionField
} from "./flow-query-projection.js";
export {
  MAX_FLOW_POLICY_GENERATION,
  type FlowPolicyBackoffKind,
  type FlowPolicyBackoffSnapshot,
  type FlowPolicyRetrySnapshot,
  type FlowPolicyRetentionSnapshot,
  type FlowPolicySnapshot,
  type FlowPolicyStateSnapshot
} from "./flow-policy.js";
export {
  ArchiveError,
  ConnectionClosedError,
  FerricStoreError,
  HTTPTransportError,
  FlowAlreadyExistsError,
  FlowNotFoundError,
  FlowWrongStateError,
  GovernanceError,
  InvalidCommandError,
  LockHeldError,
  LockNotOwnedError,
  OverloadedError,
  RequestNotSentError,
  RequestTimeoutError,
  RerouteError,
  StaleLeaseError,
  StalePolicyGenerationError,
  classifyServerError,
  mapException
} from "./errors.js";
export type { ArchiveErrorReason, GovernanceReason, RequestDisposition } from "./errors.js";
/** @deprecated Use RequestDisposition; retained for source compatibility. */
export type ConnectionRequestDisposition = import("./errors.js").RequestDisposition;
export {
  complete,
  fail,
  isAlreadyAppliedOutcome,
  isOutcome,
  isWaitForChildrenOutcome,
  release,
  retry,
  transition,
  waitForChildren,
  type AlreadyAppliedOutcome,
  type AppliedStepOutcome,
  type ReplayedStepResult,
  type WorkflowStepResult,
  type CompleteOutcome,
  type FailOutcome,
  type NamedValueMutation,
  type Outcome,
  type ReleaseOutcome,
  type RetryOutcome,
  type TransitionOutcome,
  type WaitForChildrenOutcome
} from "./outcomes.js";
export type { ChildGroupResults, ChildResult, ChildStatus } from "./flow-child-results.js";
export type { Command, CommandArgument } from "./internal.js";
// eslint-disable-next-line @typescript-eslint/no-deprecated -- it stays until 1.0
export { LeaseRenewalError } from "./worker-lease-guard.js";
export type { WorkerDrainOptions, WorkerDrainResult } from "./worker-drain.js";
export { COMMAND_OPCODES } from "./protocol.js";
export type {
  FlowForkArm,
  FlowForkCancelResult,
  FlowForkGroup,
  FlowForkOptions,
  FlowForkResult,
  FlowForkRun
} from "./flow-fork.js";
export type { ProtocolCommand } from "./protocol.js";
export {
  BloomFilterStore,
  CountMinSketchStore,
  CuckooFilterStore,
  TDigestStore,
  TopKStore,
  type CountMinMergeOptions,
  type TDigestCreateOptions,
  type TDigestMergeOptions,
  type TopKReserveOptions
} from "./modules.js";
export {
  Queue,
  QueueClient,
  QueueCompletionError,
  QueueWorker,
  type QueueBatchHandler,
  type QueueHandler,
  type QueueJob,
  type QueueOptions,
  type QueueWorkerResult
} from "./queue.js";
export {
  BitmapStore,
  GeoStore,
  HashStore,
  HyperLogLogStore,
  KeyValueStore,
  ListStore,
  SetStore,
  SortedSetStore,
  StreamStore,
  type CollectionScanOptions,
  type ExpiryCondition,
  type GeoAddOptions,
  type GeoMember,
  type GetExOptions,
  type HashScanResult,
  type IntegerReply,
  type RangeLimit,
  type ScanOptions,
  type SetScanResult,
  type SetOptions,
  type SortedSetScanResult,
  type StoreCommandClient,
  type XReadStream,
  type ZAddMember,
  type ZAddOptions
} from "./store.js";
export {
  Workflow,
  WorkflowClient,
  WorkflowContext,
  WorkflowFlowCommands,
  WorkflowWorker,
  type StateOptions,
  type StateRegistration,
  type WorkflowHandler,
  type WorkflowOptions,
  type WorkflowWorkerResult
} from "./workflow.js";
export type {
  BackoffKind,
  BackpressurePolicy,
  ChildSpec,
  ClaimedItem,
  CreateItem,
  ExceptionPolicy,
  FencingToken,
  FencedItem,
  FetchOrComputeComputeResult,
  FetchOrComputeFencedResult,
  FetchOrComputeHitResult,
  FetchOrComputeResult,
  FlowRecord,
  FlowMaxActiveFailure,
  KeyInfo,
  MaxActiveMs,
  RateLimitResult,
  RetryPolicy,
  StateMeta,
  StateMetaValue,
  ValueConfig,
  WorkerConfig,
  WorkerProfile,
  WorkerRefillStrategy
} from "./types.js";
export {
  TemporaryLogin,
  type IssueTemporaryLoginOptions,
  type IssuedTemporaryLogin,
  type ListTemporaryLoginsOptions,
  type LoginExpiringEvent,
  type RevokeTemporaryLoginsOptions,
  type TemporaryLoginJSON,
  type TemporaryLoginRenewal
} from "./temporary-logins.js";
export {
  FERRICSTORE_MINIMUM_SERVER_VERSION,
  FERRICSTORE_NATIVE_PROTOCOL_VERSION,
  FERRICSTORE_SDK_VERSION
} from "./version.js";
