import { randomUUID } from "node:crypto";
import {
  type FerricStoreClient,
  type FlowPolicyOptions,
  type FlowStatePolicyLike,
  type RunStepsItem,
  type RunStepsManyOptions,
  type StartAndClaimOptions
} from "./client.js";
import {
  type FlowRecord,
  type MaxActiveMs,
  type StateMeta,
  type ValueConfig,
  type WorkerConfig
} from "./types.js";
import { setOwnValue, type CommandArgument } from "./internal.js";
import { createWorkflowStateRegistration } from "./workflow-registration.js";
import { snapshotFlowClientOptions } from "./flow-client-options.js";
export { WorkflowContext } from "./workflow-context.js";
export { WorkflowFlowCommands } from "./workflow-flow-commands.js";
import { WorkflowWorker } from "./workflow-worker.js";
export { WorkflowWorker } from "./workflow-worker.js";
import type {
  StateOptions,
  StateRegistration,
  WorkflowHandler,
  WorkflowOptions
} from "./workflow-types.js";

export type {
  StateOptions,
  StateRegistration,
  WorkflowHandler,
  WorkflowOptions,
  WorkflowWorkerResult
} from "./workflow-types.js";

export class WorkflowClient {
  readonly flow: FerricStoreClient;

  constructor(flow: FerricStoreClient) {
    this.flow = flow;
  }

  workflow(options: WorkflowOptions): Workflow {
    return new Workflow(this.flow, options);
  }
}

export class Workflow {
  readonly client: FerricStoreClient;
  readonly type: string;
  readonly initialState: string;
  readonly valueConfig: ValueConfig & { localCache: boolean };
  readonly defaultWorker: string;
  private readonly states = new Map<string, StateRegistration>();

  constructor(client: FerricStoreClient, options: WorkflowOptions) {
    const captured = snapshotFlowClientOptions(options, "Workflow");
    this.client = client;
    this.type = captured.type;
    this.initialState = captured.initialState ?? "queued";
    this.valueConfig = {
      localCache: captured.valueConfig?.localCache ?? false,
      valueMaxBytes: captured.valueConfig?.valueMaxBytes
    };
    this.defaultWorker = captured.worker ?? `${this.type}-${randomUUID()}`;
  }

  state(name: string, handler: WorkflowHandler, options: StateOptions = {}): this {
    this.states.set(name, createWorkflowStateRegistration(
      name,
      handler,
      options,
      this.valueConfig.valueMaxBytes
    ));
    return this;
  }

  async start(id: string, options: {
    attributes?: Record<string, CommandArgument>;
    payload?: unknown;
    state?: string;
    partitionKey?: string;
    parentFlowId?: string;
    rootFlowId?: string;
    correlationId?: string;
    runAtMs?: number;
    nowMs?: number;
    priority?: number;
    idempotent?: boolean;
    retentionTtlMs?: number;
    maxActiveMs?: MaxActiveMs;
    values?: Record<string, unknown>;
    valueRefs?: Record<string, string>;
    stateMeta?: StateMeta;
    returnRecord?: boolean;
  } = {}): Promise<FlowRecord | Buffer | unknown> {
    return await this.client.create(id, {
      ...options,
      state: options.state ?? this.initialState,
      type: this.type
    });
  }

  async startAndClaim(
    id: string,
    options: Omit<StartAndClaimOptions, "type" | "initialState"> & { initialState?: string }
  ): Promise<FlowRecord> {
    return await this.client.startAndClaim(id, {
      ...options,
      initialState: options.initialState ?? this.initialState,
      type: this.type
    });
  }

  async runStepsMany(
    items: readonly (string | RunStepsItem)[],
    options: Omit<RunStepsManyOptions, "type">
  ): Promise<unknown> {
    return await this.client.runStepsMany(items, { ...options, type: this.type });
  }

  async startMany(items: {
    id: string;
    payload?: unknown;
    partitionKey?: string;
    attributes?: Record<string, CommandArgument>;
    values?: Record<string, unknown>;
    valueRefs?: Record<string, string>;
    stateMeta?: StateMeta;
  }[], options: {
    attributes?: Record<string, CommandArgument>;
    state?: string;
    partitionKey?: string;
    runAtMs?: number;
    nowMs?: number;
    priority?: number;
    idempotent?: boolean;
    independent?: boolean;
    retentionTtlMs?: number;
    maxActiveMs?: MaxActiveMs;
    values?: Record<string, unknown>;
    valueRefs?: Record<string, string>;
    stateMeta?: StateMeta;
  } = {}): Promise<unknown[] | unknown> {
    return await this.client.createMany(options.partitionKey, items, {
      ...options,
      state: options.state ?? this.initialState,
      type: this.type
    });
  }

  async signal(id: string, options: Parameters<FerricStoreClient["signal"]>[1]): Promise<unknown> {
    return await this.client.signal(id, options);
  }

  async get(id: string, options: Parameters<FerricStoreClient["get"]>[1] = {}): Promise<FlowRecord | undefined> {
    return await this.client.get(id, options);
  }

  async history(id: string, options: Parameters<FerricStoreClient["history"]>[1] = {}): Promise<unknown[]> {
    return await this.client.history(id, options);
  }

  worker(options: WorkerConfig & { states?: string[] } = {}): WorkflowWorker {
    return new WorkflowWorker(this, options);
  }

  async installPolicy(options: Omit<FlowPolicyOptions, "mode" | "state" | "states"> = {}) {
    const states: Record<string, FlowStatePolicyLike> = {};
    for (const registration of this.states.values()) {
      if (registration.mode != null || registration.retryPolicy != null) {
        setOwnValue(states, registration.name, {
          ...(registration.mode == null ? {} : { mode: registration.mode }),
          ...(registration.retryPolicy == null ? {} : { retry: { ...registration.retryPolicy } })
        });
      }
    }
    return await this.client.installPolicy(this.type, {
      ...options,
      replace: Object.hasOwn(options, "replace") ? options.replace ?? true : true,
      states
    });
  }

  stateNames(): string[] {
    return [...this.states.keys()];
  }

  stateRegistration(name: string): StateRegistration | undefined {
    return this.states.get(name);
  }
}
