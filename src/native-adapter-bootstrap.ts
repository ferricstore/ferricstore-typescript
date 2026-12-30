import net from "node:net";
import tls from "node:tls";
import { FerricStoreError } from "./errors.js";
import type { NativeAdapterOptions, NativeProtocolEvent } from "./adapter-types.js";
import {
  assertNativeAdapterOptions,
  DEFAULT_MAX_CHUNK_BYTES,
  DEFAULT_MAX_CHUNK_FRAMES,
  DEFAULT_MAX_PENDING_CONTROL_REQUESTS,
  DEFAULT_MAX_QUEUED_REQUESTS,
  DEFAULT_MAX_QUEUED_WRITE_BYTES,
  DEFAULT_MAX_RESPONSE_BYTES
} from "./native-adapter-config.js";
import { connect, nativeBootstrapAbortError, parseFerricUrl } from "./native-connection.js";
import { snapshotNativeAdapterOptions } from "./client-native-options.js";
import { DEFAULT_MAX_FRAME_BYTES } from "./protocol.js";
import { setConfiguredUsername } from "./client-runtime-meta.js";

export type NativeAdapterConstructorArguments = [
  socket: net.Socket | tls.TLSSocket,
  timeoutMs: number,
  protocolLanes: number,
  maxChunkBytes: number,
  maxChunkFrames: number,
  maxFrameBytes: number,
  maxResponseBytes: number,
  maxPendingControlRequests: number,
  maxQueuedRequests: number,
  heartbeatIntervalMs: number | undefined,
  onEvent: ((event: NativeProtocolEvent) => unknown) | undefined,
  maxQueuedWriteBytes: number
];

interface NativeAdapterBootstrapHandle<T> {
  readonly adapter: T;
  readonly auth: (username: string, password: string) => Promise<void>;
  readonly close: () => Promise<void>;
  readonly startHeartbeat: () => void;
  readonly startup: (clientName?: string, events?: readonly string[]) => Promise<boolean>;
  readonly subscribe: (events: readonly string[]) => Promise<void>;
}

export async function bootstrapNativeAdapter<T>(
  url: string,
  options: NativeAdapterOptions,
  create: (args: NativeAdapterConstructorArguments) => NativeAdapterBootstrapHandle<T>
): Promise<T> {
  assertNativeAdapterOptions(options);
  const nativeOptions = snapshotNativeAdapterOptions(options);
  const parsed = parseFerricUrl(url);
  const socket = await connect(parsed, nativeOptions);
  const handle = create([
    socket,
    nativeOptions.timeoutMs ?? 30_000,
    nativeOptions.protocolLanes ?? 8,
    nativeOptions.maxChunkBytes ?? DEFAULT_MAX_CHUNK_BYTES,
    nativeOptions.maxChunkFrames ?? DEFAULT_MAX_CHUNK_FRAMES,
    nativeOptions.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES,
    nativeOptions.maxResponseBytes ?? DEFAULT_MAX_RESPONSE_BYTES,
    nativeOptions.maxPendingControlRequests ?? DEFAULT_MAX_PENDING_CONTROL_REQUESTS,
    nativeOptions.maxQueuedRequests ?? DEFAULT_MAX_QUEUED_REQUESTS,
    nativeOptions.heartbeatIntervalMs,
    nativeOptions.onEvent,
    nativeOptions.maxQueuedWriteBytes ?? DEFAULT_MAX_QUEUED_WRITE_BYTES
  ]);
  const signal = nativeOptions.signal;
  const onAbort = (): void => {
    void handle.close().catch(() => undefined);
  };
  signal?.addEventListener("abort", onAbort, { once: true });
  try {
    if (signal?.aborted) throw nativeBootstrapAbortError(signal.reason);
    const password = nativeOptions.password ?? parsed.password;
    const signsIn = password != null && password !== "";
    const events = nativeOptions.events ?? [];
    // A server that wants a password refuses events before it has seen one.
    const authRequired = await handle.startup(nativeOptions.clientName, signsIn ? undefined : events);
    if (authRequired && !signsIn) {
      throw new FerricStoreError(
        "FerricStore server requires authentication but no password was provided"
      );
    }
    if (signsIn) {
      const resolvedUsername = nativeOptions.username ?? parsed.username ?? "default";
      await handle.auth(resolvedUsername, password);
      setConfiguredUsername(handle.adapter as object, resolvedUsername);
      if (events.length > 0) await handle.subscribe(events);
    } else if ((nativeOptions.username ?? parsed.username) != null) {
      setConfiguredUsername(handle.adapter as object, nativeOptions.username ?? parsed.username);
    }
    if (signal?.aborted) throw nativeBootstrapAbortError(signal.reason);
    handle.startHeartbeat();
    return handle.adapter;
  } catch (error) {
    await handle.close();
    if (signal?.aborted) throw nativeBootstrapAbortError(signal.reason);
    throw error;
  } finally {
    signal?.removeEventListener("abort", onAbort);
  }
}
