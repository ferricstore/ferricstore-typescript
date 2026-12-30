import { Buffer } from "node:buffer";
import { field, integer } from "./internal.js";
import { parseFerricUrl } from "./native-connection.js";
import type { HTTPAdapterOptions } from "./http-options.js";
import type { NativeClientOptions } from "./adapter-types.js";
import type { ClaimedItem, FlowRecord } from "./types.js";

/** @internal Monotonic-anchored server clock calibration sample. */
export interface ServerClockSample {
  readonly serverNowMs: number;
  readonly monoMs: number;
  /** Conservative uncertainty margin subtracted from remaining time (e.g., 1000ms for HTTP Date). */
  readonly marginMs: number;
  readonly source: "server_field" | "flow_lease" | "http_date" | "startup";
}

type ServerClockListener = (sample: ServerClockSample) => void;

interface RuntimeMeta {
  username?: string;
  closeSignal?: AbortSignal;
  clockSample?: ServerClockSample;
  readonly listeners: Set<ServerClockListener>;
  readonly children: Set<WeakRef<object>>;
  readonly parents: Set<WeakRef<object>>;
}

const metaByTarget = new WeakMap<object, RuntimeMeta>();

function ensureMeta(target: object): RuntimeMeta {
  let meta = metaByTarget.get(target);
  if (meta == null) {
    meta = {
      children: new Set(),
      listeners: new Set(),
      parents: new Set()
    };
    metaByTarget.set(target, meta);
  }
  return meta;
}

/** @internal Record the configured authentication username on a client or executor. */
export function setConfiguredUsername(target: object, username: string | undefined): void {
  if (username == null) return;
  ensureMeta(target).username = username;
}

/** @internal Read the configured username attached to a client or its underlying executor chain. */
export function getConfiguredUsername(target: object, seen = new Set<object>()): string | undefined {
  if (seen.has(target)) return undefined;
  seen.add(target);
  const meta = metaByTarget.get(target);
  if (meta == null) return undefined;
  if (meta.username != null) return meta.username;
  for (const ref of meta.children) {
    const child = ref.deref();
    if (child == null) {
      meta.children.delete(ref);
      continue;
    }
    const found = getConfiguredUsername(child, seen);
    if (found != null) return found;
  }
  return undefined;
}

/** @internal Link a wrapper (such as FerricStoreClient or ReconnectingExecutor) to an inner executor. */
export function linkRuntimeMeta(parent: object, child: object): void {
  if (parent === child) return;
  const parentMeta = ensureMeta(parent);
  const childMeta = ensureMeta(child);
  parentMeta.children.add(new WeakRef(child));
  childMeta.parents.add(new WeakRef(parent));
  if (childMeta.clockSample != null) {
    applyClockSample(parent, childMeta.clockSample, new Set());
  }
}

/** @internal Register a client's close AbortSignal so background keepers stop immediately on close(). */
export function setClientCloseSignal(target: object, signal: AbortSignal): void {
  ensureMeta(target).closeSignal = signal;
}

/** @internal Read the close AbortSignal registered on a client, if any. */
export function getClientCloseSignal(target: object): AbortSignal | undefined {
  return metaByTarget.get(target)?.closeSignal;
}

/** @internal Record a calibrated server clock sample and notify subscribed keepers up the wrapper chain. */
export function recordServerClockSample(target: object, sample: ServerClockSample): void {
  applyClockSample(target, sample, new Set());
}

function applyClockSample(target: object, sample: ServerClockSample, seen: Set<object>): void {
  if (seen.has(target)) return;
  seen.add(target);
  const meta = ensureMeta(target);
  const current = meta.clockSample;
  // Never degrade an existing ms-accurate calibration with a coarser HTTP Date sample.
  if (current == null || sample.marginMs <= current.marginMs) {
    meta.clockSample = sample;
    for (const listener of meta.listeners) {
      try {
        listener(sample);
      } catch {
        // Clock listeners are advisory.
      }
    }
  }
  for (const ref of meta.parents) {
    const parent = ref.deref();
    if (parent == null) {
      meta.parents.delete(ref);
      continue;
    }
    applyClockSample(parent, sample, seen);
  }
}

/** @internal Read the best available calibrated server clock sample for a client or executor. */
export function getServerClockSample(target: object, seen = new Set<object>()): ServerClockSample | undefined {
  if (seen.has(target)) return undefined;
  seen.add(target);
  const meta = metaByTarget.get(target);
  if (meta == null) return undefined;
  let best = meta.clockSample;
  for (const ref of meta.children) {
    const child = ref.deref();
    if (child == null) {
      meta.children.delete(ref);
      continue;
    }
    const candidate = getServerClockSample(child, seen);
    if (candidate != null && (best == null || candidate.marginMs < best.marginMs || (candidate.marginMs === best.marginMs && candidate.monoMs > best.monoMs))) {
      best = candidate;
    }
  }
  return best;
}

/** @internal Subscribe to live server clock calibrations (HTTP Date, Flow claims, STARTUP). */
export function subscribeServerClock(target: object, listener: ServerClockListener): () => void {
  const meta = ensureMeta(target);
  meta.listeners.add(listener);
  return () => {
    meta.listeners.delete(listener);
  };
}

/** @internal Calibrate from an HTTP `Date` response header with a 1000ms conservative margin. */
export function recordHttpDateHeader(target: object, dateHeader: string | undefined): void {
  if (dateHeader == null || dateHeader === "") return;
  const parsed = Date.parse(dateHeader);
  if (!Number.isFinite(parsed)) return;
  recordServerClockSample(target, {
    marginMs: 1_000,
    monoMs: performance.now(),
    serverNowMs: parsed,
    source: "http_date"
  });
}

/** @internal Calibrate from an optional server timestamp in a native STARTUP response. */
export function recordStartupServerClock(target: object, startupResponse: unknown): void {
  const candidates = [
    field(startupResponse, "server_now_ms"),
    field(field(startupResponse, "server"), "now_ms"),
    field(field(startupResponse, "server"), "server_now_ms")
  ];
  for (const candidate of candidates) {
    if (candidate == null || candidate === "") continue;
    try {
      const serverNowMs = integer(candidate);
      if (serverNowMs > 0) {
        recordServerClockSample(target, {
          marginMs: 0,
          monoMs: performance.now(),
          serverNowMs,
          source: "startup"
        });
        return;
      }
    } catch {
      // Ignore malformed optional startup clock fields.
    }
  }
}

/** @internal Calibrate server clock from claimed Flow lease deadlines when no synthetic nowMs was sent. */
export function calibrateServerClockFromClaims(
  target: object,
  items: readonly (FlowRecord | ClaimedItem)[],
  leaseMs: number | undefined,
  explicitNowMs: number | undefined
): void {
  if (explicitNowMs != null || items.length === 0) return;
  const effectiveLeaseMs = leaseMs ?? 30_000;
  if (!Number.isFinite(effectiveLeaseMs) || effectiveLeaseMs <= 0) return;
  for (const item of items) {
    if (item.leaseExpiresAtMs != null && Number.isSafeInteger(item.leaseExpiresAtMs) && item.leaseExpiresAtMs > 0) {
      recordServerClockSample(target, {
        marginMs: 0,
        monoMs: performance.now(),
        serverNowMs: item.leaseExpiresAtMs - effectiveLeaseMs,
        source: "flow_lease"
      });
      return;
    }
  }
}

/** @internal Resolve configured username for an HTTPAdapter from options or Basic auth header. */
export function resolveHttpUsername(options: HTTPAdapterOptions): string | undefined {
  if (options.username != null && options.username.length > 0) return options.username;
  if (options.password != null) return "default";
  const auth = options.headers == null
    ? undefined
    : Object.entries(options.headers).find(([key]) => key.toLowerCase() === "authorization")?.[1];
  if (auth?.toLowerCase().startsWith("basic ")) {
    try {
      const decoded = Buffer.from(auth.slice(6).trim(), "base64").toString("utf8");
      const colon = decoded.indexOf(":");
      if (colon > 0) return decoded.slice(0, colon);
    } catch {
      // Ignore malformed custom authorization headers.
    }
  }
  return undefined;
}

/** @internal Resolve configured username for `FerricStoreClient.fromUrl`. */
export function recordClientFromUrlMeta(
  client: object,
  executor: object,
  url: string,
  options: { readonly httpOptions?: HTTPAdapterOptions; readonly nativeOptions?: NativeClientOptions }
): void {
  const scheme = new URL(url).protocol;
  let username: string | undefined;
  if (scheme === "http:" || scheme === "https:") {
    username = resolveHttpUsername(options.httpOptions ?? {});
  } else {
    const parsed = parseFerricUrl(url);
    const native = options.nativeOptions ?? {};
    const hasPassword = (native.password ?? parsed.password ?? "") !== "";
    username = native.username ?? parsed.username ?? (hasPassword ? "default" : undefined);
  }
  if (username != null) {
    setConfiguredUsername(executor, username);
    setConfiguredUsername(client, username);
  }
}

/** @internal Resolve configured username for `FerricStoreClient.fromUrls`. */
export function recordClientFromUrlsMeta(
  client: object,
  executor: object,
  urls: readonly string[],
  options: NativeClientOptions
): void {
  const parsed = urls.map((seed) => parseFerricUrl(seed));
  const seedWithUser = parsed.find((seed) => seed.username != null);
  const hasPassword = (options.password ?? parsed.find((seed) => seed.password != null)?.password ?? "") !== "";
  const username = options.username ?? seedWithUser?.username ?? (hasPassword ? "default" : undefined);
  if (username != null) {
    setConfiguredUsername(executor, username);
    setConfiguredUsername(client, username);
  }
}
