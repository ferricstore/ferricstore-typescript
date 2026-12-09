export declare const DEFAULT_REGISTRY: string;
export declare const INTERVAL_MS: number;
export declare const TIMEOUT_MS: number;
export declare const LISTINGS: readonly { readonly kind: string; readonly accept: string }[];

export interface WaitForPlatformsOptions {
  readonly fetch?: (url: string, init: { readonly headers: { readonly accept: string } }) => Promise<Response>;
  readonly sleep?: (ms: number) => Promise<unknown>;
  readonly now?: () => number;
  readonly log?: (line: string) => void;
  readonly registry?: string;
  readonly intervalMs?: number;
  readonly timeoutMs?: number;
}

export declare function waitForPlatforms(version: string, options?: WaitForPlatformsOptions): Promise<void>;
