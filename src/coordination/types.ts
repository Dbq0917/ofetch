/**
 * Pluggable coordination primitives used by the request coordinator.
 *
 * Every primitive ships with a browser-friendly default and an in-memory
 * fallback so the same code runs in workers, node and the test runner.
 */

// --------------------------
// Locks (crash-safe mutual exclusion)
// --------------------------

/**
 * A lease-based lock. The holder promises to keep renewing the lease while it
 * is alive. If the holder crashes, renewals stop and the lease expires, so the
 * lock is never held forever.
 */
export interface LeaseLock {
  /** Release the lock immediately. Safe to call multiple times. */
  release(): Promise<void> | void;
  /**
   * Resolves once the lock has been lost (lease expired, stolen by another
   * holder after expiry, or explicitly released).
   */
  readonly lost: Promise<void>;
  /** Whether the lock is currently held by this caller. */
  readonly held: boolean;
}

export interface LeaseLockDriver {
  /**
   * Acquire an exclusive lock for `key`, waiting up to `timeoutMs`.
   *
   * `ttlMs` bounds how long a crashed owner can block everyone: an un-renewed
   * lease becomes stealable once it expires.
   */
  acquire(
    key: string,
    options: { ttlMs: number; timeoutMs: number }
  ): Promise<LeaseLock>;
}

/**
 * Native Web Locks backed driver. The browser releases the lock automatically
 * when the tab/worker dies, which is the crash-safety guarantee.
 */
export interface WebLockDriver {
  runExclusive<T>(
    key: string,
    options: { timeoutMs: number },
    task: () => Promise<T>
  ): Promise<T>;
}

// --------------------------
// Persistent key/value storage (survives reload)
// --------------------------

export interface KVStorage {
  get(key: string): string | undefined | Promise<string | undefined>;
  set(key: string, value: string): void | Promise<void>;
  delete(key: string): void | Promise<void>;
}

// --------------------------
// Short-lived response cache (cross-tab result sharing)
// --------------------------

export interface CachedResponseEntry {
  status: number;
  statusText: string;
  headers: Record<string, string>;
  data: unknown;
  /** Epoch milliseconds after which the entry must not be reused. */
  expiresAt: number;
}

export interface ResponseCache {
  get(
    key: string
  ): CachedResponseEntry | undefined | Promise<CachedResponseEntry | undefined>;
  set(
    key: string,
    entry: Omit<CachedResponseEntry, "expiresAt">,
    ttlMs: number
  ): void | Promise<void>;
  delete(key: string): void | Promise<void>;
}

// --------------------------
// Injectable clocks (deterministic tests)
// --------------------------

export interface Clock {
  now(): number;
  setTimeout(
    handler: (...args: any[]) => void,
    timeoutMs: number,
    ...args: any[]
  ): ReturnType<typeof globalThis.setTimeout>;
  clearTimeout(handle: ReturnType<typeof globalThis.setTimeout>): void;
  random(): number;
}

// --------------------------
// Coordinator configuration
// --------------------------

export interface BackoffOptions {
  /** Initial delay before the first retry, in milliseconds. Default 200. */
  baseDelayMs?: number;
  /** Maximum delay between two retries, in milliseconds. Default 30_000. */
  maxDelayMs?: number;
  /** Exponential growth factor applied to the base delay. Default 2. */
  factor?: number;
  /**
   * Jitter strategy used to spread retries of several machines/tabs apart.
   * - `"full"` (default): `random() * cappedExpDelay`, AWS full jitter.
   * - `"equal"`: `cappedExpDelay / 2 + random() * cappedExpDelay / 2`.
   * - `"none"`: deterministic capped exponential delay.
   */
  jitter?: "full" | "equal" | "none";
  /**
   * Persist the current backoff step under the request key and resume from it
   * after a reload instead of restarting at step 0. Default true.
   */
  persist?: boolean;
  /**
   * A persisted step is ignored once it is older than this many milliseconds,
   * so a stale entry left by a long-closed tab cannot resurrect a big delay.
   * Default 10 minutes.
   */
  maxAgeMs?: number;
}

export interface DedupeOptions {
  /**
   * Merge identical concurrent requests into a single network call.
   * Default false (opt-in). When enabled, safe (non-payload) methods dedupe by
   * default; payload methods only dedupe when `dedupeMethods` lists them.
   */
  dedupe?: boolean;
  /** HTTP methods allowed to dedupe. Defaults to safe methods only. */
  dedupeMethods?: string[];
  /**
   * Reuse a successful response for followers arriving within this window,
   * even across tabs. 0 disables response caching (in-flight dedupe only).
   * Default 0.
   */
  cacheTtlMs?: number;
  /**
   * How long to wait for a lock held by another tab before running the request
   * anyway as a safety valve. Default 10_000.
   */
  lockTimeoutMs?: number;
  /**
   * Lease time-to-live for the in-memory lock fallback. An un-renewed lease
   * (owner crashed) becomes stealable after this delay. Default 30_000.
   */
  lockTtlMs?: number;
}

export interface CoordinatorOptions extends BackoffOptions, DedupeOptions {
  storage?: KVStorage;
  responseCache?: ResponseCache;
  leaseLocks?: LeaseLockDriver;
  webLocks?: WebLockDriver;
  clock?: Clock;
}
