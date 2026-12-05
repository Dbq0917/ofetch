import { BackoffController } from "./backoff.ts";
import {
  createDefaultLeaseLocks,
  createDefaultResponseCache,
  createDefaultStorage,
  createDefaultWebLocks,
  defaultClock,
} from "./drivers.ts";
import type {
  CachedResponseEntry,
  Clock,
  CoordinatorOptions,
  KVStorage,
  LeaseLockDriver,
  ResponseCache,
  WebLockDriver,
} from "./types.ts";

const CACHE_PREFIX = "ofetch:cache:";

export interface ResolvedDedupeOptions {
  dedupe: boolean;
  dedupeMethods: Set<string>;
  cacheTtlMs: number;
  lockTimeoutMs: number;
  lockTtlMs: number;
}

const SAFE_METHODS = new Set(["GET", "HEAD", "OPTIONS"]);

export function resolveDedupeOptions(
  options: CoordinatorOptions = {}
): ResolvedDedupeOptions {
  const methods = (options.dedupeMethods ?? ["GET", "HEAD", "OPTIONS"]).map(
    (method) => method.toUpperCase()
  );
  return {
    dedupe: options.dedupe ?? false,
    cacheTtlMs: options.cacheTtlMs ?? 0,
    lockTimeoutMs: options.lockTimeoutMs ?? 10_000,
    lockTtlMs: options.lockTtlMs ?? 30_000,
    dedupeMethods: new Set(methods.length > 0 ? methods : [...SAFE_METHODS]),
  };
}

/**
 * Cross-tab response cache backed by the same KV storage used for backoff,
 * so followers in other tabs can reuse a leader's successful response.
 */
class StorageResponseCache implements ResponseCache {
  constructor(
    private readonly storage: KVStorage,
    private readonly clock: Clock
  ) {}

  private storageKey(key: string): string {
    return CACHE_PREFIX + key;
  }

  async get(key: string): Promise<CachedResponseEntry | undefined> {
    try {
      const raw = await this.storage.get(this.storageKey(key));
      if (!raw) {
        return undefined;
      }
      const entry = JSON.parse(raw) as CachedResponseEntry;
      if (entry.expiresAt <= this.clock.now()) {
        void this.storage.delete(this.storageKey(key));
        return undefined;
      }
      return entry;
    } catch {
      return undefined;
    }
  }

  set(
    key: string,
    entry: Omit<CachedResponseEntry, "expiresAt">,
    ttlMs: number
  ): void {
    try {
      const full: CachedResponseEntry = {
        ...entry,
        expiresAt: this.clock.now() + ttlMs,
      };
      void this.storage.set(this.storageKey(key), JSON.stringify(full));
    } catch {
      // Quota / serialization failures must not break the request.
    }
  }

  delete(key: string): void {
    try {
      void this.storage.delete(this.storageKey(key));
    } catch {
      // Ignore unavailable storage.
    }
  }
}

export interface SharedResponse {
  status: number;
  statusText: string;
  headers: Record<string, string>;
  data: unknown;
  /**
   * False when this result was joined from another in-flight call or rebuilt
   * from a cache entry rather than produced by this caller's task.
   */
  servedFromCache?: boolean;
  /** True when this caller joined another caller's in-flight request. */
  joined?: boolean;
}

/**
 * Replaces the ad-hoc request/retry judgement with four coordinated
 * guarantees:
 *
 * 1. Single-flight: identical concurrent requests share one network call.
 * 2. Crash-safe locks: a dead owner's lock is released (Web Locks) or its
 *    lease expires and is reclaimed, never pinning the key forever.
 * 3. Persistent backoff: the retry step survives a reload.
 * 4. Jittered exponential delays: retries of several machines spread apart.
 */
export class RequestCoordinator {
  backoff: BackoffController;
  dedupeOptions: ResolvedDedupeOptions;
  private readonly clock: Clock;
  private readonly storage: KVStorage;
  private readonly responseCache: ResponseCache;
  private readonly leaseLocks: LeaseLockDriver;
  private readonly webLocks?: WebLockDriver;
  private readonly inflight = new Map<string, Promise<SharedResponse>>();

  constructor(options: CoordinatorOptions = {}) {
    this.clock = options.clock ?? defaultClock;
    this.storage = options.storage ?? createDefaultStorage(this.clock);
    this.dedupeOptions = resolveDedupeOptions(options);
    this.backoff = new BackoffController(this.storage, this.clock, options);
    this.webLocks = options.webLocks ?? createDefaultWebLocks(this.clock);
    this.leaseLocks = options.leaseLocks ?? createDefaultLeaseLocks(this.clock);
    this.responseCache =
      options.responseCache ??
      (this.dedupeOptions.cacheTtlMs > 0
        ? new StorageResponseCache(this.storage, this.clock)
        : createDefaultResponseCache(this.clock));
  }

  canDedupe(method: string): boolean {
    return this.dedupeOptions.dedupeMethods.has(method.toUpperCase());
  }

  /**
   * Runs `task` once for a given key. Concurrent and cross-tab callers join
   * the in-flight call or reuse a fresh cached response instead of firing
   * duplicate requests.
   */
  async run(
    requestKey: string,
    method: string,
    task: () => Promise<SharedResponse>
  ): Promise<SharedResponse> {
    if (!this.dedupeOptions.dedupe || !this.canDedupe(method)) {
      return task();
    }

    // 1. Same-tab in-flight join (also covers followers arriving while a
    //    cross-tab leader holds the lock).
    const existing = this.inflight.get(requestKey);
    if (existing) {
      return existing.then((result) => ({ ...result, joined: true }));
    }

    // 2. Reuse a still-fresh response written by another tab.
    if (this.dedupeOptions.cacheTtlMs > 0) {
      const cached = await this.responseCache.get(requestKey);
      if (cached) {
        return {
          status: cached.status,
          statusText: cached.statusText,
          headers: cached.headers,
          data: cached.data,
          servedFromCache: true,
        };
      }
    }

    const promise = this.execute(requestKey, task);
    this.inflight.set(requestKey, promise);
    try {
      return await promise;
    } finally {
      this.inflight.delete(requestKey);
    }
  }

  private async execute(
    requestKey: string,
    task: () => Promise<SharedResponse>
  ): Promise<SharedResponse> {
    // Re-check once we are the designated leader: another tab may have
    // populated the cache while we waited for the lock.
    const readCache = async (): Promise<SharedResponse | undefined> => {
      if (this.dedupeOptions.cacheTtlMs <= 0) {
        return undefined;
      }
      const cached = await this.responseCache.get(requestKey);
      return cached
        ? {
            status: cached.status,
            statusText: cached.statusText,
            headers: cached.headers,
            data: cached.data,
            servedFromCache: true,
          }
        : undefined;
    };

    const cachedBefore = await readCache();
    if (cachedBefore) {
      return cachedBefore;
    }

    const runTask = async (): Promise<SharedResponse> => {
      const fresh = await readCache();
      if (fresh) {
        return fresh;
      }
      const result = await task();
      if (
        this.dedupeOptions.cacheTtlMs > 0 &&
        result.status >= 200 &&
        result.status < 300
      ) {
        this.responseCache.set(
          requestKey,
          result,
          this.dedupeOptions.cacheTtlMs
        );
      }
      return result;
    };

    // Prefer native Web Locks (auto-released on tab crash). Fall back to the
    // renewing lease lock whose TTL reclaims a crashed owner's key.
    if (this.webLocks) {
      try {
        return await this.webLocks.runExclusive(
          requestKey,
          { timeoutMs: this.dedupeOptions.lockTimeoutMs },
          runTask
        );
      } catch (error) {
        // Safety valve: on lock timeout, run the request rather than stall.
        if (!this.isLockTimeout(error)) {
          throw error;
        }
      }
    } else {
      let lock;
      try {
        lock = await this.leaseLocks.acquire(requestKey, {
          ttlMs: this.dedupeOptions.lockTtlMs,
          timeoutMs: this.dedupeOptions.lockTimeoutMs,
        });
      } catch (error) {
        if (!this.isLockTimeout(error)) {
          throw error;
        }
        return runTask();
      }
      try {
        return await runTask();
      } finally {
        await lock.release();
      }
    }

    return runTask();
  }

  private isLockTimeout(error: unknown): boolean {
    return (
      error instanceof Error &&
      error.message.startsWith("[coordinator] Timed out acquiring lock")
    );
  }

  /** Next jittered retry delay, resuming any persisted backoff step. */
  nextRetryDelay(requestKey: string): Promise<{
    step: number;
    delayMs: number;
  }> {
    return this.backoff.nextDelay(requestKey);
  }

  /** Forget the backoff step after a successful request. */
  succeed(requestKey: string): void {
    this.backoff.reset(requestKey);
  }

  invalidate(requestKey: string): void {
    void this.responseCache.delete(requestKey);
  }

  /**
   * Creates a coordinator sharing all underlying primitives (locks, storage,
   * caches and in-flight map) but applying per-request option overrides.
   * Sharing primitives is what keeps coordination effective across requests.
   */
  withOverrides(overrides: CoordinatorOptions): RequestCoordinator {
    const child = Object.create(
      RequestCoordinator.prototype
    ) as RequestCoordinator;
    Object.assign(child, this);
    child.dedupeOptions = resolveDedupeOptions({
      dedupe: overrides.dedupe ?? this.dedupeOptions.dedupe,
      dedupeMethods: overrides.dedupeMethods ?? [
        ...this.dedupeOptions.dedupeMethods,
      ],
      cacheTtlMs: overrides.cacheTtlMs ?? this.dedupeOptions.cacheTtlMs,
      lockTimeoutMs:
        overrides.lockTimeoutMs ?? this.dedupeOptions.lockTimeoutMs,
      lockTtlMs: overrides.lockTtlMs ?? this.dedupeOptions.lockTtlMs,
    });
    const parentBackoff = this.backoff.options;
    child.backoff = new BackoffController(this.storage, this.clock, {
      baseDelayMs: overrides.baseDelayMs ?? parentBackoff.baseDelayMs,
      maxDelayMs: overrides.maxDelayMs ?? parentBackoff.maxDelayMs,
      factor: overrides.factor ?? parentBackoff.factor,
      jitter: overrides.jitter ?? parentBackoff.jitter,
      persist: overrides.persist ?? parentBackoff.persist,
      maxAgeMs: overrides.maxAgeMs ?? parentBackoff.maxAgeMs,
    });
    return child;
  }
}
