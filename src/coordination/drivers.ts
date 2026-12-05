import type {
  Clock,
  KVStorage,
  LeaseLock,
  LeaseLockDriver,
  ResponseCache,
  CachedResponseEntry,
  WebLockDriver,
} from "./types.ts";

// --------------------------
// Clock
// --------------------------

export const defaultClock: Clock = {
  now: () => Date.now(),
  setTimeout: (handler, timeoutMs, ...args) =>
    globalThis.setTimeout(handler, timeoutMs, ...args),
  clearTimeout: (handle) => globalThis.clearTimeout(handle),
  random: () => Math.random(),
};

// --------------------------
// In-memory KV storage
// --------------------------

export class MemoryStorage implements KVStorage {
  private store = new Map<string, string>();

  get(key: string): string | undefined {
    return this.store.has(key) ? (this.store.get(key) as string) : undefined;
  }

  set(key: string, value: string): void {
    this.store.set(key, value);
  }

  delete(key: string): void {
    this.store.delete(key);
  }
}

/**
 * localStorage-backed storage. All access is wrapped in try/catch because
 * storage can be unavailable (private mode, quota, disabled cookies).
 */
export class LocalStorageDriver implements KVStorage {
  constructor(private readonly backend: Storage) {}

  get(key: string): string | undefined {
    try {
      return this.backend.getItem(key) ?? undefined;
    } catch {
      return undefined;
    }
  }

  set(key: string, value: string): void {
    try {
      this.backend.setItem(key, value);
    } catch {
      // Storage may be full or blocked; backoff persistence is best-effort.
    }
  }

  delete(key: string): void {
    try {
      this.backend.removeItem(key);
    } catch {
      // Ignore unavailable storage.
    }
  }
}

export function createDefaultStorage(clock: Clock): KVStorage {
  try {
    if (globalThis.localStorage !== undefined) {
      return new LocalStorageDriver(globalThis.localStorage);
    }
  } catch {
    // Access to localStorage can throw in restricted environments.
  }
  void clock;
  return new MemoryStorage();
}

// --------------------------
// In-memory response cache
// --------------------------

export class MemoryResponseCache implements ResponseCache {
  private store = new Map<string, CachedResponseEntry>();

  constructor(private readonly clock: Clock) {}

  get(key: string): CachedResponseEntry | undefined {
    const entry = this.store.get(key);
    if (!entry) {
      return undefined;
    }
    if (entry.expiresAt <= this.clock.now()) {
      this.store.delete(key);
      return undefined;
    }
    return entry;
  }

  set(
    key: string,
    entry: Omit<CachedResponseEntry, "expiresAt">,
    ttlMs: number
  ): void {
    this.store.set(key, { ...entry, expiresAt: this.clock.now() + ttlMs });
  }

  delete(key: string): void {
    this.store.delete(key);
  }
}

// --------------------------
// Lease lock (crash-safe mutual exclusion)
// --------------------------

interface LeaseRecord {
  token: number;
  expiresAt: number;
  onLost: (() => void) | undefined;
}

/**
 * In-memory lease lock driver.
 *
 * A holder renews its lease on an interval. If the holder crashes (or the
 * event loop is blocked long enough), the renewals stop and the lease becomes
 * stealable after `ttlMs`, so a crashed page can never pin a key forever.
 */
export class MemoryLeaseLocks implements LeaseLockDriver {
  private leases = new Map<string, LeaseRecord>();
  private nextToken = 1;

  constructor(private readonly clock: Clock) {}

  async acquire(
    key: string,
    options: { ttlMs: number; timeoutMs: number }
  ): Promise<LeaseLock> {
    const deadline = this.clock.now() + options.timeoutMs;
    while (
      !this.tryAcquire(key, options.ttlMs) &&
      this.clock.now() < deadline
    ) {
      await new Promise((resolve) => this.clock.setTimeout(resolve, 20));
    }

    const record = this.leases.get(key);
    if (!record) {
      throw new Error(`[coordinator] Timed out acquiring lock for "${key}"`);
    }

    const token = record.token;
    const renewalMs = Math.max(10, Math.floor(options.ttlMs / 3));
    let lostResolve: () => void = () => {};
    const lost = new Promise<void>((resolve) => {
      lostResolve = resolve;
    });

    let released = false;
    let timer: ReturnType<Clock["setTimeout"]>;
    const scheduleRenewal = () => {
      timer = this.clock.setTimeout(() => {
        const current = this.leases.get(key);
        if (released || !current || current.token !== token) {
          return;
        }
        current.expiresAt = this.clock.now() + options.ttlMs;
        scheduleRenewal();
      }, renewalMs);
    };
    scheduleRenewal();

    const markLost = () => {
      if (released) {
        return;
      }
      released = true;
      this.clock.clearTimeout(timer);
      lostResolve();
    };

    const leases = this.leases;
    const clock = this.clock;
    const lock: LeaseLock = {
      lost,
      get held() {
        const current = leases.get(key);
        return !released && !!current && current.token === token;
      },
      release: () => {
        if (released) {
          return;
        }
        released = true;
        clock.clearTimeout(timer);
        const current = leases.get(key);
        if (current && current.token === token) {
          leases.delete(key);
          if (current.onLost) {
            current.onLost();
          }
        }
        lostResolve();
      },
    };

    record.onLost = markLost;
    return lock;
  }

  private tryAcquire(key: string, ttlMs: number): boolean {
    const now = this.clock.now();
    const existing = this.leases.get(key);
    if (existing && existing.expiresAt > now) {
      return false;
    }
    if (existing && existing.onLost) {
      existing.onLost();
    }
    const token = this.nextToken++;
    this.leases.set(key, {
      token,
      expiresAt: now + ttlMs,
      onLost: undefined,
    });
    return true;
  }
}

// --------------------------
// Web Locks adapter (cross-tab mutual exclusion)
// --------------------------

/**
 * Adapts the platform Web Locks API (`navigator.locks`) to our interface.
 * The browser atomically grants the named lock to one tab at a time and
 * releases it automatically when that tab crashes or navigates away.
 */
export class WebLocksAdapter implements WebLockDriver {
  constructor(
    private readonly locks: LockManager,
    private readonly clock: Clock
  ) {}

  async runExclusive<T>(
    key: string,
    options: { timeoutMs: number },
    task: () => Promise<T>
  ): Promise<T> {
    const controller = new AbortController();
    const timeoutHandle = this.clock.setTimeout(() => {
      // Abort the still-queued lock request so the task never runs late.
      controller.abort(
        new Error(`[coordinator] Timed out acquiring lock for "${key}"`)
      );
    }, options.timeoutMs);
    try {
      return await this.locks.request(key, { signal: controller.signal }, () =>
        task()
      );
    } catch (error) {
      if (controller.signal.aborted) {
        throw controller.signal.reason ?? error;
      }
      throw error;
    } finally {
      this.clock.clearTimeout(timeoutHandle);
    }
  }
}

export function createDefaultWebLocks(clock: Clock): WebLockDriver | undefined {
  const locks = (globalThis as { navigator?: { locks?: LockManager } })
    .navigator?.locks;
  return locks ? new WebLocksAdapter(locks, clock) : undefined;
}

export function createDefaultLeaseLocks(clock: Clock): LeaseLockDriver {
  return new MemoryLeaseLocks(clock);
}

export function createDefaultResponseCache(clock: Clock): ResponseCache {
  return new MemoryResponseCache(clock);
}
