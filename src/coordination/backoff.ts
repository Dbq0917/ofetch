import type { BackoffOptions, Clock, KVStorage } from "./types.ts";

const STORAGE_PREFIX = "ofetch:backoff:";

interface PersistedBackoff {
  /** Current retry step (0 = first retry). */
  step: number;
  /** Epoch milliseconds of the last recorded failure. */
  updatedAt: number;
}

export interface ResolvedBackoffOptions {
  baseDelayMs: number;
  maxDelayMs: number;
  factor: number;
  jitter: "full" | "equal" | "none";
  persist: boolean;
  maxAgeMs: number;
}

export function resolveBackoffOptions(
  options: BackoffOptions = {}
): ResolvedBackoffOptions {
  return {
    baseDelayMs: options.baseDelayMs ?? 200,
    maxDelayMs: options.maxDelayMs ?? 30_000,
    factor: options.factor ?? 2,
    jitter: options.jitter ?? "full",
    persist: options.persist ?? true,
    maxAgeMs: options.maxAgeMs ?? 10 * 60 * 1000,
  };
}

/**
 * Computes the delay for a retry at `step` with exponential growth and jitter.
 *
 * Full jitter (`random() * cappedExp`) is the AWS-recommended strategy and the
 * default: it spreads N synchronized clients across the whole delay window so
 * retries from several machines do not re-collide.
 */
export function computeRetryDelay(
  step: number,
  options: ResolvedBackoffOptions,
  random: () => number
): number {
  const exponential = Math.min(
    options.maxDelayMs,
    options.baseDelayMs * options.factor ** step
  );

  switch (options.jitter) {
    case "none": {
      return exponential;
    }
    case "equal": {
      return Math.floor(exponential / 2 + random() * (exponential / 2));
    }
    default: {
      // "full" jitter (default)
      return Math.floor(random() * exponential);
    }
  }
}

/**
 * Tracks the backoff step per request key and optionally persists it, so a
 * reload resumes at the same step instead of restarting from the first one.
 */
export class BackoffController {
  private readonly resolved: ResolvedBackoffOptions;

  constructor(
    private readonly storage: KVStorage,
    private readonly clock: Clock,
    options: BackoffOptions = {}
  ) {
    this.resolved = resolveBackoffOptions(options);
  }

  private storageKey(requestKey: string): string {
    return STORAGE_PREFIX + requestKey;
  }

  private async readPersisted(
    requestKey: string
  ): Promise<PersistedBackoff | undefined> {
    if (!this.resolved.persist) {
      return undefined;
    }
    try {
      const raw = await this.storage.get(this.storageKey(requestKey));
      if (!raw) {
        return undefined;
      }
      const parsed = JSON.parse(raw) as PersistedBackoff;
      if (
        typeof parsed.step !== "number" ||
        typeof parsed.updatedAt !== "number"
      ) {
        return undefined;
      }
      // Ignore entries older than the TTL: a long-closed tab must not
      // resurrect a huge delay on an unrelated later request.
      if (this.clock.now() - parsed.updatedAt > this.resolved.maxAgeMs) {
        void this.storage.delete(this.storageKey(requestKey));
        return undefined;
      }
      return parsed;
    } catch {
      return undefined;
    }
  }

  private persist(requestKey: string, state: PersistedBackoff): void {
    if (!this.resolved.persist) {
      return;
    }
    try {
      void this.storage.set(this.storageKey(requestKey), JSON.stringify(state));
    } catch {
      // Persistence is best-effort.
    }
  }

  /**
   * Returns the step to use for the next retry, accounting for any state
   * persisted before a reload.
   */
  async nextStep(requestKey: string): Promise<number> {
    const persisted = await this.readPersisted(requestKey);
    const step = persisted ? persisted.step + 1 : 0;
    this.persist(requestKey, { step, updatedAt: this.clock.now() });
    return step;
  }

  /** Delay in milliseconds to wait before the next retry. */
  async nextDelay(requestKey: string): Promise<{
    step: number;
    delayMs: number;
  }> {
    const step = await this.nextStep(requestKey);
    return {
      step,
      delayMs: computeRetryDelay(step, this.resolved, this.clock.random),
    };
  }

  /** Clear the remembered step once the request eventually succeeds. */
  reset(requestKey: string): void {
    try {
      void this.storage.delete(this.storageKey(requestKey));
    } catch {
      // Ignore unavailable storage.
    }
  }

  get options(): ResolvedBackoffOptions {
    return this.resolved;
  }
}
