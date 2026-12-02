import { describe, expect, it, vi } from "vitest";
import { createFetch, FetchError } from "../src/index.ts";
import type { FetchContext } from "../src/index.ts";

describe("error", () => {
  it("keeps an active caller abort non-retryable and preserves its signal", async () => {
    const userController = new AbortController();
    let errorContext: FetchContext | undefined;

    const fetchMock = vi.fn(
      (_request: RequestInfo | URL, init?: RequestInit) =>
        new Promise<never>((_resolve, reject) => {
          const signal = init?.signal as AbortSignal | undefined;
          if (!signal) {
            reject(new Error("fetch signal is missing"));
            return;
          }

          if (signal.aborted) {
            reject(signal.reason);
            return;
          }

          signal.addEventListener("abort", () => reject(signal.reason), {
            once: true,
          });
        })
    );

    const $fetch = createFetch({ fetch: fetchMock as typeof fetch });
    const abortTimer = setTimeout(() => userController.abort(), 15);

    const error = await $fetch("https://example.test/admin-list", {
      timeout: 5000,
      retry: 2,
      signal: userController.signal,
      onRequestError(context) {
        errorContext = context;
      },
    }).catch((error_: unknown) => error_);

    clearTimeout(abortTimer);

    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(error).toBeInstanceOf(FetchError);
    expect((error as FetchError).name).toBe("FetchError");
    expect(((error as FetchError).cause as Error).name).toBe("AbortError");
    expect((error as FetchError).status).toBeUndefined();
    expect((error as FetchError).options?.signal).toBe(userController.signal);

    expect(errorContext?.userSignal).toBe(userController.signal);
    expect(errorContext?.timeoutSignal).toBeDefined();
    expect(errorContext?.timeoutSignal?.aborted).toBe(false);
    expect(userController.signal.aborted).toBe(true);
  });

  it("stops a pending retry delay when the caller aborts", async () => {
    const userController = new AbortController();
    const fetchMock = vi.fn(
      async () =>
        new Response("Request Timeout", {
          status: 408,
          headers: { "content-type": "text/plain" },
        })
    );

    const $fetch = createFetch({ fetch: fetchMock as typeof fetch });
    const startedAt = performance.now();
    const abortTimer = setTimeout(() => userController.abort(), 15);

    const error = await $fetch("https://example.test/admin-list", {
      retry: 2,
      retryDelay: 500,
      signal: userController.signal,
    }).catch((error_: unknown) => error_);

    clearTimeout(abortTimer);
    const elapsed = performance.now() - startedAt;

    expect(fetchMock).toHaveBeenCalledTimes(1);
    expect(error).toBeInstanceOf(FetchError);
    expect(((error as FetchError).cause as Error).name).toBe("AbortError");
    expect((error as FetchError).options?.signal).toBe(userController.signal);
    expect(elapsed).toBeLessThan(300);
  });
});
