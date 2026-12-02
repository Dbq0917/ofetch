import { describe, expect, it, vi } from "vitest";
import { createFetch } from "../src/index.ts";
import type { FetchContext } from "../src/index.ts";

describe("fetch", () => {
  it("rebuilds each attempt deadline while preserving the caller signal", async () => {
    const startedAt: number[] = [];
    const signalStatesAtCall: boolean[] = [];
    const requestContexts: FetchContext[] = [];
    const requestErrorContexts: FetchContext[] = [];
    const responseErrorContexts: FetchContext[] = [];
    const userController = new AbortController();

    const fetchMock = vi.fn(
      async (_request: RequestInfo | URL, init?: RequestInit) => {
        const signal = init?.signal as AbortSignal | undefined;
        if (!signal) {
          throw new Error("fetch signal is missing");
        }

        startedAt.push(performance.now());
        signalStatesAtCall.push(signal.aborted);

        if (signal.aborted) {
          throw signal.reason;
        }

        const attempt = fetchMock.mock.calls.length;
        if (attempt === 1) {
          await new Promise((_resolve, reject) => {
            signal.addEventListener("abort", () => reject(signal.reason), {
              once: true,
            });
          });
        }

        if (attempt === 2) {
          return new Response("Gateway timeout", {
            status: 408,
            headers: { "content-type": "text/plain" },
          });
        }

        return new Response("ok", {
          status: 200,
          headers: { "content-type": "text/plain" },
        });
      }
    );

    const $fetch = createFetch({ fetch: fetchMock as typeof fetch });
    const result = await $fetch("https://example.test/admin-list", {
      timeout: 20,
      retry: 2,
      retryDelay: 20,
      signal: userController.signal,
      onRequest(context) {
        requestContexts.push(context);
      },
      onRequestError(context) {
        requestErrorContexts.push(context);
      },
      onResponseError(context) {
        responseErrorContexts.push(context);
      },
    });

    expect(result).toBe("ok");
    expect(fetchMock).toHaveBeenCalledTimes(3);
    expect(signalStatesAtCall).toEqual([false, false, false]);
    const usedSignals = fetchMock.mock.calls.map((call) => call[1]?.signal);
    expect(new Set(usedSignals)).toHaveLength(3);

    const firstGap = startedAt[1]! - startedAt[0]!;
    const secondGap = startedAt[2]! - startedAt[1]!;
    expect(firstGap).toBeGreaterThanOrEqual(30);
    expect(secondGap).toBeGreaterThanOrEqual(15);

    expect(requestContexts).toHaveLength(3);
    for (const context of requestContexts) {
      expect(context.options.signal).toBe(userController.signal);
      expect(context.userSignal).toBe(userController.signal);
    }

    expect(requestErrorContexts).toHaveLength(1);
    const timeoutContext = requestErrorContexts[0]!;
    expect(timeoutContext.userSignal).toBe(userController.signal);
    expect(timeoutContext.timeoutSignal?.aborted).toBe(true);
    expect(timeoutContext.timeoutSignal?.reason?.name).toBe("TimeoutError");
    expect(userController.signal.aborted).toBe(false);

    expect(responseErrorContexts).toHaveLength(1);
    expect(responseErrorContexts[0]!.response?.status).toBe(408);
  });
});
