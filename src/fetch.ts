import type { Readable } from "node:stream";
import { withBase, withQuery } from "./utils.url.ts";
import { createFetchError } from "./error.ts";
import {
  isPayloadMethod,
  isJSONSerializable,
  detectResponseType,
  resolveFetchOptions,
  callHooks,
} from "./utils.ts";
import type {
  CreateFetchOptions,
  FetchResponse,
  ResponseType,
  FetchContext,
  $Fetch,
  FetchRequest,
  FetchOptions,
  ResolvedFetchOptions,
} from "./types.ts";

// https://developer.mozilla.org/en-US/docs/Web/HTTP/Status
const retryStatusCodes = new Set([
  408, // Request Timeout
  409, // Conflict
  425, // Too Early (Experimental)
  429, // Too Many Requests
  500, // Internal Server Error
  502, // Bad Gateway
  503, // Service Unavailable
  504, // Gateway Timeout
]);

// https://developer.mozilla.org/en-US/docs/Web/API/Response/body
const nullBodyResponses = new Set([101, 204, 205, 304]);

function createTimeoutError(): DOMException {
  return new DOMException(
    "The operation was aborted due to timeout",
    "TimeoutError"
  );
}

function createAbortError(): DOMException {
  return new DOMException("This operation was aborted", "AbortError");
}

function resolveRetryCount(options: ResolvedFetchOptions): number {
  if (options.retry === false) {
    return 0;
  }
  if (typeof options.retry === "number") {
    return options.retry;
  }
  return isPayloadMethod(options.method) ? 0 : 1;
}

function isRetryableStatusCode(
  context: FetchContext,
  statusCode: number
): boolean {
  return Array.isArray(context.options.retryStatusCodes)
    ? context.options.retryStatusCodes.includes(statusCode)
    : retryStatusCodes.has(statusCode);
}

function isUserAbort(context: FetchContext): boolean {
  if (context.userSignal?.aborted) {
    return true;
  }
  if (context.error?.name !== "AbortError") {
    return false;
  }
  return !context.timeoutSignal?.aborted && !context.options.timeout;
}

function resolveAttemptSignal(
  userSignal: AbortSignal | undefined,
  timeoutSignal: AbortSignal | undefined
): AbortSignal | undefined {
  if (timeoutSignal) {
    return userSignal
      ? AbortSignal.any([timeoutSignal, userSignal])
      : timeoutSignal;
  }
  return userSignal;
}

function waitForRetryDelay(
  delay: number,
  signal: AbortSignal | undefined
): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(signal.reason ?? createAbortError());
  }
  if (delay <= 0) {
    return Promise.resolve();
  }

  return new Promise((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason ?? createAbortError());
    };

    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, delay);

    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

async function releaseRetryResponse(context: FetchContext): Promise<void> {
  const response = context.response;
  if (response?.body && !response.bodyUsed && !response.body.locked) {
    await response.body.cancel().catch(() => undefined);
  }
}

export function createFetch(globalOptions: CreateFetchOptions = {}): $Fetch {
  const { fetch = globalThis.fetch } = globalOptions;

  async function onError(context: FetchContext): Promise<FetchResponse<any>> {
    const retries = resolveRetryCount(context.options);
    const responseCode = context.response?.status || 500;
    const shouldRetry =
      retries > 0 &&
      !isUserAbort(context) &&
      isRetryableStatusCode(context, responseCode);

    if (shouldRetry) {
      const retryDelay =
        typeof context.options.retryDelay === "function"
          ? context.options.retryDelay(context)
          : context.options.retryDelay || 0;

      await releaseRetryResponse(context);

      try {
        await waitForRetryDelay(retryDelay, context.userSignal);
      } catch (abortError) {
        context.error = abortError as Error;
        context.response = undefined;
        const abortFetchError = createFetchError(context);
        if (Error.captureStackTrace) {
          Error.captureStackTrace(abortFetchError, $fetchRaw);
        }
        throw abortFetchError;
      }

      return $fetchRaw(context.request, {
        ...context.options,
        retry: retries - 1,
      });
    }

    const error = createFetchError(context);

    if (Error.captureStackTrace) {
      Error.captureStackTrace(error, $fetchRaw);
    }
    throw error;
  }

  const $fetchRaw: $Fetch["raw"] = async function $fetchRaw<
    T = any,
    R extends ResponseType = "json",
  >(_request: FetchRequest, _options: FetchOptions<R> = {}) {
    const context: FetchContext = {
      request: _request,
      options: resolveFetchOptions<R, T>(
        _request,
        _options,
        globalOptions.defaults as unknown as FetchOptions<R, T>,
        Headers
      ),
      response: undefined,
      error: undefined,
      userSignal: undefined,
      timeoutSignal: undefined,
    };
    context.userSignal = context.options.signal ?? undefined;

    // Uppercase method name
    if (context.options.method) {
      context.options.method = context.options.method.toUpperCase();
    }

    if (context.options.onRequest) {
      await callHooks(context, context.options.onRequest);
    }

    if (typeof context.request === "string") {
      if (context.options.baseURL) {
        context.request = withBase(context.request, context.options.baseURL);
      }
      if (context.options.query) {
        context.request = withQuery(context.request, context.options.query);
        delete context.options.query;
      }
      if ("query" in context.options) {
        delete context.options.query;
      }
      if ("params" in context.options) {
        delete context.options.params;
      }
    }

    if (context.options.body && isPayloadMethod(context.options.method)) {
      if (isJSONSerializable(context.options.body)) {
        const contentType = context.options.headers.get("content-type");

        // Automatically stringify request bodies, when not already a string.
        if (typeof context.options.body !== "string") {
          context.options.body =
            contentType === "application/x-www-form-urlencoded"
              ? new URLSearchParams(
                  context.options.body as Record<string, any>
                ).toString()
              : JSON.stringify(context.options.body);
        }

        // Set Content-Type and Accept headers to application/json by default
        // for JSON serializable request bodies.
        // Pass empty object as older browsers don't support undefined.
        context.options.headers = new Headers(context.options.headers || {});
        if (!contentType) {
          context.options.headers.set("content-type", "application/json");
        }
        if (!context.options.headers.has("accept")) {
          context.options.headers.set("accept", "application/json");
        }
      } else if (
        // ReadableStream Body
        ("pipeTo" in (context.options.body as ReadableStream) &&
          typeof (context.options.body as ReadableStream).pipeTo ===
            "function") ||
        // Node.js Stream Body
        typeof (context.options.body as Readable).pipe === "function"
      ) {
        // eslint-disable-next-line unicorn/no-lonely-if
        if (!("duplex" in context.options)) {
          context.options.duplex = "half";
        }
      }
    }

    let timeoutTimer: ReturnType<typeof setTimeout> | undefined;

    if (context.options.timeout) {
      const timeoutController = new AbortController();
      context.timeoutSignal = timeoutController.signal;
      timeoutTimer = setTimeout(() => {
        timeoutController.abort(createTimeoutError());
      }, context.options.timeout);
    }

    const attemptSignal = resolveAttemptSignal(
      context.userSignal,
      context.timeoutSignal
    );

    const fetchOptions: RequestInit = {
      ...context.options,
    } as RequestInit;
    if (attemptSignal) {
      fetchOptions.signal = attemptSignal;
    } else {
      delete fetchOptions.signal;
    }

    let response: FetchResponse<any>;
    try {
      response = (await fetch(
        context.request,
        fetchOptions
      )) as FetchResponse<any>;
    } catch (error) {
      if (timeoutTimer) {
        clearTimeout(timeoutTimer);
      }
      context.error = error as Error;
      context.response = undefined;
      if (context.options.onRequestError) {
        await callHooks(
          context as FetchContext & { error: Error },
          context.options.onRequestError
        );
      }
      return await onError(context);
    }

    if (timeoutTimer) {
      clearTimeout(timeoutTimer);
    }

    context.response = response;

    const hasBody =
      (response.body ||
        // https://github.com/unjs/ofetch/issues/324
        // https://github.com/unjs/ofetch/issues/294
        // https://github.com/JakeChampion/fetch/issues/1454
        (response as any)._bodyInit) &&
      !nullBodyResponses.has(response.status) &&
      context.options.method !== "HEAD";
    if (hasBody) {
      const responseType =
        (context.options.parseResponse
          ? "json"
          : context.options.responseType) ||
        detectResponseType(context.response.headers.get("content-type") || "");

      switch (responseType) {
        case "json": {
          const data = await response.text();
          if (data) {
            const parseFunction = context.options.parseResponse || JSON.parse;
            response._data = parseFunction(data);
          }
          break;
        }
        case "stream": {
          response._data = response.body || (response as any)._bodyInit; // (see refs above)
          break;
        }
        default: {
          response._data = await response[responseType]();
        }
      }
    }

    if (context.options.onResponse) {
      await callHooks(
        context as FetchContext & { response: FetchResponse<any> },
        context.options.onResponse
      );
    }

    if (
      !context.options.ignoreResponseError &&
      response.status >= 400 &&
      response.status < 600
    ) {
      if (context.options.onResponseError) {
        await callHooks(
          context as FetchContext & { response: FetchResponse<any> },
          context.options.onResponseError
        );
      }
      return await onError(context);
    }

    return response;
  };

  const $fetch = async function $fetch(request, options) {
    const r = await $fetchRaw(request, options);
    return r._data;
  } as $Fetch;

  $fetch.raw = $fetchRaw;

  $fetch.native = (...args) => fetch(...args);

  $fetch.create = (defaultOptions = {}, customGlobalOptions = {}) =>
    createFetch({
      ...globalOptions,
      ...customGlobalOptions,
      defaults: {
        ...globalOptions.defaults,
        ...customGlobalOptions.defaults,
        ...defaultOptions,
      },
    });

  return $fetch;
}
