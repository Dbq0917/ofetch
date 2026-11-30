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

const defaultMaxRetryDelay = 30_000;

function getRetryAfterDelay(
  response: Response | undefined
): number | undefined {
  const value = response?.headers.get("retry-after")?.trim();
  if (!value) {
    return undefined;
  }

  const seconds = Number(value);
  if (Number.isFinite(seconds)) {
    return Math.max(0, seconds * 1000);
  }

  const date = Date.parse(value);
  if (Number.isNaN(date)) {
    return undefined;
  }

  return Math.max(0, date - Date.now());
}

function getRetryDelay(context: FetchContext): number {
  const configuredDelay =
    typeof context.options.retryDelay === "function"
      ? context.options.retryDelay(context)
      : context.options.retryDelay || 0;
  const retryAfter = getRetryAfterDelay(context.response);

  let delay = retryAfter === undefined ? configuredDelay : retryAfter;
  const maxDelay =
    context.options.retryDelayMax ??
    context.options.maxRetryDelay ??
    context.options.retryAfterMax ??
    defaultMaxRetryDelay;

  if (Number.isFinite(maxDelay)) {
    delay = Math.min(delay, Math.max(0, maxDelay));
  }

  return Number.isFinite(delay) ? Math.max(0, delay) : 0;
}

function createAbortError(): DOMException {
  return new DOMException("This operation was aborted", "AbortError");
}

function wait(ms: number, signal: AbortSignal | undefined): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(signal.reason ?? createAbortError());
  }

  if (ms <= 0) {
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
    }, ms);

    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function isUserAbort(
  context: FetchContext,
  timeoutSignal: AbortSignal | undefined,
  userSignal: AbortSignal | undefined
): boolean {
  return Boolean(
    userSignal?.aborted ||
      (context.error?.name === "AbortError" && !timeoutSignal?.aborted)
  );
}

function shouldRetryStatusCode(
  context: FetchContext,
  statusCode: number
): boolean {
  return Array.isArray(context.options.retryStatusCodes)
    ? context.options.retryStatusCodes.includes(statusCode)
    : retryStatusCodes.has(statusCode);
}

function cloneRequestForRetry(
  request: FetchRequest,
  retriesRemaining: number
): Request | undefined {
  if (
    retriesRemaining <= 0 ||
    typeof Request === "undefined" ||
    !(request instanceof Request) ||
    !request.body
  ) {
    return undefined;
  }

  try {
    return request.clone();
  } catch {
    return undefined;
  }
}

export function createFetch(globalOptions: CreateFetchOptions = {}): $Fetch {
  const { fetch = globalThis.fetch } = globalOptions;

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
    };

    // Uppercase method name
    if (context.options.method) {
      context.options.method = context.options.method.toUpperCase();
    }

    // Hooks and request preparation are part of the logical call, not an
    // individual attempt. Retries reuse this prepared snapshot.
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

    let retriesRemaining = 0;
    if (context.options.retry !== false) {
      if (typeof context.options.retry === "number") {
        retriesRemaining = context.options.retry;
      } else {
        retriesRemaining = isPayloadMethod(context.options.method) ? 0 : 1;
      }
    }

    let request = context.request;
    const userSignal =
      context.options.signal === null
        ? undefined
        : (context.options.signal ??
          (request instanceof Request ? request.signal : undefined));

    while (true) {
      const timeoutSignal = context.options.timeout
        ? AbortSignal.timeout(context.options.timeout)
        : undefined;
      const fetchOptions: FetchOptions = timeoutSignal
        ? {
            ...context.options,
            signal: userSignal
              ? AbortSignal.any([timeoutSignal, userSignal])
              : timeoutSignal,
          }
        : context.options;
      const nextRequest = cloneRequestForRetry(request, retriesRemaining);

      try {
        context.response = await fetch(request, fetchOptions as RequestInit);
        context.error = undefined;
      } catch (error) {
        context.error = error as Error;
        context.response = undefined;

        if (
          !isUserAbort(context, timeoutSignal, userSignal) &&
          retriesRemaining > 0 &&
          shouldRetryStatusCode(context, 500)
        ) {
          retriesRemaining--;
          context.options.retry = retriesRemaining;
          request = nextRequest || request;
          await retryAfterDelay(context, userSignal);
          continue;
        }

        if (context.options.onRequestError) {
          await callHooks(
            context as FetchContext & { error: Error },
            context.options.onRequestError
          );
        }
        throwFetchError(context);
      }

      const response = context.response;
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
          detectResponseType(response.headers.get("content-type") || "");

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

      const isErrorStatus = response.status >= 400 && response.status < 600;
      if (
        !context.options.ignoreResponseError &&
        isErrorStatus &&
        retriesRemaining > 0 &&
        shouldRetryStatusCode(context, response.status)
      ) {
        // A retry replaces this response. Do not read a streaming body just to
        // discard it.
        if (response.body && !response.bodyUsed && !response.body.locked) {
          response.body.cancel().catch(() => undefined);
        }
        retriesRemaining--;
        context.options.retry = retriesRemaining;
        request = nextRequest || request;
        await retryAfterDelay(context, userSignal);
        continue;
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
        throwFetchError(context);
      }

      return response;
    }
  };

  async function retryAfterDelay(
    context: FetchContext,
    userSignal: AbortSignal | undefined
  ): Promise<void> {
    const retryDelay = getRetryDelay(context);
    if (retryDelay <= 0) {
      if (userSignal?.aborted) {
        context.error = userSignal.reason ?? createAbortError();
        context.response = undefined;
        throwFetchError(context);
      }
      return;
    }

    try {
      await wait(retryDelay, userSignal);
    } catch (error) {
      context.error = error as Error;
      context.response = undefined;
      if (context.options.onRequestError) {
        await callHooks(
          context as FetchContext & { error: Error },
          context.options.onRequestError
        );
      }
      throwFetchError(context);
    }
  }

  function throwFetchError(context: FetchContext): never {
    const error = createFetchError(context);

    // Only available on V8 based runtimes (https://v8.dev/docs/stack-trace-api)
    if (Error.captureStackTrace) {
      Error.captureStackTrace(error, $fetchRaw);
    }
    throw error;
  }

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
