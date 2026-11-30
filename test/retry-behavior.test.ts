import { createServer, type Server } from "node:http";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { $fetch } from "../src/index.ts";

describe("retry behavior", () => {
  let server: Server;
  let url: string;
  let requests: {
    path: string;
    headers: Record<string, string | string[] | undefined>;
  }[];
  let abortController: AbortController | undefined;

  beforeAll(async () => {
    server = createServer(async (request, response) => {
      requests.push({
        path: request.url || "/",
        headers: request.headers,
      });

      if (request.url === "/retry") {
        if (requests.length < 3) {
          response.writeHead(503, { "content-type": "text/plain" });
          response.end("unavailable");
          return;
        }
        response.writeHead(200, { "content-type": "text/plain" });
        response.end("ok");
        return;
      }

      if (request.url === "/retry-after") {
        response.writeHead(429, {
          "content-type": "text/plain",
          "retry-after": "0.15",
        });
        response.end("slow down");
        return;
      }

      if (request.url === "/retry-after-cap") {
        response.writeHead(429, {
          "content-type": "text/plain",
          "retry-after": "5",
        });
        response.end("slow down");
        return;
      }

      if (request.url === "/abort-during-delay") {
        response.writeHead(503, { "content-type": "text/plain" });
        response.end("unavailable");
        setTimeout(() => abortController?.abort(), 30);
        return;
      }

      if (request.url === "/timeout-once") {
        if (requests.length === 1) {
          await new Promise((resolve) => setTimeout(resolve, 500));
        }
        response.writeHead(200, { "content-type": "text/plain" });
        response.end(requests.length === 1 ? "late" : "ok");
        return;
      }

      if (request.url === "/stream") {
        response.writeHead(200, { "content-type": "text/plain" });
        response.write("first");
        setTimeout(() => response.end("second"), 300);
        return;
      }

      if (request.url === "/body-retry") {
        let body = "";
        for await (const chunk of request) {
          body += chunk;
        }
        if (requests.length === 1) {
          response.writeHead(503, { "content-type": "text/plain" });
          response.end("unavailable");
          return;
        }
        response.writeHead(200, { "content-type": "text/plain" });
        response.end(body);
        return;
      }

      response.writeHead(200, { "content-type": "text/plain" });
      response.end("ok");
    });
    await new Promise<void>((resolve) =>
      server.listen(0, "127.0.0.1", resolve)
    );
    const address = server.address();
    if (!address || typeof address === "string") {
      throw new Error("Expected an HTTP server address");
    }
    url = `http://127.0.0.1:${address.port}`;
  });

  beforeEach(() => {
    requests = [];
    abortController = undefined;
  });

  afterAll(async () => {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => {
      server.close((error) => (error ? reject(error) : resolve()));
    });
  });

  it("runs onRequest once and reuses the prepared request", async () => {
    let onRequestCalls = 0;
    const result = await $fetch(`${url}/retry`, {
      retry: 2,
      retryDelay: 0,
      onRequest({ options }) {
        onRequestCalls++;
        options.headers.set("x-trace", "trace-id");
      },
    });

    expect(result).toBe("ok");
    expect(onRequestCalls).toBe(1);
    expect(requests).toHaveLength(3);
    expect(requests.map((request) => request.headers["x-trace"])).toEqual([
      "trace-id",
      "trace-id",
      "trace-id",
    ]);
  });

  it("honors Retry-After", async () => {
    const start = performance.now();
    const result = await $fetch(`${url}/retry-after`, {
      retry: 1,
      retryDelay: 5000,
    }).catch((error) => error);
    const elapsed = performance.now() - start;

    expect(result).toMatchObject({ status: 429 });
    expect(requests).toHaveLength(2);
    expect(elapsed).toBeGreaterThanOrEqual(100);
    expect(elapsed).toBeLessThan(1000);
  });

  it("caps Retry-After", async () => {
    const start = performance.now();
    const result = await $fetch(`${url}/retry-after-cap`, {
      retry: 1,
      retryDelay: 0,
      retryAfterMax: 25,
    }).catch((error) => error);
    const elapsed = performance.now() - start;

    expect(result).toMatchObject({ status: 429 });
    expect(requests).toHaveLength(2);
    expect(elapsed).toBeLessThan(500);
  });

  it("cancels a retry delay immediately", async () => {
    abortController = new AbortController();
    const start = performance.now();
    const result = await $fetch(`${url}/abort-during-delay`, {
      retry: 3,
      retryDelay: 5000,
      timeout: 800,
      signal: abortController.signal,
    }).catch((error) => error);
    const elapsed = performance.now() - start;

    expect(result).toMatchObject({ name: "FetchError" });
    expect(requests).toHaveLength(1);
    expect(elapsed).toBeLessThan(500);
  });

  it("uses a fresh timeout for each attempt", async () => {
    const result = await $fetch(`${url}/timeout-once`, {
      retry: 1,
      retryDelay: 0,
      timeout: 100,
    });

    expect(result).toBe("ok");
    expect(requests).toHaveLength(2);
  });

  it("replays a Request body from the same snapshot", async () => {
    const body = JSON.stringify({ hello: "world" });
    const request = new Request(`${url}/body-retry`, {
      method: "POST",
      body,
    });

    const result = await $fetch(request, {
      method: "POST",
      retry: 1,
      retryDelay: 0,
    });

    expect(result).toBe(body);
    expect(requests).toHaveLength(2);
  });

  it("does not buffer streaming responses", async () => {
    const start = performance.now();
    const response = await $fetch.raw(`${url}/stream`, {
      responseType: "stream",
    });
    const elapsed = performance.now() - start;

    expect(response._data).toBeInstanceOf(ReadableStream);
    expect(elapsed).toBeLessThan(200);

    const reader = response._data!.getReader();
    const decoder = new TextDecoder();
    let body = "";
    while (true) {
      const { done, value } = await reader.read();
      if (done) {
        break;
      }
      body += decoder.decode(value, { stream: true });
    }
    body += decoder.decode();

    expect(body).toBe("firstsecond");
  });
});
