import { describe, it, expect, vi, beforeEach, afterAll } from "vitest";
import {
  BackoffController,
  MemoryLeaseLocks,
  MemoryStorage,
  MemoryResponseCache,
  RequestCoordinator,
  buildRequestKey,
  computeRetryDelay,
  resolveBackoffOptions,
  type Clock,
} from "../src/index.ts";
import { serve, H3, HTTPError } from "h3";

function createFakeClock(seed = 1000): Clock & {
  advance(ms: number): void;
  pending(): number;
  clearAllTimers(): void;
} {
  let now = seed;
  const timers = new Map<
    ReturnType<typeof setTimeout>,
    { runAt: number; handler: (...args: any[]) => void }
  >();
  let nextId = 1;

  return {
    now: () => now,
    random: () => 0.5,
    advance(ms: number) {
      const deadline = now + ms;
      let guard = 0;
      while (guard++ < 10_000) {
        const due = [...timers.entries()]
          .filter(([, timer]) => timer.runAt <= deadline)
          .sort((a, b) => a[1].runAt - b[1].runAt);
        if (due.length === 0) {
          break;
        }
        const [id, timer] = due[0];
        timers.delete(id);
        now = Math.max(now, timer.runAt);
        timer.handler();
      }
      now = deadline;
    },
    pending: () => timers.size,
    clearAllTimers: () => timers.clear(),
    setTimeout(handler, timeoutMs = 0) {
      const id = nextId++ as unknown as ReturnType<typeof setTimeout>;
      timers.set(id, {
        runAt: now + timeoutMs,
        handler: handler as (...args: any[]) => void,
      });
      return id;
    },
    clearTimeout(handle) {
      timers.delete(handle);
    },
  };
}

describe("request key", () => {
  it("is stable across object key insertion order", () => {
    const keyA = buildRequestKey({
      request: "https://api.example/data",
      method: "POST",
      body: { a: 1, b: 2 },
    });
    const keyB = buildRequestKey({
      request: "https://api.example/data",
      method: "POST",
      body: { b: 2, a: 1 },
    });
    expect(keyA).to.equal(keyB);
  });

  it("changes when method, url or body differ", () => {
    const base = {
      request: "https://api.example/data",
      method: "GET",
    };
    const get = buildRequestKey(base);
    const post = buildRequestKey({ ...base, method: "POST" });
    const otherUrl = buildRequestKey({
      ...base,
      request: "https://api.example/other",
    });
    expect(get).to.not.equal(post);
    expect(get).to.not.equal(otherUrl);
  });
});

describe("jittered exponential backoff", () => {
  const options = resolveBackoffOptions({
    baseDelayMs: 100,
    maxDelayMs: 1000,
    factor: 2,
  });

  it("grows exponentially and stays within the cap", () => {
    expect(computeRetryDelay(0, options, () => 1)).to.equal(100);
    expect(computeRetryDelay(1, options, () => 1)).to.equal(200);
    expect(computeRetryDelay(2, options, () => 1)).to.equal(400);
    expect(computeRetryDelay(10, options, () => 1)).to.equal(1000);
  });

  it("full jitter spreads retries within the exponential window", () => {
    const values = new Set(
      [0, 0.1, 0.5, 0.9].map((value) =>
        computeRetryDelay(2, options, () => value)
      )
    );
    // 0.5 * 400 = 200, 0.9 * 400 = 360 ... all different, all below cap.
    expect(values.size).to.equal(4);
    for (const value of values) {
      expect(value).to.be.lessThan(400);
    }
  });

  it("equal jitter never goes below half the exponential delay", () => {
    const equalOptions = resolveBackoffOptions({
      baseDelayMs: 100,
      factor: 2,
      jitter: "equal",
    });
    expect(computeRetryDelay(1, equalOptions, () => 0)).to.equal(100);
    expect(computeRetryDelay(1, equalOptions, () => 1)).to.equal(200);
  });
});

describe("persistent backoff", () => {
  it("resumes the step from storage instead of restarting at zero", async () => {
    const clock = createFakeClock();
    const storage = new MemoryStorage();
    const first = new BackoffController(storage, clock, {
      baseDelayMs: 100,
    });

    expect((await first.nextDelay("key")).step).to.equal(0);
    expect((await first.nextDelay("key")).step).to.equal(1);

    // Simulate a reload: a brand-new controller over the same storage.
    const reloaded = new BackoffController(storage, clock, {
      baseDelayMs: 100,
    });
    expect((await reloaded.nextDelay("key")).step).to.equal(2);
  });

  it("ignores persisted state older than maxAgeMs", async () => {
    const clock = createFakeClock();
    const storage = new MemoryStorage();
    const controller = new BackoffController(storage, clock, {
      maxAgeMs: 1000,
    });
    await controller.nextDelay("key");

    clock.advance(2000);
    expect((await controller.nextDelay("key")).step).to.equal(0);
  });

  it("reset clears the remembered step", async () => {
    const clock = createFakeClock();
    const storage = new MemoryStorage();
    const controller = new BackoffController(storage, clock);
    await controller.nextDelay("key");
    await controller.nextDelay("key");
    controller.reset("key");
    expect((await controller.nextDelay("key")).step).to.equal(0);
  });
});

describe("single-flight dedupe", () => {
  function createCoordinator(clock: Clock) {
    return new RequestCoordinator({
      clock,
      storage: new MemoryStorage(),
      responseCache: new MemoryResponseCache(clock),
      dedupe: true,
    });
  }

  it("merges identical concurrent requests into one task", async () => {
    const clock = createFakeClock();
    const coordinator = createCoordinator(clock);
    let calls = 0;
    const task = () =>
      new Promise<{
        status: number;
        statusText: string;
        headers: {};
        data: number;
      }>((resolve) => {
        calls++;
        setTimeout(
          () =>
            resolve({
              status: 200,
              statusText: "OK",
              headers: {},
              data: calls,
            }),
          10
        );
      });

    const [a, b, c] = await Promise.all([
      coordinator.run("k", "GET", task),
      coordinator.run("k", "GET", task),
      coordinator.run("k", "GET", task),
    ]);

    expect(calls).to.equal(1);
    expect(a.data).to.equal(1);
    expect(b.data).to.equal(1);
    expect(c.data).to.equal(1);
    expect(b.joined).to.equal(true);
  });

  it("runs separate keys and non-dedupe methods independently", async () => {
    const clock = createFakeClock();
    const coordinator = createCoordinator(clock);
    const task = vi.fn().mockResolvedValue({
      status: 200,
      statusText: "OK",
      headers: {},
      data: undefined,
    });

    await Promise.all([
      coordinator.run("k1", "GET", task),
      coordinator.run("k2", "GET", task),
    ]);
    expect(task).toHaveBeenCalledTimes(2);

    await coordinator.run("k3", "POST", task);
    expect(task).toHaveBeenCalledTimes(3);
  });

  it("reuses a cached response within the TTL, including after a reload", async () => {
    const clock = createFakeClock();
    const storage = new MemoryStorage();
    const coordinator = new RequestCoordinator({
      clock,
      storage,
      dedupe: true,
      cacheTtlMs: 1000,
    });
    const task = vi.fn().mockResolvedValue({
      status: 200,
      statusText: "OK",
      headers: {},
      data: "payload",
    });

    await coordinator.run("k", "GET", task);
    expect(task).toHaveBeenCalledTimes(1);

    const reloaded = new RequestCoordinator({
      clock,
      storage,
      dedupe: true,
      cacheTtlMs: 1000,
    });
    const cached = await reloaded.run("k", "GET", task);
    expect(task).toHaveBeenCalledTimes(1);
    expect(cached.servedFromCache).to.equal(true);
    expect(cached.data).to.equal("payload");

    clock.advance(1001);
    await reloaded.run("k", "GET", task);
    expect(task).toHaveBeenCalledTimes(2);
  });
});

describe("crash-safe lease locks", () => {
  it("reclaims a lock whose owner stopped renewing after the TTL", async () => {
    const clock = createFakeClock();
    const locks = new MemoryLeaseLocks(clock);

    const first = await locks.acquire("resource", {
      ttlMs: 90,
      timeoutMs: 50,
    });
    expect(first.held).to.equal(true);

    // Owner crashes: no explicit release and no further renewals. Move time
    // past the TTL so the lease becomes stealable. Clearing timers simulates
    // the tab dying: its renewal loop stops running entirely.
    clock.clearAllTimers();
    clock.advance(120);

    // The competitor first sees the (expired) lease and parks on a poll timer;
    // advancing virtual time lets it re-check and steal the lease.
    const secondPromise = locks.acquire("resource", {
      ttlMs: 90,
      timeoutMs: 50,
    });
    clock.advance(30);
    const second = await secondPromise;
    expect(second.held).to.equal(true);
    expect(first.held).to.equal(false);
    await second.release();
  });

  it("keeps mutual exclusion while the owner renews", async () => {
    const clock = createFakeClock();
    const locks = new MemoryLeaseLocks(clock);

    const held = await locks.acquire("resource", {
      ttlMs: 300,
      timeoutMs: 30,
    });
    clock.advance(200); // renewal interval is ttl/3 = 100ms
    expect(held.held).to.equal(true);

    // The competing acquisition must stay pending while the owner is alive:
    // virtual time is not advanced, so its polling timers never fire.
    const competing = locks.acquire("resource", {
      ttlMs: 300,
      timeoutMs: 30,
    });
    let settled = "";
    competing.then(
      () => {
        settled = "resolved";
      },
      () => {
        settled = "rejected";
      }
    );
    await new Promise<void>((resolve) => setTimeout(resolve, 20));
    expect(settled).to.equal("");
    await held.release();
  });
});

describe("end-to-end ofetch integration", () => {
  let listener: ReturnType<typeof serve>;
  const getURL = (path: string) => listener.url! + path.replace(/^\//, "");

  function storageEntries(store: MemoryStorage): [string, string][] {
    return [
      ...(store as unknown as { store: Map<string, string> }).store.entries(),
    ];
  }

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  afterAll(() => {
    listener?.close().catch(() => {});
    vi.restoreAllMocks();
  });

  it("persists the backoff step across a coordinator reload with jitter", async () => {
    const app = new H3()
      .all("/flaky", () => new HTTPError({ status: 503 }))
      .all("/ok", () => "ok");
    listener = await serve(app, { port: 0, hostname: "localhost" }).ready();
    const { $fetch } = await import("../src/index.ts");

    const storage = new MemoryStorage();
    const makeCoordinator = () =>
      new RequestCoordinator({
        storage,
        baseDelayMs: 20,
        maxDelayMs: 200,
        factor: 2,
        jitter: "full",
      });

    // First "page load": two retries persist steps 0 and 1.
    await expect(
      $fetch(getURL("/flaky"), { coordinator: makeCoordinator(), retry: 2 })
    ).rejects.toThrow(/503/);

    const backoffKeys = storageEntries(storage)
      .map(([key]) => key)
      .filter((key) => key.includes("backoff"));
    expect(backoffKeys.length).to.equal(1);
    const persistedKey = backoffKeys[0];
    expect(JSON.parse((await storage.get(persistedKey))!).step).to.equal(1);

    // Reload: a fresh coordinator resumes at step 2 instead of step 0.
    await expect(
      $fetch(getURL("/flaky"), { coordinator: makeCoordinator(), retry: 1 })
    ).rejects.toThrow(/503/);
    expect(JSON.parse((await storage.get(persistedKey))!).step).to.equal(2);
  });

  it("dedupes concurrent identical GETs into a single fetch", async () => {
    const { $fetch } = await import("../src/index.ts");
    const coordinator = new RequestCoordinator({ dedupe: true });
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({ hello: "world" }), {
        status: 200,
        headers: { "content-type": "application/json" },
      })
    );

    const results = await Promise.all([
      $fetch("https://api.example/data", { coordinator, dedupe: true }),
      $fetch("https://api.example/data", { coordinator, dedupe: true }),
      $fetch("https://api.example/data", { coordinator, dedupe: true }),
    ]);

    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(results).to.deep.equal([
      { hello: "world" },
      { hello: "world" },
      { hello: "world" },
    ]);
  });

  it("honours coordinator-level dedupe without per-request flags", async () => {
    const { createFetch } = await import("../src/index.ts");
    const fetchSpy = vi.spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(JSON.stringify({ ok: true }), {
        status: 200,
        headers: { "content-type": "application/json" },
      })
    );

    const api = createFetch({
      fetch: globalThis.fetch,
      coordinatorOptions: { dedupe: true },
    });

    const [first, second] = await Promise.all([
      api("https://api.example/shared"),
      api("https://api.example/shared"),
    ]);
    expect(fetchSpy).toHaveBeenCalledTimes(1);
    expect(first).to.deep.equal({ ok: true });
    expect(second).to.deep.equal({ ok: true });
  });
});
