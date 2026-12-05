import { createFetch, RequestCoordinator } from "ofetch";

// One coordinator is shared by every request (and survives across modules).
// In a browser it uses Web Locks + localStorage; elsewhere it falls back to
// in-memory primitives with the same crash-safe lease semantics.
const coordinator = new RequestCoordinator({
  dedupe: true, // identical concurrent requests share one network call
  cacheTtlMs: 2000, // reuse a fresh success for followers, even in other tabs
  baseDelayMs: 200,
  maxDelayMs: 30_000,
  factor: 2,
  jitter: "full", // spread retries of several machines apart
});

const api = createFetch({
  coordinator,
  defaults: { retry: 3 },
});

// Six tabs/polls firing at once collapse into a single request; the other five
// join the same in-flight call instead of hammering the backend.
const results = await Promise.all([
  api("/dashboard/summary"),
  api("/dashboard/summary"),
  api("/dashboard/summary"),
]);

console.log(results.length); // 3 responses, 1 actual fetch

// Per-request overrides still work.
await api("/payments", {
  method: "POST",
  dedupe: false, // never merge non-idempotent calls unless opted in
});

export { coordinator };
