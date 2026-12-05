/**
 * Stable serialization of a JSON-like value so semantically equal bodies
 * produce the same key regardless of object key insertion order.
 */
function stableStringify(value: unknown): string {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value) ?? "null";
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => stableStringify(item)).join(",")}]`;
  }
  if (value instanceof URLSearchParams) {
    return stableStringify(new URLSearchParams(value).toString());
  }
  if (value instanceof FormData) {
    const pairs: string[] = [];
    for (const [fieldName, fieldValue] of value.entries()) {
      pairs.push(
        `${JSON.stringify(fieldName)}:${
          fieldValue instanceof File
            ? `[File:${fieldValue.name}:${fieldValue.size}]`
            : stableStringify(fieldValue)
        }`
      );
    }
    return `{${pairs.sort().join(",")}}`;
  }
  const record = value as Record<string, unknown>;
  const entries = Object.keys(record)
    .sort()
    .map((key) => `${JSON.stringify(key)}:${stableStringify(record[key])}`);
  return `{${entries.join(",")}}`;
}

export interface RequestKeyInput {
  request: RequestInfo;
  method: string;
  body?: BodyInit | Record<string, any> | null;
  headers?: Headers;
}

/**
 * Builds a deterministic key identifying an identical request. Two requests
 * share a key only when method, resolved URL, headers and body match.
 */
export function buildRequestKey(input: RequestKeyInput): string {
  const method = input.method.toUpperCase();
  let url: string;
  if (typeof input.request === "string") {
    url = input.request;
  } else if (input.request instanceof URL) {
    url = input.request.href;
  } else {
    url = input.request.url;
  }

  const headerPairs: string[] = [];
  if (input.headers) {
    for (const [headerName, headerValue] of input.headers.entries()) {
      // Hop-by-hop / per-attempt headers must not participate in identity.
      if (headerName.toLowerCase() !== "authorization") {
        headerPairs.push(`${headerName.toLowerCase()}=${headerValue}`);
      }
    }
    headerPairs.sort();
  }

  let bodyKey = "";
  if (input.body !== undefined && input.body !== null) {
    bodyKey =
      typeof input.body === "string" ? input.body : stableStringify(input.body);
  }

  return [
    method,
    url,
    `headers={${headerPairs.join(",")}}`,
    `body=${bodyKey}`,
  ].join("|");
}
