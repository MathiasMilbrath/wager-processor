/**
 * Canonical JSON: object keys sorted lexicographically (recursively), no whitespace,
 * `undefined` properties omitted. Arrays keep their order. Only JSON-safe values are supported.
 * Used to build a stable string to hash, independent of key order in the incoming payload.
 */
export function canonicalJson(value: unknown): string {
  return JSON.stringify(sortKeys(value));
}

function sortKeys(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(sortKeys);
  if (value !== null && typeof value === 'object') {
    const source = value as Record<string, unknown>;
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(source).sort()) {
      const v = source[key];
      if (v !== undefined) out[key] = sortKeys(v);
    }
    return out;
  }
  return value;
}
