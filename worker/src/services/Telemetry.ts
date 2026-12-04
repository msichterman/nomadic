/**
 * Agent feedback loop telemetry & best-effort credential redaction
 * (inspired by vercel-labs/dev3000 `d3k` timeline + OpenTelemetry spans).
 */

const SENSITIVE_KEY_RE = /(authorization|cookie|token|secret|password|passwd|api[_-]?key|private[_-]?key)/i;

export function redactSensitive(value: unknown, depth = 0): unknown {
  if (depth > 8 || value === null || value === undefined) return value;
  if (typeof value === "string") {
    return value.replace(/(Bearer\s+)[A-Za-z0-9._-]+/gi, "$1[REDACTED]");
  }
  if (Array.isArray(value)) {
    return value.map((item) => redactSensitive(item, depth + 1));
  }
  if (typeof value === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      out[k] = SENSITIVE_KEY_RE.test(k) ? "[REDACTED]" : redactSensitive(v, depth + 1);
    }
    return out;
  }
  return value;
}
