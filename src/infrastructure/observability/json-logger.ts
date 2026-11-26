import type { Logger, LogFields } from '../../application/ports';

/** Keys that may carry financial payloads or secrets: never written to logs, at any depth. */
const FORBIDDEN_KEYS = new Set([
  'money', 'amount', 'balance', 'balancebefore', 'balanceafter', 'payload', 'body', 'data', 'authorization', 'password', 'token', 'secret', 'difference',
]);

const MAX_DEPTH = 5;

function redact(value: unknown, depth: number): unknown {
  if (value === null || typeof value !== 'object' || value instanceof Date) return value;
  if (depth >= MAX_DEPTH) return '[truncated]';
  if (Array.isArray(value)) return value.map((v) => redact(v, depth + 1));
  const out: Record<string, unknown> = {};
  for (const [key, v] of Object.entries(value as Record<string, unknown>)) {
    if (v === undefined) continue;
    out[key] = FORBIDDEN_KEYS.has(key.toLowerCase()) ? '[redacted]' : redact(v, depth + 1);
  }
  return out;
}

export function sanitize(fields: LogFields | undefined): LogFields {
  return redact(fields ?? {}, 0) as LogFields;
}

type Level = 'debug' | 'info' | 'warn' | 'error';
const ORDER: Record<Level, number> = { debug: 10, info: 20, warn: 30, error: 40 };

/** One JSON object per line on stdout. Standard fields: ts, level, msg, correlationId, messageId, transactionId, walletId, providerId. */
export class JsonLogger implements Logger {
  constructor(
    private readonly sink: (line: string) => void = (line) => process.stdout.write(line + '\n'),
    private readonly minLevel: Level = (process.env.LOG_LEVEL as Level | undefined) ?? 'info',
    private readonly base: LogFields = { service: 'wager-processor' },
  ) {}

  private write(level: Level, msg: string, fields?: LogFields): void {
    if (ORDER[level] < ORDER[this.minLevel]) return;
    this.sink(JSON.stringify({ ts: new Date().toISOString(), level, msg, ...this.base, ...sanitize(fields) }));
  }

  debug(message: string, fields?: LogFields): void { this.write('debug', message, fields); }
  info(message: string, fields?: LogFields): void { this.write('info', message, fields); }
  warn(message: string, fields?: LogFields): void { this.write('warn', message, fields); }
  error(message: string, fields?: LogFields): void { this.write('error', message, fields); }
}
