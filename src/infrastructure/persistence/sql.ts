import { TransientInfrastructureError, type TransientKind } from '../../application/errors';
import type { Metrics } from '../../application/ports';

export type Row = Record<string, unknown>;

/** The only thing repositories know about the database: parametrized SQL with $1..$n placeholders. */
export interface SqlExecutor {
  query<T extends Row = Row>(text: string, params?: unknown[]): Promise<T[]>;
}

/** A pool that can open ONE transaction at a time on a dedicated connection. Implemented over MikroORM (production) and Bun.sql. */
export interface SqlDriver extends SqlExecutor {
  transaction<T>(fn: (tx: SqlExecutor) => Promise<T>): Promise<T>;
  ping(): Promise<void>;
  close(): Promise<void>;
}

/** SQLSTATE -> transient kind. Everything not listed is a permanent (programming / data) error. */
const TRANSIENT_SQLSTATE: Record<string, TransientKind> = {
  '55P03': 'lock_timeout',
  '40P01': 'deadlock',
  '40001': 'serialization',
  '53300': 'unavailable', // too_many_connections
  '57P01': 'connection', // admin_shutdown
  '57P02': 'connection', // crash_shutdown
  '57P03': 'unavailable', // cannot_connect_now
  '08000': 'connection',
  '08001': 'connection',
  '08003': 'connection',
  '08006': 'connection',
};

const TRANSIENT_NODE_CODES = new Set(['ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'EPIPE', 'ENOTFOUND', 'ConnectionClosed', 'ERR_POSTGRES_CONNECTION_CLOSED', 'ERR_POSTGRES_CONNECTION_TIMEOUT', 'ERR_POSTGRES_IDLE_TIMEOUT']);

const SQLSTATE_RE = /^[0-9A-Z]{5}$/;

/** SQLSTATE of a driver error: node-postgres/MikroORM put it in `code`, Bun.sql in `errno` (its `code` is generic). */
export function sqlStateOf(error: unknown): string | undefined {
  const e = error as { code?: unknown; errno?: unknown; sqlState?: unknown } | null;
  if (!e || typeof e !== 'object') return undefined;
  for (const candidate of [e.sqlState, e.errno, e.code]) {
    if (typeof candidate === 'string' && SQLSTATE_RE.test(candidate) && /\d/.test(candidate)) return candidate;
  }
  return typeof e.code === 'string' ? e.code : undefined;
}

/** MikroORM wraps driver errors into typed exceptions; recognise them by name as a second line of defence. */
const TRANSIENT_EXCEPTION_NAMES: Record<string, TransientKind> = {
  LockWaitTimeoutException: 'lock_timeout',
  DeadlockException: 'deadlock',
  ConnectionException: 'connection',
};

export function classifyDbError(error: unknown): TransientKind | undefined {
  if (error instanceof TransientInfrastructureError) return error.kind;
  const named = TRANSIENT_EXCEPTION_NAMES[(error as { name?: string } | null)?.name ?? ''];
  if (named) return named;
  const code = sqlStateOf(error);
  if (code === undefined) return undefined;
  if (TRANSIENT_SQLSTATE[code]) return TRANSIENT_SQLSTATE[code];
  if (code.startsWith('08')) return 'connection';
  if (TRANSIENT_NODE_CODES.has(code)) return 'connection';
  return undefined;
}

/** Converts driver errors into TransientInfrastructureError when retrying is expected to help; counts lock conflicts. */
export function toApplicationError(error: unknown, metrics?: Metrics): unknown {
  const kind = classifyDbError(error);
  if (kind === undefined) return error;
  if (kind === 'lock_timeout' || kind === 'deadlock' || kind === 'serialization' || kind === 'version_conflict') {
    metrics?.inc('wager_lock_conflicts_total', { kind });
  }
  if (error instanceof TransientInfrastructureError) return error;
  return new TransientInfrastructureError(`database ${kind}: ${(error as Error)?.message ?? 'unknown'}`, kind, error);
}

export function str(row: Row, key: string): string {
  const v = row[key];
  if (typeof v !== 'string') throw new Error(`column ${key} expected string, got ${typeof v}`);
  return v;
}

export function int(row: Row, key: string): number {
  return Number(row[key]);
}
