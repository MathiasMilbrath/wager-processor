import { join } from 'node:path';
import { BunSqlDriver } from '../../src/infrastructure/persistence/bun-sql-driver';
import { Migrator, loadMigrations } from '../../src/infrastructure/persistence/migrator';
import { MikroORM } from '@mikro-orm/postgresql';
import { ormOptions } from '../../src/infrastructure/persistence/mikro-orm.config';
import { MikroOrmUnitOfWork } from '../../src/infrastructure/persistence/orm/orm-unit-of-work';
import type { SqlDriver } from '../../src/infrastructure/persistence/sql';
import { WagerEngine, type EngineOptions } from '../../src/application/wager-engine';
import { WagerQueries } from '../../src/application/queries';
import type { SubmitWagerTransactionCommand, SubmitContext } from '../../src/application/commands';
import { Money, WagerTransactionKind } from '../../src/domain';
import type { FaultInjector, Metrics } from '../../src/application/ports';

export const TEST_DATABASE_URL = process.env.TEST_DATABASE_URL ?? 'postgres://wager:wager@localhost:5432/wager_test';
export const MIGRATIONS_DIR = join(import.meta.dir, '..', '..', 'migrations');

/**
 * Independent SQL client (Bun.sql) for migrations and for the tests' own assertions: what the tests read is observed
 * through a different connection pool than the one the application writes with.
 */
export function makeDriver(max = 20): BunSqlDriver {
  return new BunSqlDriver(TEST_DATABASE_URL, max);
}

/** The application's persistence stack, exactly as in production: MikroORM + EntitySchema mapping + ORM repositories. */
const orms = new Set<MikroORM>();
let sharedOrm: MikroORM | undefined;
export function makeOrm(poolMax = Number(process.env.TEST_ORM_POOL ?? 40)): MikroORM {
  const orm = MikroORM.initSync(ormOptions(TEST_DATABASE_URL, poolMax));
  orms.add(orm);
  return orm;
}
export async function closeOrms(): Promise<void> {
  await Promise.all([...orms].map((o) => o.close()));
  orms.clear();
  sharedOrm = undefined;
}

/** Drops everything and re-applies the migrations: every test file starts from the real schema. */
export async function resetDatabase(driver: SqlDriver): Promise<void> {
  await driver.query('DROP SCHEMA public CASCADE');
  await driver.query('CREATE SCHEMA public');
  await new Migrator(driver, loadMigrations(MIGRATIONS_DIR)).up();
}

export interface Harness {
  driver: SqlDriver;
  orm: MikroORM;
  uow: MikroOrmUnitOfWork;
  engine: WagerEngine;
  queries: WagerQueries;
}

export function makeHarness(driver: SqlDriver, opts: { faults?: FaultInjector; metrics?: Metrics; engine?: EngineOptions; lockTimeoutMs?: number; orm?: MikroORM } = {}): Harness {
  const orm = opts.orm ?? (sharedOrm ??= makeOrm());
  const uow = new MikroOrmUnitOfWork(orm, { faults: opts.faults, metrics: opts.metrics, lockTimeoutMs: opts.lockTimeoutMs ?? 10_000 });
  const engine = new WagerEngine(uow, { metrics: opts.metrics, ...opts.engine });
  return { driver, orm, uow, engine, queries: new WagerQueries(uow, { metrics: opts.metrics }) };
}

export const brl = (amount: string): Money => Money.from({ amount, currency: 'BRL' });
export const uuid = (): string => crypto.randomUUID();

export interface TestWallet {
  id: string;
  playerId: string;
}

export async function openWallet(h: Harness, balance = '100.00', currency = 'BRL'): Promise<TestWallet> {
  const playerId = uuid();
  const w = await h.engine.createWallet({ playerId, initialBalance: Money.from({ amount: balance, currency }) }, `corr-${playerId}`);
  return { id: w.id, playerId };
}

let seq = 0;
export function command(w: TestWallet, over: Partial<SubmitWagerTransactionCommand> & { kind: WagerTransactionKind }): SubmitWagerTransactionCommand {
  const externalTransactionId = over.externalTransactionId ?? `ext-${Date.now()}-${++seq}-${Math.random().toString(36).slice(2, 8)}`;
  return {
    providerId: 'provider-a',
    externalTransactionId,
    idempotencyKey: over.idempotencyKey ?? `provider-a:${externalTransactionId}`,
    playerId: w.playerId,
    walletId: w.id,
    roundId: 'round-1',
    gameId: 'fortune-chimp',
    money: brl('10.00'),
    ...over,
  };
}

export const http = (correlationId = uuid()): SubmitContext => ({ correlationId, source: 'HTTP' });

/** The invariant every test ends with: wallet.balance == balance rebuilt from the ledger (and the chain is unbroken). */
export async function assertBalanceMatchesLedger(driver: SqlDriver, walletId?: string): Promise<void> {
  const rows = await driver.query(
    `SELECT w.id::text AS id, w.balance::text AS stored,
            COALESCE((SELECT SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE -amount END) FROM wallet_ledger_entries WHERE wallet_id = w.id), 0)::text AS calc,
            COALESCE((SELECT balance_after FROM wallet_ledger_entries WHERE wallet_id = w.id ORDER BY wallet_version DESC LIMIT 1), 0)::text AS last_after
     FROM wallets w ${walletId ? 'WHERE w.id = $1' : ''}`,
    walletId ? [walletId] : [],
  );
  for (const r of rows) {
    if (r.stored !== r.calc || r.stored !== r.last_after) {
      throw new Error(`INVARIANT BROKEN wallet ${r.id}: stored=${r.stored} ledger=${r.calc} lastEntry=${r.last_after}`);
    }
  }
}

export async function scalar<T = string>(driver: SqlDriver, text: string, params: unknown[] = []): Promise<T> {
  const rows = await driver.query(text, params);
  return Object.values(rows[0] ?? {})[0] as T;
}

export function collectingMetrics(): Metrics & { counters: Map<string, number> } {
  const counters = new Map<string, number>();
  const key = (n: string, l?: Record<string, string>) => `${n}${l && Object.keys(l).length ? JSON.stringify(l) : ''}`;
  return {
    counters,
    inc: (n, l, v = 1) => void counters.set(key(n, l), (counters.get(key(n, l)) ?? 0) + v),
    set: (n, v, l) => void counters.set(key(n, l), v),
    observe: () => undefined,
  };
}
