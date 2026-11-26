import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { Migrator, loadMigrations } from '../../src/infrastructure/persistence/migrator';
import { MIGRATIONS_DIR, makeDriver, resetDatabase, uuid } from '../support/harness';
import type { SqlDriver } from '../../src/infrastructure/persistence/sql';

let db: SqlDriver;
beforeAll(async () => {
  db = makeDriver();
  await resetDatabase(db);
});
afterAll(() => db.close());

const now = new Date();
async function wallet(balance = '0.00') {
  const id = uuid();
  await db.transaction(async (tx) => {
    await tx.query(`INSERT INTO wallets VALUES ($1,$2,'BRL',0,1,$3,$3)`, [id, uuid(), now]);
  });
  return id;
}
async function expectViolation(promise: Promise<unknown>, pattern: RegExp) {
  let error: unknown;
  try { await promise; } catch (e) { error = e; }
  expect(error).toBeDefined();
  expect(String((error as Error).message)).toMatch(pattern);
}
async function txRow(walletId: string, playerId = uuid(), over: Record<string, string> = {}) {
  const id = uuid();
  await db.query(
    `INSERT INTO wager_transactions (id, provider_id, external_transaction_id, idempotency_key, payload_hash, wallet_id, player_id, round_id, game_id,
       kind, amount, currency, correlation_id, status, created_at)
     VALUES ($1,'p',$2,$3,'h',$4,$5,'r','g',$6,10,'BRL','c','PENDING',$7)`,
    [id, over.ext ?? `e-${id}`, over.key ?? `k-${id}`, walletId, playerId, over.kind ?? 'BET', now],
  );
  return id;
}

describe('migrations', () => {
  test('are versioned and reversible (down then up again)', async () => {
    const m = new Migrator(db, loadMigrations(MIGRATIONS_DIR));
    expect(await m.applied()).toEqual(['0001']);
    expect(await m.down(1)).toEqual(['0001']);
    expect(await m.applied()).toEqual([]);
    const tables = await db.query(`SELECT table_name FROM information_schema.tables WHERE table_schema='public' AND table_name <> 'schema_migrations'`);
    expect(tables).toEqual([]);
    expect(await m.up()).toEqual(['0001']);
    expect(await m.up()).toEqual([]); // idempotent
  });

  test('concurrent migrators on a fresh database apply each migration once', async () => {
    await db.query('DROP SCHEMA public CASCADE');
    await db.query('CREATE SCHEMA public');
    const results = await Promise.all(Array.from({ length: 4 }, () => new Migrator(db, loadMigrations(MIGRATIONS_DIR)).up()));
    expect(results.flat()).toEqual(['0001']);
  });
});

describe('wallet constraints', () => {
  test('balance can never be negative', async () => {
    await expectViolation(db.query(`INSERT INTO wallets VALUES ($1,$2,'BRL',-0.01,1,$3,$3)`, [uuid(), uuid(), now]), /check|balance/i);
  });

  test('one wallet per player+currency', async () => {
    const player = uuid();
    await db.query(`INSERT INTO wallets VALUES ($1,$2,'BRL',0,1,$3,$3)`, [uuid(), player, now]);
    await expectViolation(db.query(`INSERT INTO wallets VALUES ($1,$2,'BRL',0,1,$3,$3)`, [uuid(), player, now]), /wallets_player_currency_uq|unique/i);
    await db.query(`INSERT INTO wallets VALUES ($1,$2,'USD',0,1,$3,$3)`, [uuid(), player, now]); // other currency is fine
  });

  test('balance cannot change without a ledger entry (checked at COMMIT)', async () => {
    const id = await wallet();
    await expectViolation(db.query(`UPDATE wallets SET balance = 50, version = 2 WHERE id = $1`, [id]), /disagrees with its ledger|no ledger/i);
    await expectViolation(db.query(`INSERT INTO wallets VALUES ($1,$2,'BRL',10,1,$3,$3)`, [uuid(), uuid(), now]), /no ledger entries/i);
  });

  test('version moves by +1 exactly when the balance changes', async () => {
    const id = await wallet();
    await expectViolation(db.query(`UPDATE wallets SET version = 2 WHERE id = $1`, [id]), /version can only change together/i);
    await expectViolation(db.query(`UPDATE wallets SET balance = 5, version = 3 WHERE id = $1`, [id]), /exactly 1/i);
  });

  test('wallets cannot be deleted or re-owned', async () => {
    const id = await wallet();
    await expectViolation(db.query(`DELETE FROM wallets WHERE id = $1`, [id]), /cannot be deleted/i);
    await expectViolation(db.query(`UPDATE wallets SET player_id = $2 WHERE id = $1`, [id, uuid()]), /immutable/i);
  });
});

describe('ledger constraints', () => {
  async function entry(walletId: string, txId: string, over: Record<string, unknown> = {}) {
    const p = { dir: 'CREDIT', amount: '10.00', before: '0.00', after: '10.00', version: 2, ...over };
    return db.query(
      `INSERT INTO wallet_ledger_entries (id, wallet_id, transaction_id, direction, amount, currency, balance_before, balance_after, wallet_version, created_at)
       VALUES ($1,$2,$3,$4,$5::numeric,'BRL',$6::numeric,$7::numeric,$8,$9)`,
      [uuid(), walletId, txId, p.dir, p.amount, p.before, p.after, p.version, now],
    );
  }

  test('rejects unbalanced entries (arithmetic enforced by the schema)', async () => {
    const w = await wallet();
    const t = await txRow(w);
    await expectViolation(entry(w, t, { after: '11.00' }), /ledger_balanced|check/i);
    await expectViolation(entry(w, t, { dir: 'DEBIT', before: '0.00', after: '-10.00' }), /check/i);
  });

  test('ledger rows are append-only: UPDATE, DELETE and TRUNCATE are refused', async () => {
    const w = await wallet();
    const t = await txRow(w);
    await db.transaction(async (tx) => {
      await tx.query(`UPDATE wallets SET balance = 10, version = 2 WHERE id = $1`, [w]);
      await tx.query(
        `INSERT INTO wallet_ledger_entries (id, wallet_id, transaction_id, direction, amount, currency, balance_before, balance_after, wallet_version, created_at)
         VALUES ($1,$2,$3,'CREDIT',10,'BRL',0,10,2,$4)`, [uuid(), w, t, now]);
    });
    await expectViolation(db.query(`UPDATE wallet_ledger_entries SET amount = 1 WHERE wallet_id = $1`, [w]), /append-only/i);
    await expectViolation(db.query(`DELETE FROM wallet_ledger_entries WHERE wallet_id = $1`, [w]), /append-only/i);
    await expectViolation(db.query(`TRUNCATE wallet_ledger_entries`), /append-only/i);
  });

  test('chain must continue from the previous balance and version; one entry per wallet+transaction', async () => {
    const w = await wallet();
    const t1 = await txRow(w);
    const t2 = await txRow(w);
    await expectViolation(entry(w, t1, { before: '5.00', after: '15.00' }), /zero balance/i);
    await db.transaction(async (tx) => {
      await tx.query(`UPDATE wallets SET balance = 10, version = 2 WHERE id = $1`, [w]);
      await tx.query(
        `INSERT INTO wallet_ledger_entries (id, wallet_id, transaction_id, direction, amount, currency, balance_before, balance_after, wallet_version, created_at)
         VALUES ($1,$2,$3,'CREDIT',10,'BRL',0,10,2,$4)`, [uuid(), w, t1, now]);
    });
    await expectViolation(entry(w, t2, { before: '99.00', after: '109.00', version: 3 }), /chain broken/i);
    await expectViolation(entry(w, t2, { before: '10.00', after: '20.00', version: 2 }), /chain broken|ledger_wallet_version_uq/i);
    await expectViolation(entry(w, t1, { before: '10.00', after: '20.00', version: 3 }), /ledger_wallet_tx_uq|unique/i);
  });
});

describe('transaction constraints', () => {
  test('idempotency key and (provider, external id) are unique', async () => {
    const w = await wallet();
    await txRow(w, uuid(), { ext: 'E1', key: 'K1' });
    await expectViolation(txRow(w, uuid(), { ext: 'E2', key: 'K1' }), /idempotency_key_uq|unique/i);
    await expectViolation(txRow(w, uuid(), { ext: 'E1', key: 'K2' }), /provider_external_uq|unique/i);
  });

  test('REFUND/ROLLBACK need a reference, BET must not carry one (CHECK)', async () => {
    const w = await wallet();
    await expectViolation(txRow(w, uuid(), { kind: 'REFUND' }), /reference_by_kind|check/i);
  });

  test('terminal transactions cannot change anymore', async () => {
    const w = await wallet();
    const t = await txRow(w);
    await db.query(`UPDATE wager_transactions SET status='REJECTED', failure_code='INSUFFICIENT_FUNDS', observed_balance=0 WHERE id=$1`, [t]);
    await expectViolation(db.query(`UPDATE wager_transactions SET status='PROCESSED', processed_at=now(), observed_balance=0, failure_code=NULL WHERE id=$1`, [t]), /terminal/i);
    await expectViolation(db.query(`DELETE FROM wager_transactions WHERE id=$1`, [t]), /cannot be deleted/i);
  });

  test('a REJECTED/FAILED row must carry a failure code', async () => {
    const w = await wallet();
    const t = await txRow(w);
    await expectViolation(db.query(`UPDATE wager_transactions SET status='REJECTED', observed_balance=0 WHERE id=$1`, [t]), /status_shape|check/i);
  });

  test('a transaction can be reversed at most once (partial unique index)', async () => {
    const w = await wallet();
    const player = uuid();
    const bet = await txRow(w, player);
    const mk = async () => {
      const id = uuid();
      await db.query(
        `INSERT INTO wager_transactions (id, provider_id, external_transaction_id, idempotency_key, payload_hash, wallet_id, player_id, round_id, game_id,
           kind, amount, currency, reference_external_transaction_id, reference_transaction_id, correlation_id, status, processed_at, observed_balance, created_at)
         VALUES ($1,'p',$2,$2,'h',$3,$4,'r','g','REFUND',10,'BRL','x',$5,'c','PROCESSED',now(),0,$6)`, [id, `r-${id}`, w, player, bet, now]);
    };
    await mk();
    await expectViolation(mk(), /single_reversal_uq|unique/i);
  });
});

describe('inbox / outbox', () => {
  test('inbox is unique per (consumer, message)', async () => {
    await db.query(`INSERT INTO inbox_messages VALUES ('c','m1','h',now(),NULL)`);
    await expectViolation(db.query(`INSERT INTO inbox_messages VALUES ('c','m1','h',now(),NULL)`), /unique|pkey/i);
    await db.query(`INSERT INTO inbox_messages VALUES ('other','m1','h',now(),NULL)`);
  });
});
