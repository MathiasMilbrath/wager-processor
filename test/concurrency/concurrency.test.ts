import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { join } from 'node:path';
import { OutboxPublisher } from '../../src/application/outbox-publisher';
import type { EventPublisher } from '../../src/application/ports';
import type { OutboxMessage } from '../../src/domain';
import { FailureCode, WagerTransactionKind as K, WagerTransactionStatus as S } from '../../src/domain';
import {
  TEST_DATABASE_URL, assertBalanceMatchesLedger, brl, collectingMetrics, command, http, makeDriver, makeHarness, openWallet, resetDatabase, scalar, uuid, type Harness,
} from '../support/harness';

let h: Harness;
const metrics = collectingMetrics();
beforeAll(async () => {
  const driver = makeDriver(60);
  await resetDatabase(driver);
  h = makeHarness(driver, { metrics });
});
afterAll(() => h.driver.close());

const INSTANCE = join(import.meta.dir, '..', 'support', 'instance.ts');
async function runInstance(wallet: { id: string; playerId: string }, count: number, amount: string, prefix: string, env: Record<string, string> = {}) {
  const proc = Bun.spawn(['bun', 'run', INSTANCE, wallet.id, wallet.playerId, String(count), amount, prefix], {
    env: { ...process.env, TEST_DATABASE_URL, ...env }, stdout: 'pipe', stderr: 'pipe',
  });
  const [out, err, code] = await Promise.all([new Response(proc.stdout).text(), new Response(proc.stderr).text(), proc.exited]);
  return { out, err, code, signal: proc.signalCode };
}
/** The instance really died (SIGKILL) before finishing. Windows has no POSIX signals: the kill shows up as a non-zero exit code. */
const wasKilled = (r: { code: number; signal: unknown; out: string }) =>
  !r.out.includes('"summary"') && (r.signal === 'SIGKILL' || (process.platform === 'win32' && r.code !== 0));
const balance = async (id: string) => (await h.queries.getWallet(id)).balance.amount;
const countTx = (walletId: string, status: string) =>
  scalar<number>(h.driver, `SELECT count(*)::int FROM wager_transactions WHERE wallet_id=$1 AND kind='BET' AND status=$2`, [walletId, status]);
const debits = (walletId: string) => scalar<number>(h.driver, `SELECT count(*)::int FROM wallet_ledger_entries WHERE wallet_id=$1 AND direction='DEBIT'`, [walletId]);

describe('mandatory scenario (§8)', () => {
  test('balance 100.00, two simultaneous 80.00 bets: one PROCESSED, one REJECTED, balance 20.00, one DEBIT', async () => {
    for (let round = 0; round < 25; round++) { // repeat: races are probabilistic
      const w = await openWallet(h, '100.00');
      const [a, b] = await Promise.all([
        h.engine.submit(command(w, { kind: K.Bet, money: brl('80.00') }), http()),
        h.engine.submit(command(w, { kind: K.Bet, money: brl('80.00') }), http()),
      ]);
      expect([a.status, b.status].sort()).toEqual([S.Processed, S.Rejected]);
      expect([a, b].find((r) => r.status === S.Rejected)?.failureCode).toBe(FailureCode.InsufficientFunds);
      expect(await balance(w.id)).toBe('20.00');
      expect(await debits(w.id)).toBe(1);
      await assertBalanceMatchesLedger(h.driver, w.id);
    }
  });
});

describe('idempotency under parallelism', () => {
  test('the same bet sent 50 times in parallel debits exactly once', async () => {
    const w = await openWallet(h, '100.00');
    const cmd = command(w, { kind: K.Bet, money: brl('30.00') });
    const results = await Promise.all(Array.from({ length: 50 }, () => h.engine.submit(cmd, http())));
    expect(new Set(results.map((r) => r.transactionId)).size).toBe(1);
    expect(results.filter((r) => !r.idempotentReplay)).toHaveLength(1);
    expect(results.every((r) => r.status === S.Processed && r.balance?.amount === '70.00')).toBe(true);
    expect(await balance(w.id)).toBe('70.00');
    expect(await debits(w.id)).toBe(1);
    await assertBalanceMatchesLedger(h.driver, w.id);
  });

  test('the same SQS message (same messageId) consumed 30x in parallel debits once', async () => {
    const w = await openWallet(h, '100.00');
    const cmd = command(w, { kind: K.Bet, money: brl('10.00') });
    const ctx = { correlationId: 'c', source: 'SQS' as const, inbox: { consumerName: 'wager-consumer', messageId: `m-${uuid()}`, payloadHash: 'h' } };
    await Promise.all(Array.from({ length: 30 }, () => h.engine.submit(cmd, ctx)));
    expect(await balance(w.id)).toBe('90.00');
    expect(await scalar<number>(h.driver, `SELECT count(*)::int FROM inbox_messages WHERE message_id=$1`, [ctx.inbox.messageId])).toBe(1);
  });

  test('50 parallel requests, same key, different payloads: exactly one wins, the rest conflict', async () => {
    const w = await openWallet(h, '1000.00');
    const base = command(w, { kind: K.Bet });
    const results = await Promise.allSettled(
      Array.from({ length: 50 }, (_, i) => h.engine.submit({ ...base, money: brl(`${i + 1}.00`) }, http())));
    expect(results.filter((r) => r.status === 'fulfilled' && !r.value.idempotentReplay)).toHaveLength(1);
    expect(await debits(w.id)).toBe(1);
    await assertBalanceMatchesLedger(h.driver, w.id);
  });
});

describe('hot wallet', () => {
  test('200 parallel bets of 1.00 against 60.00: exactly 60 processed, 140 rejected, never negative', async () => {
    const w = await openWallet(h, '60.00');
    const results = await Promise.all(Array.from({ length: 200 }, () => h.engine.submit(command(w, { kind: K.Bet, money: brl('1.00') }), http())));
    expect(results.filter((r) => r.status === S.Processed)).toHaveLength(60);
    expect(results.filter((r) => r.status === S.Rejected && r.failureCode === FailureCode.InsufficientFunds)).toHaveLength(140);
    expect(await balance(w.id)).toBe('0.00');
    expect(await debits(w.id)).toBe(60);
    expect((await h.queries.getWallet(w.id)).version).toBe(61);
    await assertBalanceMatchesLedger(h.driver, w.id);
  });

  test('parallel mixed BET/WIN keeps ledger == balance', async () => {
    const w = await openWallet(h, '500.00');
    await Promise.all(Array.from({ length: 120 }, (_, i) =>
      h.engine.submit(command(w, i % 3 === 0 ? { kind: K.Win, money: brl('7.25') } : { kind: K.Bet, money: brl('3.10') }), http())));
    await assertBalanceMatchesLedger(h.driver, w.id);
    expect((await h.queries.reconcile(w.id)).consistent).toBe(true);
  });
});

describe('different wallets in parallel', () => {
  test('40 wallets x 5 bets, all independent and correct', async () => {
    const wallets = await Promise.all(Array.from({ length: 40 }, () => openWallet(h, '50.00')));
    await Promise.all(wallets.flatMap((w) => Array.from({ length: 5 }, () => h.engine.submit(command(w, { kind: K.Bet, money: brl('10.00') }), http()))));
    for (const w of wallets) expect(await balance(w.id)).toBe('0.00');
    await assertBalanceMatchesLedger(h.driver);
  });

  test('a locked hot wallet does not block another wallet (no global lock)', async () => {
    const hot = await openWallet(h, '100.00');
    const other = await openWallet(h, '100.00');
    let release!: () => void;
    const held = new Promise<void>((r) => (release = r));
    const holder = h.uow.run(async (tx) => {
      await tx.wallets.findByIdForUpdate(hot.id); // keep the row lock
      await held;
    });
    await new Promise((r) => setTimeout(r, 50));
    try {
      const started = performance.now();
      const r = await h.engine.submit(command(other, { kind: K.Bet, money: brl('1.00') }), http());
      expect(r.status).toBe(S.Processed);
      expect(performance.now() - started).toBeLessThan(500);
    } finally {
      release();
      await holder;
    }
  });

  test('lock timeout surfaces as a TRANSIENT error and counts a lock conflict (safe to retry)', async () => {
    const fast = makeHarness(h.driver, { metrics, lockTimeoutMs: 100 });
    const w = await openWallet(h, '100.00');
    let release!: () => void;
    const held = new Promise<void>((r) => (release = r));
    const holder = h.uow.run(async (tx) => { await tx.wallets.findByIdForUpdate(w.id); await held; });
    await new Promise((r) => setTimeout(r, 50));
    const cmd = command(w, { kind: K.Bet, money: brl('5.00') });
    try {
      await expect(fast.engine.submit(cmd, http())).rejects.toMatchObject({ code: 'TRANSIENT_INFRASTRUCTURE_ERROR', kind: 'lock_timeout' });
      expect(metrics.counters.get('wager_lock_conflicts_total{"kind":"lock_timeout"}')).toBeGreaterThanOrEqual(1);
    } finally {
      release();
      await holder;
    }
    expect((await h.engine.submit(cmd, http())).status).toBe(S.Processed); // the retry succeeds, no trace of the failed attempt
    expect(await balance(w.id)).toBe('95.00');
  });
});

describe('multiple OS processes (3 instances)', () => {
  test('3 processes race on ONE wallet with overlapping idempotency keys: no duplicate debit, never negative', async () => {
    const w = await openWallet(h, '100.00');
    // each process sends the same 150 keys (all 1.00): 150 distinct bets for a 100.00 wallet, delivered 3 times each
    const runs = await Promise.all([1, 2, 3].map(() => runInstance(w, 150, '1.00', 'shared')));
    for (const r of runs) expect({ code: r.code, err: r.err.slice(0, 300) }).toEqual({ code: 0, err: '' });
    expect(await countTx(w.id, 'PROCESSED')).toBe(100);
    expect(await countTx(w.id, 'REJECTED')).toBe(50);
    expect(await balance(w.id)).toBe('0.00');
    expect(await debits(w.id)).toBe(100);
    await assertBalanceMatchesLedger(h.driver, w.id);
  }, 120_000);

  test('3 processes on distinct wallets in parallel', async () => {
    const ws = await Promise.all([1, 2, 3].map(() => openWallet(h, '100.00')));
    const runs = await Promise.all(ws.map((w, i) => runInstance(w, 50, '2.00', `d${i}`)));
    runs.forEach((r) => expect(r.code).toBe(0));
    for (const w of ws) expect(await balance(w.id)).toBe('0.00');
    await assertBalanceMatchesLedger(h.driver);
  }, 120_000);

  test('worker SIGKILLed AFTER commit and BEFORE ack: redelivery does not duplicate the debit', async () => {
    const w = await openWallet(h, '100.00');
    const crashed = await runInstance(w, 1, '30.00', 'crash', { CRASH_AFTER_COMMIT: '1' });
    expect(wasKilled(crashed)).toBe(true); // really died; the "ack" never happened
    expect(await balance(w.id)).toBe('70.00'); // ...but the commit survived
    const redelivery = await runInstance(w, 1, '30.00', 'crash'); // broker redelivers the same message
    expect(redelivery.code).toBe(0);
    expect(redelivery.out).toContain('PROCESSED+replay');
    expect(await balance(w.id)).toBe('70.00');
    expect(await debits(w.id)).toBe(1);
    await assertBalanceMatchesLedger(h.driver, w.id);
  }, 60_000);

  test('service killed mid-flight, restarted, and the work re-delivered: final state is exact', async () => {
    const w = await openWallet(h, '1000.00');
    const dying = runInstance(w, 400, '1.00', 'restart', { CRASH_AFTER_COMMIT: '150' }); // dies somewhere in the middle
    expect(wasKilled(await dying)).toBe(true);
    const midway = await countTx(w.id, 'PROCESSED');
    expect(midway).toBeGreaterThanOrEqual(150);
    expect(midway).toBeLessThanOrEqual(400);
    const [a, b, c] = await Promise.all([1, 2, 3].map(() => runInstance(w, 400, '1.00', 'restart'))); // 3 fresh instances finish the job
    for (const r of [a, b, c]) expect(r.code).toBe(0);
    expect(await countTx(w.id, 'PROCESSED')).toBe(400);
    expect(await balance(w.id)).toBe('600.00');
    expect(await debits(w.id)).toBe(400);
    await assertBalanceMatchesLedger(h.driver, w.id);
  }, 120_000);
});

describe('out-of-order delivery in parallel', () => {
  test('ROLLBACK and REFUND arrive before their references, concurrently, then everything settles', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet, money: brl('20.00') });
    const refund = command(w, { kind: K.Refund, money: brl('20.00'), referenceExternalTransactionId: bet.externalTransactionId });
    const win = command(w, { kind: K.Win, money: brl('15.00') });
    const rollback = command(w, { kind: K.Rollback, money: brl('15.00'), referenceExternalTransactionId: win.externalTransactionId });
    const [pRefund, pRollback] = await Promise.all([h.engine.submit(refund, http()), h.engine.submit(rollback, http())]);
    expect([pRefund.status, pRollback.status]).toEqual([S.PendingReference, S.PendingReference]);
    await Promise.all([h.engine.submit(bet, http()), h.engine.submit(win, http())]);
    await h.driver.query(`UPDATE wager_transactions SET next_reference_attempt_at = now() WHERE wallet_id=$1 AND status='PENDING_REFERENCE'`, [w.id]);
    const due = await h.uow.run((tx) => tx.transactions.findDueForReferenceRetry(10));
    // three instances of the worker racing over the same due rows
    await Promise.all([1, 2, 3].flatMap(() => due.filter((d) => d.walletId === w.id).map((d) => h.engine.retryPendingReference(d.id, d.walletId))));
    expect((await h.queries.transactionById(pRefund.transactionId)).status).toBe(S.Processed);
    expect((await h.queries.transactionById(pRollback.transactionId)).status).toBe(S.Processed);
    expect(await balance(w.id)).toBe('100.00'); // 100 -20 +20 +15 -15
    expect(await scalar<number>(h.driver, `SELECT count(*)::int FROM wallet_ledger_entries WHERE wallet_id=$1`, [w.id])).toBe(5); // opening + 4, each exactly once
    await assertBalanceMatchesLedger(h.driver, w.id);
  });
});

describe('transactional outbox with concurrent publishers', () => {
  function recorder(failAfter?: number): EventPublisher & { sent: string[] } {
    const sent: string[] = [];
    return {
      sent,
      async publish(m: OutboxMessage) {
        if (failAfter !== undefined && sent.length >= failAfter) throw new Error('broker down');
        await new Promise((r) => setTimeout(r, 1));
        sent.push(m.id);
      },
    };
  }
  const pending = () => scalar<number>(h.driver, `SELECT count(*)::int FROM outbox_messages WHERE published_at IS NULL`);

  async function drain(p: OutboxPublisher) {
    for (let i = 0; i < 200; i++) if ((await p.publishBatch()).published === 0) return;
  }

  test('three publishers on the same outbox publish every event exactly once (SKIP LOCKED)', async () => {
    await h.driver.query(`UPDATE outbox_messages SET published_at = now() WHERE published_at IS NULL`);
    const w = await openWallet(h, '10000.00');
    await Promise.all(Array.from({ length: 150 }, () => h.engine.submit(command(w, { kind: K.Bet, money: brl('1.00') }), http())));
    const total = await pending();
    expect(total).toBeGreaterThanOrEqual(300);
    const recs = [recorder(), recorder(), recorder()];
    await Promise.all(recs.map((r) => drain(new OutboxPublisher(h.uow, r, { batchSize: 10 }))));
    const all = recs.flatMap((r) => r.sent);
    expect(all).toHaveLength(total);
    expect(new Set(all).size).toBe(total); // no event published twice
    expect(await pending()).toBe(0);
    expect(recs.filter((r) => r.sent.length > 0).length).toBeGreaterThan(1); // work really was shared
  }, 60_000);

  test('publisher dies after the broker accepted but before COMMIT: another instance takes over; duplicates are possible but nothing is lost', async () => {
    await h.driver.query(`UPDATE outbox_messages SET published_at = now() WHERE published_at IS NULL`);
    const w = await openWallet(h, '100.00');
    for (let i = 0; i < 5; i++) await h.engine.submit(command(w, { kind: K.Bet, money: brl('1.00') }), http());
    const total = await pending();
    const sent: string[] = [];
    const dying: EventPublisher = {
      async publish(m) {
        sent.push(m.id);
        if (sent.length === 3) throw Object.assign(new Error('process died'), { fatal: true });
      },
    };
    // A fatal error thrown out of the transaction callback = the process dying: the transaction rolls back.
    const crashing = new OutboxPublisher(
      { run: (fn) => h.uow.run(async (tx) => { const r = await fn(tx); throw new Error('killed before commit'); void r; }) }, dying, { batchSize: 50 });
    await expect(crashing.publishBatch()).rejects.toThrow('killed before commit');
    expect(await pending()).toBe(total); // nothing marked published: the commit never happened
    const survivor = recorder();
    await drain(new OutboxPublisher(h.uow, survivor, { batchSize: 50 }));
    expect(await pending()).toBe(0);
    expect(new Set(survivor.sent).size).toBe(total);
    expect(new Set([...sent, ...survivor.sent]).size).toBe(total); // consumers dedupe by eventId
  });

  test('broker outage: failures back off and nothing is lost; publishing resumes afterwards', async () => {
    await h.driver.query(`UPDATE outbox_messages SET published_at = now() WHERE published_at IS NULL`);
    const w = await openWallet(h, '100.00');
    await h.engine.submit(command(w, { kind: K.Bet }), http());
    const total = await pending();
    const down = recorder(0);
    const r1 = await new OutboxPublisher(h.uow, down, { batchSize: 50, metrics }).publishBatch();
    expect(r1).toEqual({ published: 0, failed: total });
    expect(await pending()).toBe(total);
    expect(await scalar<number>(h.driver, `SELECT min(attempts)::int FROM outbox_messages WHERE published_at IS NULL`)).toBe(1);
    expect((await new OutboxPublisher(h.uow, recorder(), { batchSize: 50 }).publishBatch()).published).toBe(0); // backoff: not due yet
    await h.driver.query(`UPDATE outbox_messages SET next_attempt_at = now() WHERE published_at IS NULL`);
    const up = recorder();
    expect((await new OutboxPublisher(h.uow, up, { batchSize: 50 }).publishBatch()).published).toBe(total);
  });

  test('outbox lag gauge reflects the oldest unpublished event', async () => {
    await h.driver.query(`UPDATE outbox_messages SET published_at = now() WHERE published_at IS NULL`);
    const p = new OutboxPublisher(h.uow, recorder(), { batchSize: 10, metrics });
    expect(await p.refreshLag()).toBe(0);
    const w = await openWallet(h, '1.00');
    await new Promise((r) => setTimeout(r, 1100));
    expect(await p.refreshLag()).toBeGreaterThanOrEqual(1);
    expect(w.id).toBeDefined();
  });
});
