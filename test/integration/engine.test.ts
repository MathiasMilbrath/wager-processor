import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { FailureCode, Money, WagerTransactionKind as K, WagerTransactionStatus as S } from '../../src/domain';
import { IdempotencyConflictError, WalletAlreadyExistsError, WalletNotFoundError } from '../../src/application/errors';
import {
  assertBalanceMatchesLedger, brl, collectingMetrics, command, http, makeDriver, makeHarness, openWallet, resetDatabase, scalar, uuid, type Harness,
} from '../support/harness';

let h: Harness;
const metrics = collectingMetrics();
beforeAll(async () => {
  const driver = makeDriver();
  await resetDatabase(driver);
  h = makeHarness(driver, { metrics, engine: { referencePolicy: { maxAttempts: 3, baseDelayMs: 1, maxDelayMs: 5 } } });
});
afterAll(() => h.driver.close());

const balanceOf = async (id: string) => (await h.queries.getWallet(id)).balance.amount;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('wallet creation', () => {
  test('creates with an OPENING transaction and a matching CREDIT ledger entry', async () => {
    const w = await openWallet(h, '1000.00');
    const page = await h.queries.ledger(w.id, undefined, 10);
    expect(page.items).toHaveLength(1);
    expect(page.items[0]).toMatchObject({ direction: 'CREDIT', money: { amount: '1000.00' }, balanceBefore: { amount: '0.00' }, balanceAfter: { amount: '1000.00' }, walletVersion: 1 });
    expect(await scalar(h.driver, `SELECT kind FROM wager_transactions WHERE id=$1`, [page.items[0]!.transactionId])).toBe('OPENING');
    expect((await h.queries.getWallet(w.id)).version).toBe(1);
    await assertBalanceMatchesLedger(h.driver, w.id);
  });

  test('zero balance creates no OPENING and no ledger entry', async () => {
    const w = await openWallet(h, '0.00');
    expect((await h.queries.ledger(w.id, undefined, 10)).items).toHaveLength(0);
    expect(await balanceOf(w.id)).toBe('0.00');
  });

  test('duplicate player+currency is a conflict; another currency is allowed', async () => {
    const w = await openWallet(h);
    await expect(h.engine.createWallet({ playerId: w.playerId, initialBalance: brl('1.00') }, 'c')).rejects.toBeInstanceOf(WalletAlreadyExistsError);
    await expect(h.engine.createWallet({ playerId: w.playerId, initialBalance: brl('5.00') }, 'c')).rejects.toBeInstanceOf(WalletAlreadyExistsError);
    const usd = await openWallet(h, '1.00', 'USD').catch(() => undefined);
    expect(usd).toBeDefined();
  });
});

describe('BET / WIN / LOSS', () => {
  test('BET debits, WIN credits, LOSS only records', async () => {
    const w = await openWallet(h, '100.00');
    const bet = await h.engine.submit(command(w, { kind: K.Bet, money: brl('30.00') }), http());
    expect(bet).toMatchObject({ status: S.Processed, balance: { amount: '70.00' }, idempotentReplay: false });
    const win = await h.engine.submit(command(w, { kind: K.Win, money: brl('50.00') }), http());
    expect(win.balance?.amount).toBe('120.00');
    const loss = await h.engine.submit(command(w, { kind: K.Loss, money: brl('30.00') }), http());
    expect(loss).toMatchObject({ status: S.Processed, balance: { amount: '120.00' } });
    const items = (await h.queries.ledger(w.id, undefined, 50)).items;
    expect(items.map((i): string => i.direction)).toEqual(['CREDIT', 'DEBIT', 'CREDIT']); // no entry for LOSS
    expect((await h.queries.getWallet(w.id)).version).toBe(3); // opening(1) + bet + win; LOSS did not bump it
    await assertBalanceMatchesLedger(h.driver, w.id);
  });

  test('BET without funds is REJECTED with INSUFFICIENT_FUNDS, no ledger entry, balance intact', async () => {
    const w = await openWallet(h, '10.00');
    const r = await h.engine.submit(command(w, { kind: K.Bet, money: brl('10.01') }), http());
    expect(r).toMatchObject({ status: S.Rejected, failureCode: FailureCode.InsufficientFunds, resolution: 'RESUBMIT_AS_NEW_TRANSACTION', balance: { amount: '10.00' } });
    expect((await h.queries.ledger(w.id, undefined, 10)).items).toHaveLength(1);
    await assertBalanceMatchesLedger(h.driver, w.id);
  });

  test('WIN referencing the BET of the same round is validated against it', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet, money: brl('10.00') });
    await h.engine.submit(bet, http());
    const ok = await h.engine.submit(command(w, { kind: K.Win, money: brl('25.00'), referenceExternalTransactionId: bet.externalTransactionId }), http());
    expect(ok.status).toBe(S.Processed);
    const wrongRound = await h.engine.submit(
      command(w, { kind: K.Win, money: brl('25.00'), roundId: 'other', referenceExternalTransactionId: bet.externalTransactionId }), http());
    expect(wrongRound).toMatchObject({ status: S.Rejected, failureCode: FailureCode.ReferenceMismatch });
  });

  test('player or currency different from the wallet is rejected and auditable', async () => {
    const w = await openWallet(h, '100.00');
    const other = await h.engine.submit(command({ ...w, playerId: uuid() }, { kind: K.Bet }), http());
    expect(other.failureCode).toBe(FailureCode.PlayerMismatch);
    const usd = await h.engine.submit(command(w, { kind: K.Bet, money: Money.from({ amount: '1.00', currency: 'USD' }) }), http());
    expect(usd.failureCode).toBe(FailureCode.CurrencyMismatch);
    expect(await balanceOf(w.id)).toBe('100.00');
  });

  test('unknown wallet is a permanent not-found and persists nothing', async () => {
    const ghost = { id: uuid(), playerId: uuid() };
    const cmd = command(ghost, { kind: K.Bet });
    await expect(h.engine.submit(cmd, http())).rejects.toBeInstanceOf(WalletNotFoundError);
    expect(await scalar<number>(h.driver, `SELECT count(*)::int FROM wager_transactions WHERE idempotency_key=$1`, [cmd.idempotencyKey])).toBe(0);
  });
});

describe('REFUND / ROLLBACK', () => {
  test('REFUND credits the bet back, once', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet, money: brl('40.00') });
    await h.engine.submit(bet, http());
    const refund = command(w, { kind: K.Refund, money: brl('40.00'), referenceExternalTransactionId: bet.externalTransactionId });
    expect((await h.engine.submit(refund, http())).balance?.amount).toBe('100.00');
    const again = await h.engine.submit(command(w, { kind: K.Refund, money: brl('40.00'), referenceExternalTransactionId: bet.externalTransactionId }), http());
    expect(again).toMatchObject({ status: S.Rejected, failureCode: FailureCode.AlreadyReversed, resolution: 'GIVE_UP' });
    await assertBalanceMatchesLedger(h.driver, w.id);
  });

  test('ROLLBACK after REFUND of the same BET is also blocked (a reference is reverted once, by any kind)', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet, money: brl('40.00') });
    await h.engine.submit(bet, http());
    await h.engine.submit(command(w, { kind: K.Refund, money: brl('40.00'), referenceExternalTransactionId: bet.externalTransactionId }), http());
    const rb = await h.engine.submit(command(w, { kind: K.Rollback, money: brl('40.00'), referenceExternalTransactionId: bet.externalTransactionId }), http());
    expect(rb.failureCode).toBe(FailureCode.AlreadyReversed);
    expect(await balanceOf(w.id)).toBe('100.00');
  });

  test('REFUND may only reference a BET', async () => {
    const w = await openWallet(h, '100.00');
    const win = command(w, { kind: K.Win, money: brl('5.00') });
    await h.engine.submit(win, http());
    const r = await h.engine.submit(command(w, { kind: K.Refund, money: brl('5.00'), referenceExternalTransactionId: win.externalTransactionId }), http());
    expect(r.failureCode).toBe(FailureCode.InvalidReferenceKind);
  });

  test('ROLLBACK inverts BET (credit), WIN (debit) and REFUND (debit)', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet, money: brl('10.00') });
    const win = command(w, { kind: K.Win, money: brl('30.00') });
    await h.engine.submit(bet, http());
    await h.engine.submit(win, http()); // 120
    expect((await h.engine.submit(command(w, { kind: K.Rollback, money: brl('30.00'), referenceExternalTransactionId: win.externalTransactionId }), http())).balance?.amount).toBe('90.00');
    expect((await h.engine.submit(command(w, { kind: K.Rollback, money: brl('10.00'), referenceExternalTransactionId: bet.externalTransactionId }), http())).balance?.amount).toBe('100.00');
    const bet2 = command(w, { kind: K.Bet, money: brl('20.00') });
    await h.engine.submit(bet2, http());
    const refund = command(w, { kind: K.Refund, money: brl('20.00'), referenceExternalTransactionId: bet2.externalTransactionId });
    await h.engine.submit(refund, http()); // 100
    const rbRefund = await h.engine.submit(command(w, { kind: K.Rollback, money: brl('20.00'), referenceExternalTransactionId: refund.externalTransactionId }), http());
    expect(rbRefund.balance?.amount).toBe('80.00');
    await assertBalanceMatchesLedger(h.driver, w.id);
  });

  test('a reversal that would overdraw is rejected with its own code (≠ INSUFFICIENT_FUNDS)', async () => {
    const w = await openWallet(h, '10.00');
    const win = command(w, { kind: K.Win, money: brl('50.00') });
    await h.engine.submit(win, http()); // 60
    await h.engine.submit(command(w, { kind: K.Bet, money: brl('60.00') }), http()); // 0
    const rb = await h.engine.submit(command(w, { kind: K.Rollback, money: brl('50.00'), referenceExternalTransactionId: win.externalTransactionId }), http());
    expect(rb).toMatchObject({ status: S.Rejected, failureCode: FailureCode.ReversalWouldOverdraw });
    expect(rb.failureCode).not.toBe(FailureCode.InsufficientFunds);
    expect(await balanceOf(w.id)).toBe('0.00');
  });

  test('partial reversal is rejected (amount must equal the reference)', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet, money: brl('40.00') });
    await h.engine.submit(bet, http());
    const r = await h.engine.submit(command(w, { kind: K.Refund, money: brl('10.00'), referenceExternalTransactionId: bet.externalTransactionId }), http());
    expect(r.failureCode).toBe(FailureCode.ReferenceAmountMismatch);
  });

  test('reference to another wallet/player is a mismatch', async () => {
    const a = await openWallet(h, '100.00');
    const b = await openWallet(h, '100.00');
    const bet = command(a, { kind: K.Bet });
    await h.engine.submit(bet, http());
    const r = await h.engine.submit(command(b, { kind: K.Refund, referenceExternalTransactionId: bet.externalTransactionId }), http());
    expect(r.failureCode).toBe(FailureCode.ReferenceMismatch);
    expect(await balanceOf(a.id)).toBe('90.00');
  });

  test('reference to a REJECTED transaction cannot be reverted', async () => {
    const w = await openWallet(h, '5.00');
    const bet = command(w, { kind: K.Bet, money: brl('50.00') });
    expect((await h.engine.submit(bet, http())).status).toBe(S.Rejected);
    const r = await h.engine.submit(command(w, { kind: K.Refund, money: brl('50.00'), referenceExternalTransactionId: bet.externalTransactionId }), http());
    expect(r.failureCode).toBe(FailureCode.ReferenceNotProcessed);
    expect(await balanceOf(w.id)).toBe('5.00');
  });
});

describe('out-of-order references', () => {
  test('REFUND before its BET waits as PENDING_REFERENCE, then is applied when the BET arrives', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet, money: brl('25.00') });
    const refund = command(w, { kind: K.Refund, money: brl('25.00'), referenceExternalTransactionId: bet.externalTransactionId });
    const first = await h.engine.submit(refund, http());
    expect(first).toMatchObject({ status: S.PendingReference, balance: null });
    expect((await h.engine.submit(refund, http())).idempotentReplay).toBe(true); // replay of a pending tx
    expect(await balanceOf(w.id)).toBe('100.00');

    await h.engine.submit(bet, http()); // wakes the dependent
    expect(await h.engine.retryPendingReference(first.transactionId, w.id)).toBe('processed');
    expect(await balanceOf(w.id)).toBe('100.00'); // 100 - 25 + 25
    const final = await h.queries.transactionById(first.transactionId);
    expect(final.status).toBe(S.Processed);
    await assertBalanceMatchesLedger(h.driver, w.id);
  });

  test('ROLLBACK before its WIN, BET never arrives: backoff then REJECTED REFERENCE_NOT_FOUND + event', async () => {
    const w = await openWallet(h, '100.00');
    const rb = command(w, { kind: K.Rollback, money: brl('5.00'), referenceExternalTransactionId: 'never-arrives' });
    const first = await h.engine.submit(rb, http());
    expect(first.status).toBe(S.PendingReference);
    let last = 'pending';
    for (let i = 0; i < 10 && last === 'pending'; i++) {
      await sleep(8);
      last = await h.engine.retryPendingReference(first.transactionId, w.id);
    }
    expect(last).toBe('rejected');
    const final = await h.queries.transactionById(first.transactionId);
    expect(final).toMatchObject({ status: S.Rejected, failureCode: FailureCode.ReferenceNotFound });
    const events = await h.driver.query(`SELECT event_type FROM outbox_messages WHERE aggregate_id=$1 ORDER BY seq`, [w.id]);
    expect(events.map((e) => e.event_type)).toEqual(
      ['WalletBalanceChanged', 'WagerTransactionPendingReference', 'WagerTransactionRejected']);
  });

  test('retry is a no-op when the row is not due yet or already handled', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet });
    const refund = command(w, { kind: K.Refund, money: bet.money, referenceExternalTransactionId: bet.externalTransactionId });
    const p = await h.engine.submit(refund, http());
    await h.engine.submit(bet, http());
    await h.driver.query(`UPDATE wager_transactions SET next_reference_attempt_at = now() + interval '1 hour' WHERE id=$1`, [p.transactionId]);
    expect(await h.engine.retryPendingReference(p.transactionId, w.id)).toBe('skipped');
  });
});

describe('idempotency', () => {
  test('replay returns the ORIGINAL result, including the balance observed back then', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet, money: brl('25.00') });
    const first = await h.engine.submit(bet, http());
    await h.engine.submit(command(w, { kind: K.Win, money: brl('500.00') }), http()); // balance moves on
    const replay = await h.engine.submit(bet, http());
    expect(replay).toEqual({ ...first, idempotentReplay: true });
    expect(replay.balance?.amount).toBe('75.00');
    expect(await scalar<number>(h.driver, `SELECT count(*)::int FROM wallet_ledger_entries WHERE transaction_id=$1`, [first.transactionId])).toBe(1);
  });

  test('replay of a REJECTED transaction stays REJECTED even if funds appear later', async () => {
    const w = await openWallet(h, '10.00');
    const bet = command(w, { kind: K.Bet, money: brl('50.00') });
    const first = await h.engine.submit(bet, http());
    await h.engine.submit(command(w, { kind: K.Win, money: brl('500.00') }), http());
    const replay = await h.engine.submit(bet, http());
    expect(replay).toMatchObject({ status: S.Rejected, failureCode: FailureCode.InsufficientFunds, idempotentReplay: true, transactionId: first.transactionId });
  });

  test('same key + different payload is a conflict, not a replay', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet, money: brl('25.00') });
    await h.engine.submit(bet, http());
    await expect(h.engine.submit({ ...bet, money: brl('26.00') }, http())).rejects.toBeInstanceOf(IdempotencyConflictError);
    await expect(h.engine.submit({ ...bet, roundId: 'other' }, http())).rejects.toBeInstanceOf(IdempotencyConflictError);
    expect(await balanceOf(w.id)).toBe('75.00');
  });

  test('same provider transaction id under ANOTHER key is a conflict', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet });
    await h.engine.submit(bet, http());
    await expect(h.engine.submit({ ...bet, idempotencyKey: 'another-key' }, http())).rejects.toBeInstanceOf(IdempotencyConflictError);
  });

  test('"25" and "25.00" are the same payload (canonical form)', async () => {
    const w = await openWallet(h, '100.00');
    const bet = command(w, { kind: K.Bet, money: brl('25') });
    await h.engine.submit(bet, http());
    expect((await h.engine.submit({ ...bet, money: brl('25.00') }, http())).idempotentReplay).toBe(true);
  });
});

describe('atomicity', () => {
  test('a crash right before COMMIT leaves no trace (wallet, ledger, tx row, inbox, outbox); redelivery then succeeds', async () => {
    let armed = true;
    const crashing = makeHarness(h.driver, {
      faults: { beforeCommit: () => { if (armed) throw new Error('boom: process died before commit'); }, afterCommitBeforeAck: () => undefined },
    });
    const w = await openWallet(h, '100.00');
    const cmd = command(w, { kind: K.Bet, money: brl('30.00') });
    const ctx = { correlationId: 'c', source: 'SQS' as const, inbox: { consumerName: 'wager-consumer', messageId: `m-${uuid()}`, payloadHash: 'h' } };
    const before = await scalar<number>(h.driver, `SELECT count(*)::int FROM outbox_messages`);
    await expect(crashing.engine.submit(cmd, ctx)).rejects.toThrow('boom');

    expect(await balanceOf(w.id)).toBe('100.00');
    expect(await scalar<number>(h.driver, `SELECT count(*)::int FROM wager_transactions WHERE idempotency_key=$1`, [cmd.idempotencyKey])).toBe(0);
    expect(await scalar<number>(h.driver, `SELECT count(*)::int FROM inbox_messages WHERE message_id=$1`, [ctx.inbox.messageId])).toBe(0);
    expect(await scalar<number>(h.driver, `SELECT count(*)::int FROM outbox_messages`)).toBe(before);

    armed = false; // the redelivered message now goes through
    expect((await crashing.engine.submit(cmd, ctx)).status).toBe(S.Processed);
    expect(await balanceOf(w.id)).toBe('70.00');
    await assertBalanceMatchesLedger(h.driver, w.id);
  });

  test('every committed outcome emits its events in the same transaction', async () => {
    const w = await openWallet(h, '100.00');
    await h.engine.submit(command(w, { kind: K.Bet, money: brl('10.00') }), http());
    await h.engine.submit(command(w, { kind: K.Bet, money: brl('999.00') }), http());
    await h.engine.submit(command(w, { kind: K.Loss }), http());
    const rows = await h.driver.query(`SELECT event_type, count(*)::int AS n FROM outbox_messages WHERE aggregate_id=$1 GROUP BY 1 ORDER BY 1`, [w.id]);
    expect(Object.fromEntries(rows.map((r) => [r.event_type, r.n]))).toEqual({
      WagerTransactionProcessed: 2, // BET + LOSS (LOSS is processed too)
      WagerTransactionRejected: 1,
      WalletBalanceChanged: 2, // opening + BET (LOSS does not change the balance)
    });
    const payload = (await h.driver.query(`SELECT payload FROM outbox_messages WHERE aggregate_id=$1 AND event_type='WalletBalanceChanged' ORDER BY seq DESC LIMIT 1`, [w.id]))[0]!.payload;
    const parsed = typeof payload === 'string' ? JSON.parse(payload) : payload;
    expect(parsed).toMatchObject({ eventType: 'WalletBalanceChanged', version: 1, data: { direction: 'DEBIT', money: { amount: '10.00', currency: 'BRL' }, balanceAfter: { amount: '90.00' }, walletVersion: 2 } });
  });
});

describe('inbox', () => {
  const ctxFor = (messageId: string, payloadHash = 'h') => ({ correlationId: 'c', source: 'SQS' as const, inbox: { consumerName: 'wager-consumer', messageId, payloadHash } });

  test('the same messageId delivered twice produces one effect', async () => {
    const w = await openWallet(h, '100.00');
    const cmd = command(w, { kind: K.Bet, money: brl('10.00') });
    const ctx = ctxFor(`m-${uuid()}`);
    const first = await h.engine.submit(cmd, ctx);
    const second = await h.engine.submit(cmd, ctx);
    expect(second.transactionId).toBe(first.transactionId);
    expect(second.idempotentReplay).toBe(true);
    expect(await balanceOf(w.id)).toBe('90.00');
    expect(await scalar<number>(h.driver, `SELECT count(*)::int FROM inbox_messages WHERE message_id=$1 AND processed_at IS NOT NULL`, [ctx.inbox.messageId])).toBe(1);
  });

  test('a new messageId carrying an already processed transaction is still deduplicated by the idempotency key', async () => {
    const w = await openWallet(h, '100.00');
    const cmd = command(w, { kind: K.Bet, money: brl('10.00') });
    await h.engine.submit(cmd, ctxFor(`m-${uuid()}`));
    const r = await h.engine.submit(cmd, ctxFor(`m-${uuid()}`));
    expect(r.idempotentReplay).toBe(true);
    expect(await balanceOf(w.id)).toBe('90.00');
  });

  test('a messageId reused with a different payload is a conflict', async () => {
    const w = await openWallet(h, '100.00');
    const id = `m-${uuid()}`;
    await h.engine.submit(command(w, { kind: K.Bet }), ctxFor(id, 'hash-1'));
    await expect(h.engine.submit(command(w, { kind: K.Bet }), ctxFor(id, 'hash-2'))).rejects.toBeInstanceOf(IdempotencyConflictError);
  });
});

describe('reconciliation', () => {
  test('consistent wallet', async () => {
    const w = await openWallet(h, '100.00');
    await h.engine.submit(command(w, { kind: K.Bet, money: brl('42.42') }), http());
    expect(await h.queries.reconcile(w.id)).toMatchObject({
      consistent: true, checkedEntries: 2, storedBalance: { amount: '57.58' }, calculatedBalance: { amount: '57.58' }, difference: { amount: '0.00' }, chainBreaks: 0,
    });
  });

  test('a divergence is flagged, logged-as-metric and NOT silently fixed', async () => {
    const w = await openWallet(h, '100.00');
    // Simulate corruption by an operator bypassing the guards (replica role disables the deferred consistency triggers).
    await h.driver.transaction(async (tx) => {
      await tx.query(`SET LOCAL session_replication_role = replica`);
      await tx.query(`UPDATE wallets SET balance = 90.00 WHERE id = $1`, [w.id]);
    });
    const report = await h.queries.reconcile(w.id);
    expect(report).toMatchObject({ consistent: false, difference: { amount: '-10.00' }, storedBalance: { amount: '90.00' }, calculatedBalance: { amount: '100.00' } });
    expect(metrics.counters.get('wager_reconciliation_divergences_total')).toBe(1);
    expect(await balanceOf(w.id)).toBe('90.00'); // untouched
    await h.driver.query(`ALTER TABLE wallets DISABLE TRIGGER ALL`);
    await h.driver.query(`UPDATE wallets SET balance = 100.00 WHERE id = $1`, [w.id]);
    await h.driver.query(`ALTER TABLE wallets ENABLE TRIGGER ALL`);
  });
});

describe('ledger pagination', () => {
  test('opaque, stable cursor walks the whole ledger exactly once', async () => {
    const w = await openWallet(h, '1000.00');
    for (let i = 0; i < 7; i++) await h.engine.submit(command(w, { kind: K.Bet, money: brl('1.00') }), http());
    const seen: string[] = [];
    let cursor: string | undefined;
    do {
      const page = await h.queries.ledger(w.id, cursor, 3);
      seen.push(...page.items.map((i) => i.id));
      cursor = page.nextCursor ?? undefined;
    } while (cursor);
    expect(seen).toHaveLength(8);
    expect(new Set(seen).size).toBe(8);
    await expect(h.queries.ledger(w.id, 'garbage', 3)).rejects.toThrow(/cursor/);
  });
});
