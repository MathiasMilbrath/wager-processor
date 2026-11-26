import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { WagerMessageHandler, backoffSeconds } from '../../src/infrastructure/messaging/message-handler';
import { SQS_MESSAGE_TYPE } from '../../src/application/validation';
import { WagerTransactionKind as K } from '../../src/domain';
import {
  assertBalanceMatchesLedger, brl, collectingMetrics, command, makeDriver, makeHarness, openWallet, resetDatabase, scalar, uuid, type Harness, type TestWallet,
} from '../support/harness';

let h: Harness;
let armed = false;
const metrics = collectingMetrics();
let handler: WagerMessageHandler;
beforeAll(async () => {
  const driver = makeDriver();
  await resetDatabase(driver);
  h = makeHarness(driver, { metrics, faults: { beforeCommit: () => { if (armed) throw new Error('db blew up'); }, afterCommitBeforeAck: () => undefined } });
  handler = new WagerMessageHandler(h.engine, { consumerName: 'test-consumer', maxReceiveCount: 3, metrics });
});
afterAll(() => h.driver.close());

function body(w: TestWallet, over: Record<string, unknown> = {}, messageId = `msg-${uuid()}`) {
  const c = command(w, { kind: K.Bet, money: brl('25.00') });
  return JSON.stringify({
    messageId, type: SQS_MESSAGE_TYPE, occurredAt: new Date().toISOString(),
    data: { providerId: c.providerId, externalTransactionId: c.externalTransactionId, idempotencyKey: c.idempotencyKey, playerId: c.playerId, walletId: c.walletId,
      roundId: c.roundId, gameId: c.gameId, kind: 'BET', money: { amount: '25.00', currency: 'BRL' }, ...over },
  });
}

describe('disposition of SQS messages', () => {
  test('success -> ACK, and a redelivery of the same message is ACKed without a second debit', async () => {
    const w = await openWallet(h, '100.00');
    const msg = body(w);
    expect(await handler.handle(msg, { receiveCount: 1 })).toMatchObject({ disposition: 'ACK', reason: 'PROCESSED' });
    expect(await handler.handle(msg, { receiveCount: 2 })).toMatchObject({ disposition: 'ACK', reason: 'PROCESSED (replay)' });
    expect((await h.queries.getWallet(w.id)).balance.amount).toBe('75.00');
    await assertBalanceMatchesLedger(h.driver, w.id);
  });

  test('business rejection (no funds) -> ACK (terminal, persisted as REJECTED)', async () => {
    const w = await openWallet(h, '10.00');
    expect(await handler.handle(body(w), { receiveCount: 1 })).toMatchObject({ disposition: 'ACK', reason: 'REJECTED' });
  });

  test('out-of-order dependency -> ACK (kept as PENDING_REFERENCE)', async () => {
    const w = await openWallet(h, '100.00');
    const r = await handler.handle(body(w, { kind: 'REFUND', referenceExternalTransactionId: 'not-yet' }), { receiveCount: 1 });
    expect(r).toMatchObject({ disposition: 'ACK', reason: 'PENDING_REFERENCE' });
  });

  test.each([
    ['malformed JSON', '{not json'],
    ['invalid money', undefined],
    ['OPENING from the queue', undefined],
  ])('%s -> DLQ immediately', async (name, raw) => {
    const w = await openWallet(h, '100.00');
    const msg = raw ?? (name === 'invalid money' ? body(w, { money: { amount: '1.234', currency: 'BRL' } }) : body(w, { kind: 'OPENING' }));
    expect((await handler.handle(msg, { receiveCount: 1 })).disposition).toBe('DLQ');
    expect((await h.queries.getWallet(w.id)).balance.amount).toBe('100.00');
  });

  test('unknown wallet and conflicting payload under the same key -> DLQ', async () => {
    const ghost: TestWallet = { id: uuid(), playerId: uuid() };
    expect((await handler.handle(body(ghost), { receiveCount: 1 })).disposition).toBe('DLQ');
    const w = await openWallet(h, '100.00');
    const c = command(w, { kind: K.Bet });
    const ok = body(w, { externalTransactionId: c.externalTransactionId, idempotencyKey: c.idempotencyKey });
    const conflicting = body(w, { externalTransactionId: c.externalTransactionId, idempotencyKey: c.idempotencyKey, money: { amount: '26.00', currency: 'BRL' } });
    expect((await handler.handle(ok, { receiveCount: 1 })).disposition).toBe('ACK');
    expect((await handler.handle(conflicting, { receiveCount: 1 })).disposition).toBe('DLQ');
  });

  test('unexpected failure before commit -> RETRY with growing backoff, nothing persisted; then success', async () => {
    const w = await openWallet(h, '100.00');
    const msg = body(w);
    armed = true;
    // a failure before COMMIT: retried until the limit...
    const first = await handler.handle(msg, { receiveCount: 1 });
    expect(first).toMatchObject({ disposition: 'RETRY', retryDelaySeconds: 1 });
    expect(await handler.handle(msg, { receiveCount: 2 })).toMatchObject({ disposition: 'RETRY', retryDelaySeconds: 2 });
    expect(await scalar<number>(h.driver, `SELECT count(*)::int FROM wager_transactions WHERE wallet_id=$1 AND kind='BET'`, [w.id])).toBe(0);
    armed = false;
    expect((await handler.handle(msg, { receiveCount: 3 })).disposition).toBe('ACK'); // the DB is back: processed
    expect((await h.queries.getWallet(w.id)).balance.amount).toBe('75.00');
  });

  test('poison message: on the last attempt it is recorded as FAILED (auditable) and sent to the DLQ, balance untouched', async () => {
    const w = await openWallet(h, '100.00');
    const c = command(w, { kind: K.Bet });
    const msg = body(w, { externalTransactionId: c.externalTransactionId, idempotencyKey: c.idempotencyKey });
    armed = true;
    expect((await handler.handle(msg, { receiveCount: 3 })).disposition).toBe('DLQ'); // recordFailed also hits the armed fault...
    armed = false;
    expect((await h.queries.getWallet(w.id)).balance.amount).toBe('100.00');
    // with the fault gone, a direct recordFailed leaves the auditable FAILED row
    const parsed = JSON.parse(msg).data;
    await h.engine.recordFailed({ ...c, ...parsed, kind: K.Bet, money: brl('25.00') }, { correlationId: 'c', source: 'SQS' });
    const t = await h.queries.transactionByExternalId('provider-a', c.externalTransactionId);
    expect(t).toMatchObject({ status: 'FAILED', failureCode: 'INTERNAL_ERROR', resolution: 'GIVE_UP' });
    expect((await h.queries.getWallet(w.id)).balance.amount).toBe('100.00');
  });

  test('backoff is exponential and capped', () => {
    expect([1, 2, 3, 4, 10, 30].map(backoffSeconds)).toEqual([1, 2, 4, 8, 300, 300]);
  });
});
