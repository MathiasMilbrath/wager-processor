import { describe, expect, test } from 'bun:test';
import {
  FailureCode, InvalidTransactionError, InvalidTransactionStateError, LedgerDirection, Money, WagerTransaction, WagerTransactionKind as K, WagerTransactionStatus as S,
} from '../../src/domain';
import { computePayloadHash } from '../../src/application/payload-hash';
import { parseSqsMessage, parseSubmission } from '../../src/application/validation';
import { ValidationError } from '../../src/application/errors';

const brl = (a: string) => Money.from({ amount: a, currency: 'BRL' });
const P = crypto.randomUUID();
const W = crypto.randomUUID();
const make = (kind: K, amount = '10.00', ref?: string, over: Record<string, unknown> = {}) =>
  WagerTransaction.create({
    providerId: 'prov', externalTransactionId: `ext-${crypto.randomUUID()}`, idempotencyKey: 'k', payloadHash: 'h', walletId: W, playerId: P,
    roundId: 'r1', gameId: 'g', kind, money: brl(amount), referenceExternalTransactionId: ref, correlationId: 'c', ...over,
  });
const at = new Date();

describe('WagerTransaction', () => {
  test('is born PENDING; OPENING cannot be created from a submission', () => {
    expect(make(K.Bet).status).toBe(S.Pending);
    expect(() => make(K.Opening)).toThrow(InvalidTransactionError);
  });

  test('reference requirement per kind', () => {
    expect(() => make(K.Refund)).toThrow(InvalidTransactionError);
    expect(() => make(K.Rollback)).toThrow(InvalidTransactionError);
    expect(() => make(K.Bet, '10.00', 'x')).toThrow(InvalidTransactionError);
    expect(make(K.Refund, '10.00', 'bet-1').requiresReference()).toBe(true);
    expect(make(K.Win).requiresReference()).toBe(false);
  });

  test('affectsBalance / ledger direction per kind', () => {
    expect(make(K.Loss).affectsBalance()).toBe(false);
    expect(make(K.Win, '0.00').affectsBalance()).toBe(false);
    expect(make(K.Bet).ledgerDirectionFor()).toBe(LedgerDirection.Debit);
    expect(make(K.Win).ledgerDirectionFor()).toBe(LedgerDirection.Credit);
    expect(make(K.Refund, '10.00', 'b').ledgerDirectionFor()).toBe(LedgerDirection.Credit);
    expect(() => make(K.Loss).ledgerDirectionFor()).toThrow(InvalidTransactionError);
  });

  test('ROLLBACK is the inverse of whatever the reference did', () => {
    const rb = make(K.Rollback, '10.00', 'x');
    expect(rb.ledgerDirectionFor(make(K.Bet))).toBe(LedgerDirection.Credit);
    expect(rb.ledgerDirectionFor(make(K.Win))).toBe(LedgerDirection.Debit);
    expect(rb.ledgerDirectionFor(make(K.Refund, '10.00', 'b'))).toBe(LedgerDirection.Debit);
    expect(() => rb.ledgerDirectionFor()).toThrow(InvalidTransactionError);
    expect(() => rb.ledgerDirectionFor(make(K.Loss))).toThrow(InvalidTransactionError);
  });

  test('valid transitions', () => {
    const a = make(K.Bet);
    a.markProcessed(undefined, at, brl('1.00'));
    expect(a.status).toBe(S.Processed);
    const b = make(K.Refund, '10.00', 'b');
    b.markPendingReference(at);
    expect(b.status).toBe(S.PendingReference);
    expect(b.referenceAttempts).toBe(1);
    b.recordReferenceMiss(at);
    expect(b.referenceAttempts).toBe(2);
    b.reject(FailureCode.ReferenceNotFound, brl('1.00'));
    expect(b.status).toBe(S.Rejected);
    const c = make(K.Bet);
    c.fail(FailureCode.InternalError);
    expect(c.status).toBe(S.Failed);
  });

  test.each([S.Processed, S.Rejected, S.Failed])('%s is terminal: no further transitions', (terminal) => {
    const t = make(K.Bet);
    if (terminal === S.Processed) t.markProcessed(undefined, at, brl('1.00'));
    if (terminal === S.Rejected) t.reject(FailureCode.InsufficientFunds, brl('1.00'));
    if (terminal === S.Failed) t.fail(FailureCode.InternalError);
    expect(t.isTerminal()).toBe(true);
    expect(() => t.markProcessed(undefined, at, brl('1.00'))).toThrow(InvalidTransactionStateError);
    expect(() => t.reject(FailureCode.InsufficientFunds, brl('1.00'))).toThrow(InvalidTransactionStateError);
    expect(() => t.fail(FailureCode.InternalError)).toThrow(InvalidTransactionStateError);
    expect(() => t.markPendingReference(at)).toThrow(InvalidTransactionStateError);
  });

  test('markPendingReference only from PENDING; recordReferenceMiss only from PENDING_REFERENCE', () => {
    const t = make(K.Refund, '10.00', 'b');
    expect(() => t.recordReferenceMiss(at)).toThrow(InvalidTransactionStateError);
    t.markPendingReference(at);
    expect(() => t.markPendingReference(at)).toThrow(InvalidTransactionStateError);
  });

  test('validateAgainst: kinds, ownership, round, currency, amount', () => {
    const bet = make(K.Bet, '10.00', undefined, { externalTransactionId: 'b1' });
    expect(make(K.Refund, '10.00', 'b1').validateAgainst(bet)).toBeUndefined();
    expect(make(K.Refund, '9.00', 'b1').validateAgainst(bet)).toBe(FailureCode.ReferenceAmountMismatch);
    expect(make(K.Refund, '10.00', 'b1', { roundId: 'other' }).validateAgainst(bet)).toBe(FailureCode.ReferenceMismatch);
    expect(make(K.Refund, '10.00', 'b1', { playerId: crypto.randomUUID() }).validateAgainst(bet)).toBe(FailureCode.ReferenceMismatch);
    expect(make(K.Refund, '10.00', 'b1', { walletId: crypto.randomUUID() }).validateAgainst(bet)).toBe(FailureCode.ReferenceMismatch);
    const usd = make(K.Refund, '10.00', 'b1', { money: Money.from({ amount: '10.00', currency: 'USD' }) });
    expect(usd.validateAgainst(bet)).toBe(FailureCode.ReferenceMismatch);
    const win = make(K.Win, '5.00');
    expect(make(K.Refund, '5.00', 'w').validateAgainst(win)).toBe(FailureCode.InvalidReferenceKind); // REFUND only references BET
    expect(make(K.Rollback, '5.00', 'w').validateAgainst(win)).toBeUndefined();
  });

  test('payload matching', () => {
    expect(make(K.Bet, '10.00', undefined, { payloadHash: 'abc' }).matchesPayload('abc')).toBe(true);
    expect(make(K.Bet, '10.00', undefined, { payloadHash: 'abc' }).matchesPayload('abd')).toBe(false);
  });
});

describe('payload hash & validation', () => {
  const body = () => ({
    providerId: 'provider-a', externalTransactionId: 't-1', playerId: P, walletId: W, roundId: 'r', gameId: 'g', kind: 'BET', money: { amount: '25.00', currency: 'BRL' },
  });

  test('hash ignores key order, header and amount spelling; changes with any business field', () => {
    const a = parseSubmission(body(), 'provider-a:t-1');
    const reordered = parseSubmission(Object.fromEntries(Object.entries(body()).reverse()), 'another-key');
    expect(computePayloadHash(a)).toBe(computePayloadHash(reordered));
    expect(computePayloadHash(parseSubmission({ ...body(), money: { amount: '25', currency: 'BRL' } }, 'k'))).toBe(computePayloadHash(a));
    expect(computePayloadHash(parseSubmission({ ...body(), money: { amount: '25.01', currency: 'BRL' } }, 'k'))).not.toBe(computePayloadHash(a));
    expect(computePayloadHash(parseSubmission({ ...body(), roundId: 'r2' }, 'k'))).not.toBe(computePayloadHash(a));
  });

  test('rejects missing key, OPENING, bad shapes', () => {
    expect(() => parseSubmission(body(), undefined)).toThrow(ValidationError);
    expect(() => parseSubmission({ ...body(), kind: 'OPENING' }, 'k')).toThrow(ValidationError);
    expect(() => parseSubmission({ ...body(), kind: 'REFUND' }, 'k')).toThrow(ValidationError);
    expect(() => parseSubmission({ ...body(), money: { amount: 25, currency: 'BRL' } }, 'k')).toThrow(ValidationError);
    expect(() => parseSubmission({ ...body(), playerId: 'nope' }, 'k')).toThrow(ValidationError);
    expect(() => parseSubmission(null, 'k')).toThrow(ValidationError);
    expect(() => parseSubmission({ ...body(), providerId: 'internal' }, 'k')).toThrow(ValidationError);
  });

  test('SQS envelope parsing', () => {
    const msg = { messageId: 'm1', type: 'WagerTransactionRequested', occurredAt: '2026-07-29T15:00:00.000Z', data: { ...body(), idempotencyKey: 'provider-a:t-1' } };
    const parsed = parseSqsMessage(msg);
    expect(parsed.command.idempotencyKey).toBe('provider-a:t-1');
    expect(parsed.payloadHash).toBe(computePayloadHash(parsed.command));
    expect(() => parseSqsMessage({ ...msg, type: 'Other' })).toThrow(ValidationError);
    expect(() => parseSqsMessage({ ...msg, data: { ...msg.data, kind: 'OPENING' } })).toThrow(ValidationError);
    expect(() => parseSqsMessage({ ...msg, occurredAt: 'yesterday' })).toThrow(ValidationError);
  });
});
