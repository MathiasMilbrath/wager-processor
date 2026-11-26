import { describe, expect, test } from 'bun:test';
import { statusForSubmission, mapError } from '../../src/infrastructure/http/http-mapping';
import {
  IdempotencyConflictError, TransientInfrastructureError, ValidationError, WalletAlreadyExistsError, WalletNotFoundError,
} from '../../src/application/errors';
import { WagerTransactionStatus as S } from '../../src/domain';

const r = (status: S, idempotentReplay = false) => ({ transactionId: 't', status, balance: null, idempotentReplay });

describe('HTTP status mapping: the five provider-relevant situations are distinct', () => {
  test('results', () => {
    expect(statusForSubmission(r(S.Processed))).toBe(201);
    expect(statusForSubmission(r(S.Processed, true))).toBe(200);
    expect(statusForSubmission(r(S.PendingReference))).toBe(202);
    expect(statusForSubmission(r(S.Rejected))).toBe(422);
  });

  test('errors', () => {
    const status = (e: unknown) => mapError(e).status;
    const payloadInvalid = status(new ValidationError([{ field: 'x', message: 'bad' }]));
    const conflict = status(new IdempotencyConflictError('x'));
    const rejected = statusForSubmission(r(S.Rejected));
    const pending = statusForSubmission(r(S.PendingReference));
    const transient = status(new TransientInfrastructureError('x', 'deadlock'));
    expect(new Set([payloadInvalid, conflict, rejected, pending, transient]).size).toBe(5);
    expect([payloadInvalid, conflict, rejected, pending, transient]).toEqual([400, 409, 422, 202, 503]);
    expect(status(new WalletNotFoundError('x'))).toBe(404);
    expect(status(new WalletAlreadyExistsError('x'))).toBe(409);
    expect(status(new Error('boom'))).toBe(500);
  });

  test('retryability and Retry-After are explicit', () => {
    expect(mapError(new TransientInfrastructureError('x', 'lock_timeout'))).toMatchObject({ status: 503, body: { error: { retryable: true } }, headers: { 'Retry-After': '1' } });
    expect(mapError(new ValidationError([])).body.error.retryable).toBe(false);
    expect(mapError(new IdempotencyConflictError('x')).body.error.retryable).toBe(false);
  });

  test('never leaks internals on unexpected errors', () => {
    expect(JSON.stringify(mapError(new Error('password=hunter2 at /srv/x.ts:10')).body)).not.toContain('hunter2');
  });
});
