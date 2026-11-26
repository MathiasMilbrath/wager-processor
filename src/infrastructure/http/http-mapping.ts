import { DomainError, WagerTransactionStatus } from '../../domain';
import {
  IdempotencyConflictError, TransactionNotFoundError, TransientInfrastructureError, ValidationError, WalletAlreadyExistsError, WalletNotFoundError,
} from '../../application/errors';
import type { SubmissionResult } from '../../application/wager-engine';

/**
 * HTTP contract. Every situation a provider must tell apart has its OWN status, identical on every endpoint:
 *
 *   201 Created           PROCESSED, applied now
 *   200 OK                PROCESSED replay of an earlier request (idempotentReplay=true); also every successful GET
 *   202 Accepted          PENDING_REFERENCE: stored, will be applied when the referenced transaction arrives (do NOT resend)
 *   422 Unprocessable     REJECTED / FAILED by a business rule: final, the body carries failureCode + resolution
 *   400 Bad Request       invalid payload / headers: fix it, do not resend as is
 *   404 Not Found         unknown wallet / transaction
 *   409 Conflict          idempotency conflict (same key, other payload), duplicate wallet
 *   503 Service Unavail.  transient infrastructure failure (lock timeout, DB down, ...): resend the SAME request (idempotent)
 *   500 Internal          unexpected bug: also safe to resend the same request, but report it
 */
export function statusForSubmission(result: SubmissionResult): number {
  switch (result.status) {
    case WagerTransactionStatus.Processed:
      return result.idempotentReplay ? 200 : 201;
    case WagerTransactionStatus.PendingReference:
    case WagerTransactionStatus.Pending:
      return 202;
    case WagerTransactionStatus.Rejected:
    case WagerTransactionStatus.Failed:
      return 422;
  }
}

export interface ErrorBody {
  error: { code: string; message: string; retryable: boolean; issues?: Array<{ field: string; message: string }> };
  correlationId?: string;
}

export interface MappedError {
  status: number;
  body: ErrorBody;
  headers?: Record<string, string>;
}

export function mapError(error: unknown, correlationId?: string): MappedError {
  const make = (status: number, code: string, message: string, retryable: boolean, extra: Partial<ErrorBody['error']> = {}, headers?: Record<string, string>): MappedError => ({
    status,
    body: { error: { code, message, retryable, ...extra }, correlationId },
    headers,
  });

  if (error instanceof ValidationError) return make(400, error.code, error.message, false, { issues: error.issues });
  if (error instanceof IdempotencyConflictError) return make(409, error.code, error.message, false);
  if (error instanceof WalletAlreadyExistsError) return make(409, error.code, error.message, false);
  if (error instanceof WalletNotFoundError || error instanceof TransactionNotFoundError) return make(404, error.code, error.message, false);
  if (error instanceof TransientInfrastructureError) return make(503, error.code, 'temporarily unavailable, retry the same request', true, {}, { 'Retry-After': '1' });
  if (error instanceof DomainError) return make(422, error.code, error.message, false);
  // Body-parser / framework errors carry their own status
  const status = (error as { status?: number; statusCode?: number } | null)?.status ?? (error as { statusCode?: number } | null)?.statusCode;
  if (typeof status === 'number' && status >= 400 && status < 500) {
    return make(status, 'BAD_REQUEST', status === 413 ? 'payload too large' : 'malformed request', false);
  }
  return make(500, 'INTERNAL_ERROR', 'unexpected error', true);
}

export function submissionBody(result: SubmissionResult): Record<string, unknown> {
  return {
    transactionId: result.transactionId,
    status: result.status,
    balance: result.balance,
    ...(result.failureCode ? { failureCode: result.failureCode, resolution: result.resolution } : {}),
    idempotentReplay: result.idempotentReplay,
  };
}
