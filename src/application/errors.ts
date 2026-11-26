/**
 * Application-level errors. Each maps to exactly one HTTP status and one SQS disposition:
 *
 *   ValidationError              400   permanent  -> DLQ
 *   WalletNotFoundError          404   permanent  -> DLQ
 *   TransactionNotFoundError     404   permanent  -> DLQ
 *   IdempotencyConflictError     409   permanent  -> DLQ
 *   WalletAlreadyExistsError     409   permanent  -> DLQ
 *   TransientInfrastructureError 503   transient  -> retry with backoff, DLQ after the limit
 */
export abstract class ApplicationError extends Error {
  abstract readonly code: string;

  constructor(message: string) {
    super(message);
    this.name = new.target.name;
  }
}

export interface ValidationIssue {
  field: string;
  message: string;
}

export class ValidationError extends ApplicationError {
  readonly code = 'VALIDATION_ERROR';

  constructor(public readonly issues: ValidationIssue[]) {
    super(`invalid payload: ${issues.map((i) => `${i.field}: ${i.message}`).join('; ')}`);
  }
}

export class IdempotencyConflictError extends ApplicationError {
  readonly code = 'IDEMPOTENCY_CONFLICT';
}

export class WalletNotFoundError extends ApplicationError {
  readonly code = 'WALLET_NOT_FOUND';
}

export class TransactionNotFoundError extends ApplicationError {
  readonly code = 'TRANSACTION_NOT_FOUND';
}

export class WalletAlreadyExistsError extends ApplicationError {
  readonly code = 'WALLET_ALREADY_EXISTS';
}

export type TransientKind = 'lock_timeout' | 'deadlock' | 'serialization' | 'version_conflict' | 'connection' | 'unavailable';

/** The operation did not complete for a reason that is expected to go away; re-sending is safe (idempotent). */
export class TransientInfrastructureError extends ApplicationError {
  readonly code = 'TRANSIENT_INFRASTRUCTURE_ERROR';

  constructor(
    message: string,
    public readonly kind: TransientKind,
    public readonly originalError?: unknown,
  ) {
    super(message);
  }
}
