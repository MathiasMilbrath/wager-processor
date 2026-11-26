/**
 * Stable, machine-readable rejection reasons. Every REJECTED / FAILED transaction carries exactly one.
 * Codes are part of the public contract: never rename, only add.
 */
export enum FailureCode {
  /** BET debit would make the balance negative. */
  InsufficientFunds = 'INSUFFICIENT_FUNDS',
  /** ROLLBACK whose inverse is a debit that would make the balance negative (operationally different from a BET without funds). */
  ReversalWouldOverdraw = 'REVERSAL_WOULD_OVERDRAW',
  /** Referenced transaction never arrived within the PENDING_REFERENCE policy (attempts exhausted). */
  ReferenceNotFound = 'REFERENCE_NOT_FOUND',
  /** Referenced transaction exists but ended REJECTED/FAILED, so there is nothing to revert. */
  ReferenceNotProcessed = 'REFERENCE_NOT_PROCESSED',
  /** Reference belongs to another player, wallet, currency or round. */
  ReferenceMismatch = 'REFERENCE_MISMATCH',
  /** Reference kind not allowed for this operation (e.g. REFUND of a WIN). */
  InvalidReferenceKind = 'INVALID_REFERENCE_KIND',
  /** REFUND/ROLLBACK amount differs from the referenced amount (partial reversals are out of scope). */
  ReferenceAmountMismatch = 'REFERENCE_AMOUNT_MISMATCH',
  /** The referenced transaction was already reverted (by a REFUND or a ROLLBACK). */
  AlreadyReversed = 'ALREADY_REVERSED',
  /** playerId in the operation differs from the wallet owner. */
  PlayerMismatch = 'PLAYER_MISMATCH',
  /** Operation currency differs from the wallet currency. */
  CurrencyMismatch = 'CURRENCY_MISMATCH',
  /** Permanent infrastructure/programming error recorded on a FAILED transaction. */
  InternalError = 'INTERNAL_ERROR',
}

/** What a provider should do after receiving this failure code. */
export type FailureResolution =
  /** The situation may change (funds, late reference). The rejected id is final: send a NEW externalTransactionId later. */
  | 'RESUBMIT_AS_NEW_TRANSACTION'
  /** The payload contradicts the referenced data. Fix it and send a NEW externalTransactionId. */
  | 'CORRECT_PAYLOAD'
  /** Outcome is definitive; resending cannot succeed. */
  | 'GIVE_UP';

export const FAILURE_RESOLUTION: Readonly<Record<FailureCode, FailureResolution>> = {
  [FailureCode.InsufficientFunds]: 'RESUBMIT_AS_NEW_TRANSACTION',
  [FailureCode.ReversalWouldOverdraw]: 'RESUBMIT_AS_NEW_TRANSACTION',
  [FailureCode.ReferenceNotFound]: 'RESUBMIT_AS_NEW_TRANSACTION',
  [FailureCode.ReferenceNotProcessed]: 'GIVE_UP',
  [FailureCode.ReferenceMismatch]: 'CORRECT_PAYLOAD',
  [FailureCode.InvalidReferenceKind]: 'CORRECT_PAYLOAD',
  [FailureCode.ReferenceAmountMismatch]: 'CORRECT_PAYLOAD',
  [FailureCode.AlreadyReversed]: 'GIVE_UP',
  [FailureCode.PlayerMismatch]: 'CORRECT_PAYLOAD',
  [FailureCode.CurrencyMismatch]: 'CORRECT_PAYLOAD',
  [FailureCode.InternalError]: 'GIVE_UP',
};

export function isFailureCode(value: string): value is FailureCode {
  return (Object.values(FailureCode) as string[]).includes(value);
}
