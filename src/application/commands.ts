import type { Money } from '../domain/money';
import type { WagerTransactionKind } from '../domain/wager-transaction';

export interface SubmitWagerTransactionCommand {
  idempotencyKey: string;
  providerId: string;
  externalTransactionId: string;
  playerId: string;
  walletId: string;
  roundId: string;
  gameId: string;
  kind: WagerTransactionKind;
  money: Money;
  /** id of the referenced transaction at the provider (required for REFUND / ROLLBACK). */
  referenceExternalTransactionId?: string;
}

export interface CreateWalletCommand {
  playerId: string;
  initialBalance: Money;
}

export type SubmissionSource = 'HTTP' | 'SQS' | 'RETRY';

export interface InboxRef {
  consumerName: string;
  messageId: string;
  /** Hash of the business payload carried by the message (detects a reused messageId with another body). */
  payloadHash: string;
}

export interface SubmitContext {
  correlationId: string;
  source: SubmissionSource;
  causationId?: string;
  /** Present when the entry point is a broker message: dedup happens in the same SQL transaction. */
  inbox?: InboxRef;
}
