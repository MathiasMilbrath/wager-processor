import type { FailureCode } from '../../../domain/failure-code';
import { InboxMessage } from '../../../domain/inbox-message';
import { LedgerDirection, WalletLedgerEntry } from '../../../domain/ledger-entry';
import { Money } from '../../../domain/money';
import { OutboxMessage } from '../../../domain/outbox-message';
import { WagerTransaction, WagerTransactionKind, WagerTransactionStatus } from '../../../domain/wager-transaction';
import { Wallet } from '../../../domain/wallet';
import type { InboxRecord, LedgerEntryRecord, OutboxRecord, WagerTransactionRecord, WalletRecord } from './entities';

/**
 * Record <-> domain. Reading always goes through the domain's `rehydrate` factories (spec §6.0: rebuild persisted state,
 * do not re-run transition rules); amounts become `Money` through `Money.from`, never through `number`.
 */

const money = (amount: string, currency: string): Money => Money.from({ amount, currency });
const opt = <T>(value: T | null | undefined): T | undefined => (value === null ? undefined : value);

// ------------------------------------------------------------------ wallet

export function toWallet(r: WalletRecord): Wallet {
  return Wallet.rehydrate({
    id: r.id,
    playerId: r.playerId,
    currency: r.currency,
    balance: money(r.balance, r.currency),
    version: Number(r.version),
    createdAt: r.createdAt,
    updatedAt: r.updatedAt,
  });
}

export function walletData(w: Wallet): WalletRecord {
  return {
    id: w.id,
    playerId: w.playerId,
    currency: w.currency,
    balance: w.balance.toString(),
    version: String(w.version),
    createdAt: w.createdAt,
    updatedAt: w.updatedAt,
  };
}

// ------------------------------------------------------------------ wager transaction

export function toTransaction(r: WagerTransactionRecord): WagerTransaction {
  return WagerTransaction.rehydrate({
    id: r.id,
    providerId: r.providerId,
    externalTransactionId: r.externalTransactionId,
    idempotencyKey: r.idempotencyKey,
    payloadHash: r.payloadHash,
    walletId: r.walletId,
    playerId: r.playerId,
    roundId: r.roundId,
    gameId: r.gameId,
    kind: r.kind as WagerTransactionKind,
    money: money(r.amount, r.currency),
    referenceExternalTransactionId: opt(r.referenceExternalTransactionId),
    correlationId: r.correlationId,
    createdAt: r.createdAt,
    status: r.status as WagerTransactionStatus,
    referenceTransactionId: opt(r.referenceTransactionId),
    failureCode: opt(r.failureCode) as FailureCode | undefined,
    processedAt: opt(r.processedAt),
    observedBalance: r.observedBalance === null || r.observedBalance === undefined ? undefined : money(r.observedBalance, r.currency),
    referenceAttempts: r.referenceAttempts,
    nextReferenceAttemptAt: opt(r.nextReferenceAttemptAt),
  });
}

/** Columns written when the transaction row is created (business payload + initial state). */
export function transactionInsertData(t: WagerTransaction): WagerTransactionRecord {
  return {
    id: t.id,
    providerId: t.providerId,
    externalTransactionId: t.externalTransactionId,
    idempotencyKey: t.idempotencyKey,
    payloadHash: t.payloadHash,
    walletId: t.walletId,
    playerId: t.playerId,
    roundId: t.roundId,
    gameId: t.gameId,
    kind: t.kind,
    amount: t.money.toString(),
    currency: t.money.currency,
    referenceExternalTransactionId: t.referenceExternalTransactionId ?? null,
    correlationId: t.correlationId,
    status: t.status,
    referenceAttempts: t.referenceAttempts,
    nextReferenceAttemptAt: t.nextReferenceAttemptAt ?? null,
    createdAt: t.createdAt,
  };
}

/** The ONLY columns that may change after creation (the database rejects any change to the business payload). */
export function transactionStateData(t: WagerTransaction): Partial<WagerTransactionRecord> {
  return {
    status: t.status,
    failureCode: t.failureCode ?? null,
    referenceTransactionId: t.referenceTransactionId ?? null,
    processedAt: t.processedAt ?? null,
    observedBalance: t.observedBalance?.toString() ?? null,
    referenceAttempts: t.referenceAttempts,
    nextReferenceAttemptAt: t.nextReferenceAttemptAt ?? null,
  };
}

// ------------------------------------------------------------------ ledger

export function toLedgerEntry(r: LedgerEntryRecord): WalletLedgerEntry {
  return WalletLedgerEntry.rehydrate({
    id: r.id,
    walletId: r.walletId,
    transactionId: r.transactionId,
    direction: r.direction as LedgerDirection,
    money: money(r.amount, r.currency),
    balanceBefore: money(r.balanceBefore, r.currency),
    balanceAfter: money(r.balanceAfter, r.currency),
    walletVersion: Number(r.walletVersion),
    createdAt: r.createdAt,
  });
}

export function ledgerEntryData(e: WalletLedgerEntry): Omit<LedgerEntryRecord, 'seq'> {
  return {
    id: e.id,
    walletId: e.walletId,
    transactionId: e.transactionId,
    direction: e.direction,
    amount: e.money.toString(),
    currency: e.money.currency,
    balanceBefore: e.balanceBefore.toString(),
    balanceAfter: e.balanceAfter.toString(),
    walletVersion: String(e.walletVersion),
    createdAt: e.createdAt,
  };
}

// ------------------------------------------------------------------ inbox / outbox

export function toInbox(r: InboxRecord): InboxMessage {
  return InboxMessage.rehydrate({
    consumerName: r.consumerName,
    messageId: r.messageId,
    payloadHash: r.payloadHash,
    receivedAt: r.receivedAt,
    processedAt: opt(r.processedAt),
  });
}

export function toOutbox(r: OutboxRecord): OutboxMessage {
  const payload = typeof r.payload === 'string' ? (JSON.parse(r.payload) as Record<string, unknown>) : r.payload;
  return OutboxMessage.rehydrate({
    id: r.id,
    aggregateId: r.aggregateId,
    eventType: r.eventType,
    payload,
    occurredAt: r.occurredAt,
    attempts: r.attempts,
    nextAttemptAt: opt(r.nextAttemptAt),
    publishedAt: opt(r.publishedAt),
  });
}
