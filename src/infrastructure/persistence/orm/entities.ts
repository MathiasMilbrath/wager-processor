import { EntitySchema } from '@mikro-orm/core';
import { DecimalAmountType } from './decimal-amount.type';

/**
 * Persistence model, mapped with MikroORM `EntitySchema` (no decorators).
 *
 * These records are NOT the domain: the domain classes keep private constructors and invariants, and are rebuilt from a
 * record by their `rehydrate` factories (see mappers.ts). Keeping the two apart is what lets the domain stay free of ORM
 * types and decorators (spec §6.1) while the ORM still owns mapping, type conversion and the identity map.
 *
 * Column names come from MikroORM's default UnderscoreNamingStrategy (playerId -> player_id).
 * The schema itself (constraints, triggers, partial indexes) is owned by the SQL migrations, not by the ORM.
 */

export class WalletRecord {
  id!: string;
  playerId!: string;
  currency!: string;
  balance!: string;
  version!: string; // bigint column: MikroORM maps it to string, converted with Number() in the mapper
  createdAt!: Date;
  updatedAt!: Date;
}

export class WagerTransactionRecord {
  id!: string;
  providerId!: string;
  externalTransactionId!: string;
  idempotencyKey!: string;
  payloadHash!: string;
  walletId!: string;
  playerId!: string;
  roundId!: string;
  gameId!: string;
  kind!: string;
  amount!: string;
  currency!: string;
  referenceExternalTransactionId?: string | null;
  referenceTransactionId?: string | null;
  correlationId!: string;
  status!: string;
  failureCode?: string | null;
  processedAt?: Date | null;
  observedBalance?: string | null;
  referenceAttempts!: number;
  nextReferenceAttemptAt?: Date | null;
  createdAt!: Date;
}

export class LedgerEntryRecord {
  id!: string;
  seq?: string; // GENERATED ALWAYS AS IDENTITY: read-only, never written by the application
  walletId!: string;
  transactionId!: string;
  direction!: string;
  amount!: string;
  currency!: string;
  balanceBefore!: string;
  balanceAfter!: string;
  walletVersion!: string;
  createdAt!: Date;
}

export class InboxRecord {
  consumerName!: string;
  messageId!: string;
  payloadHash!: string;
  receivedAt!: Date;
  processedAt?: Date | null;
}

export class OutboxRecord {
  id!: string;
  seq?: string;
  aggregateId!: string;
  eventType!: string;
  payload!: Record<string, unknown>;
  occurredAt!: Date;
  attempts!: number;
  nextAttemptAt!: Date;
  publishedAt?: Date | null;
}

const money = { type: DecimalAmountType, columnType: 'numeric(20,2)' } as const;
const currency = { type: 'string', columnType: 'char(3)' } as const;
const timestamptz = { type: 'Date', columnType: 'timestamptz' } as const;
const optionalTimestamptz = { ...timestamptz, nullable: true } as const;

export const WalletSchema = new EntitySchema<WalletRecord>({
  class: WalletRecord,
  tableName: 'wallets',
  properties: {
    id: { type: 'uuid', primary: true },
    playerId: { type: 'uuid' },
    currency,
    balance: money,
    version: { type: 'bigint' },
    createdAt: timestamptz,
    updatedAt: timestamptz,
  },
});

export const WagerTransactionSchema = new EntitySchema<WagerTransactionRecord>({
  class: WagerTransactionRecord,
  tableName: 'wager_transactions',
  properties: {
    id: { type: 'uuid', primary: true },
    providerId: { type: 'string' },
    externalTransactionId: { type: 'string' },
    idempotencyKey: { type: 'string' },
    payloadHash: { type: 'string' },
    walletId: { type: 'uuid' },
    playerId: { type: 'uuid' },
    roundId: { type: 'string' },
    gameId: { type: 'string' },
    kind: { type: 'string' },
    amount: money,
    currency,
    referenceExternalTransactionId: { type: 'string', nullable: true },
    referenceTransactionId: { type: 'uuid', nullable: true },
    correlationId: { type: 'string' },
    status: { type: 'string' },
    failureCode: { type: 'string', nullable: true },
    processedAt: optionalTimestamptz,
    observedBalance: { ...money, nullable: true },
    referenceAttempts: { type: 'integer' },
    nextReferenceAttemptAt: optionalTimestamptz,
    createdAt: timestamptz,
  },
});

export const LedgerEntrySchema = new EntitySchema<LedgerEntryRecord>({
  class: LedgerEntryRecord,
  tableName: 'wallet_ledger_entries',
  properties: {
    id: { type: 'uuid', primary: true },
    seq: { type: 'bigint', persist: false },
    walletId: { type: 'uuid' },
    transactionId: { type: 'uuid' },
    direction: { type: 'string' },
    amount: money,
    currency,
    balanceBefore: money,
    balanceAfter: money,
    walletVersion: { type: 'bigint' },
    createdAt: timestamptz,
  },
});

export const InboxSchema = new EntitySchema<InboxRecord>({
  class: InboxRecord,
  tableName: 'inbox_messages',
  properties: {
    consumerName: { type: 'string', primary: true },
    messageId: { type: 'string', primary: true },
    payloadHash: { type: 'string' },
    receivedAt: timestamptz,
    processedAt: optionalTimestamptz,
  },
});

export const OutboxSchema = new EntitySchema<OutboxRecord>({
  class: OutboxRecord,
  tableName: 'outbox_messages',
  properties: {
    id: { type: 'uuid', primary: true },
    seq: { type: 'bigint', persist: false },
    aggregateId: { type: 'string' },
    eventType: { type: 'string' },
    payload: { type: 'json', columnType: 'jsonb' },
    occurredAt: timestamptz,
    attempts: { type: 'integer' },
    nextAttemptAt: timestamptz,
    publishedAt: optionalTimestamptz,
  },
});

export const ENTITIES = [WalletSchema, WagerTransactionSchema, LedgerEntrySchema, InboxSchema, OutboxSchema];
