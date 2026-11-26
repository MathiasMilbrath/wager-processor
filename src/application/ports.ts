import type { InboxMessage } from '../domain/inbox-message';
import type { WalletLedgerEntry } from '../domain/ledger-entry';
import type { Money } from '../domain/money';
import type { OutboxMessage } from '../domain/outbox-message';
import type { WagerTransaction } from '../domain/wager-transaction';
import type { Wallet } from '../domain/wallet';

// ------------------------------------------------------------------ persistence ports

export interface WalletRepository {
  /** Inserts the wallet. Returns false when (playerId, currency) already has a wallet. */
  insertIfAbsent(wallet: Wallet): Promise<boolean>;
  findById(id: string): Promise<Wallet | null>;
  /** SELECT ... FOR UPDATE: the per-wallet lock that serializes every balance change. */
  findByIdForUpdate(id: string): Promise<Wallet | null>;
  /** UPDATE ... WHERE id AND version = expectedVersion. Throws TransientInfrastructureError when nothing was updated. */
  saveBalance(wallet: Wallet, expectedVersion: number): Promise<void>;
}

export interface WagerTransactionRepository {
  /** Inserts when neither the idempotency key nor (providerId, externalTransactionId) exists. Returns false otherwise. */
  insertIfAbsent(tx: WagerTransaction): Promise<boolean>;
  findById(id: string): Promise<WagerTransaction | null>;
  findByIdempotencyKey(key: string): Promise<WagerTransaction | null>;
  findByExternalId(providerId: string, externalTransactionId: string): Promise<WagerTransaction | null>;
  /** Persists the mutable columns (status, failure code, reference, attempts, observed balance, ...). */
  save(tx: WagerTransaction): Promise<void>;
  /** True if a PROCESSED REFUND/ROLLBACK already references this transaction. */
  isReversed(referenceTransactionId: string): Promise<boolean>;
  /** Makes PENDING_REFERENCE rows of the same wallet waiting for this provider transaction due immediately. */
  wakeDependents(providerId: string, referenceExternalTransactionId: string, walletId: string): Promise<void>;
  /** PENDING_REFERENCE rows whose next attempt is due (database clock). */
  findDueForReferenceRetry(limit: number): Promise<Array<{ id: string; walletId: string }>>;
  /** Locks the row only if it is still PENDING_REFERENCE and due (database clock). */
  lockPendingReferenceIfDue(id: string): Promise<WagerTransaction | null>;
}

export interface LedgerEntryRow {
  seq: string;
  entry: WalletLedgerEntry;
}

export interface LedgerReconciliationSnapshot {
  walletId: string;
  currency: string;
  storedBalance: Money;
  calculatedBalance: Money;
  checkedEntries: number;
  /** Entries whose balanceBefore does not equal the previous entry's balanceAfter. */
  chainBreaks: number;
}

export interface LedgerRepository {
  insert(entry: WalletLedgerEntry): Promise<void>;
  /** Entries with seq > afterSeq, ascending, at most `limit`. */
  list(walletId: string, afterSeq: string | null, limit: number): Promise<LedgerEntryRow[]>;
  /** One statement = one consistent snapshot of the wallet row and its whole ledger. */
  reconcile(walletId: string): Promise<LedgerReconciliationSnapshot | null>;
}

export interface InboxRepository {
  /** Inserts the inbox record. Returns false when (consumerName, messageId) already exists. */
  receiveIfAbsent(message: InboxMessage): Promise<boolean>;
  find(consumerName: string, messageId: string): Promise<InboxMessage | null>;
  markProcessed(message: InboxMessage): Promise<void>;
}

export interface OutboxRepository {
  enqueue(message: OutboxMessage): Promise<void>;
  /** Due, unpublished messages, ordered by insertion, locked with FOR UPDATE SKIP LOCKED. */
  lockDue(limit: number): Promise<OutboxMessage[]>;
  save(message: OutboxMessage): Promise<void>;
  /** Age in seconds of the oldest unpublished message (0 when none): the "outbox lag". */
  oldestPendingAgeSeconds(): Promise<number>;
}

export interface TxContext {
  wallets: WalletRepository;
  transactions: WagerTransactionRepository;
  ledger: LedgerRepository;
  inbox: InboxRepository;
  outbox: OutboxRepository;
}

/** Runs `fn` inside ONE SQL transaction: inbox, wallet, ledger, transaction row and outbox commit together or not at all. */
export interface UnitOfWork {
  run<T>(fn: (tx: TxContext) => Promise<T>): Promise<T>;
}

// ------------------------------------------------------------------ messaging ports

export interface EventPublisher {
  /** Publishes the outbox message; must throw on failure. Safe to call more than once for the same id. */
  publish(message: OutboxMessage): Promise<void>;
}

// ------------------------------------------------------------------ cross-cutting ports

export type Labels = Record<string, string>;

export interface Metrics {
  inc(name: string, labels?: Labels, value?: number): void;
  set(name: string, value: number, labels?: Labels): void;
  observe(name: string, seconds: number, labels?: Labels): void;
}

export type LogFields = Record<string, unknown>;

export interface Logger {
  debug(message: string, fields?: LogFields): void;
  info(message: string, fields?: LogFields): void;
  warn(message: string, fields?: LogFields): void;
  error(message: string, fields?: LogFields): void;
}

/** Test-only hooks to simulate crashes. Production wiring uses NoFaults. */
export interface FaultInjector {
  /** Called inside the SQL transaction after all writes, right before COMMIT. May throw. */
  beforeCommit(): Promise<void> | void;
  /** Called after COMMIT and before the broker ack. May kill the process. */
  afterCommitBeforeAck(): Promise<void> | void;
}

export const NoFaults: FaultInjector = {
  beforeCommit: () => undefined,
  afterCommitBeforeAck: () => undefined,
};

export const noopMetrics: Metrics = {
  inc: () => undefined,
  set: () => undefined,
  observe: () => undefined,
};

export const noopLogger: Logger = {
  debug: () => undefined,
  info: () => undefined,
  warn: () => undefined,
  error: () => undefined,
};
