import { LockMode, type EntityName } from '@mikro-orm/core';
import type { EntityManager } from '@mikro-orm/postgresql';
import { TransientInfrastructureError } from '../../../application/errors';
import type {
  InboxRepository,
  LedgerEntryRow,
  LedgerReconciliationSnapshot,
  LedgerRepository,
  OutboxRepository,
  TxContext,
  WagerTransactionRepository,
  WalletRepository,
} from '../../../application/ports';
import type { InboxMessage } from '../../../domain/inbox-message';
import type { WalletLedgerEntry } from '../../../domain/ledger-entry';
import { Money } from '../../../domain/money';
import type { OutboxMessage } from '../../../domain/outbox-message';
import { WagerTransactionKind, WagerTransactionStatus, type WagerTransaction } from '../../../domain/wager-transaction';
import type { Wallet } from '../../../domain/wallet';
import { toPositional } from '../mikro-orm-driver';
import { int, str, type Row } from '../sql';
import { InboxRecord, LedgerEntryRecord, OutboxRecord, WagerTransactionRecord, WalletRecord } from './entities';
import {
  ledgerEntryData, toInbox, toLedgerEntry, toOutbox, toTransaction, toWallet, transactionInsertData, transactionStateData, walletData,
} from './mappers';

/**
 * Repositories over MikroORM's EntityManager. One EntityManager (fork) per unit of work = one SQL transaction.
 *
 * How each operation is expressed, and why:
 *  - reads                 -> em.find / em.findOne: ORM mapping, custom types, identity map of the unit of work;
 *  - the wallet lock       -> em.findOne with LockMode.PESSIMISTIC_WRITE (SELECT ... FOR UPDATE);
 *  - plain insert (ledger) -> Unit of Work: em.create + explicit em.flush() right away, so the row exists before the next step;
 *  - conditional writes    -> QueryBuilder, because the condition IS the correctness mechanism and must be one statement:
 *                             INSERT ... ON CONFLICT DO NOTHING (idempotency arbiter) and UPDATE ... WHERE version = expected;
 *  - native SQL            -> only where the ORM cannot express it: the DATABASE clock (`now()`, same time source for every
 *                             instance), FOR UPDATE SKIP LOCKED, and the single-statement reconciliation snapshot.
 *
 * Writes never rely on an implicit flush of a modified managed entity: a guarded UPDATE must not be replaced by an
 * unguarded one. After a native write the managed copy (if any) is evicted, so the identity map never serves stale state.
 */

/** Native SQL through the unit of work's connection and transaction. Placeholders are `$1..$n`. */
async function nativeQuery(em: EntityManager, text: string, params: unknown[] = []): Promise<Row[]> {
  const q = toPositional(text, params);
  return (await em.execute(q.text, q.params, 'all')) as Row[];
}

function evict<T extends object>(em: EntityManager, entity: EntityName<T> & { name: string }, id: unknown): void {
  const uow = em.getUnitOfWork();
  const managed = uow.getById<T>(entity.name, id as never);
  if (managed) uow.unsetIdentity(managed);
}

// ------------------------------------------------------------------ wallets

export class OrmWalletRepository implements WalletRepository {
  constructor(private readonly em: EntityManager) {}

  async insertIfAbsent(w: Wallet): Promise<boolean> {
    const res = await this.em
      .createQueryBuilder(WalletRecord)
      .insert(walletData(w))
      .onConflict(['playerId', 'currency'])
      .ignore()
      .execute('run');
    return res.affectedRows === 1;
  }

  async findById(id: string): Promise<Wallet | null> {
    const r = await this.em.findOne(WalletRecord, { id });
    return r ? toWallet(r) : null;
  }

  async findByIdForUpdate(id: string): Promise<Wallet | null> {
    // SELECT ... FOR UPDATE on this wallet row only (never a global lock). `refresh` re-reads the row after the lock is
    // granted, so the balance is the one committed by whoever held the lock before us.
    const r = await this.em.findOne(WalletRecord, { id }, { lockMode: LockMode.PESSIMISTIC_WRITE, refresh: true });
    return r ? toWallet(r) : null;
  }

  async saveBalance(w: Wallet, expectedVersion: number): Promise<void> {
    const res = await this.em
      .createQueryBuilder(WalletRecord)
      .update({ balance: w.balance.toString(), version: String(w.version), updatedAt: w.updatedAt })
      .where({ id: w.id, version: String(expectedVersion) })
      .execute('run');
    evict(this.em, WalletRecord, w.id);
    if (res.affectedRows !== 1) {
      throw new TransientInfrastructureError(`wallet ${w.id} changed concurrently (expected version ${expectedVersion})`, 'version_conflict');
    }
  }
}

// ------------------------------------------------------------------ wager transactions

const REVERSAL_KINDS = [WagerTransactionKind.Refund, WagerTransactionKind.Rollback];

export class OrmWagerTransactionRepository implements WagerTransactionRepository {
  constructor(private readonly em: EntityManager) {}

  async insertIfAbsent(t: WagerTransaction): Promise<boolean> {
    // ON CONFLICT without a target: neither the idempotency key nor (provider, external id) may exist. A concurrent
    // inserter makes this statement wait for its commit, so `false` is final. (A failed INSERT would abort the whole
    // PostgreSQL transaction, which is why the conflict is absorbed in the statement instead of caught as an error.)
    const res = await this.em.createQueryBuilder(WagerTransactionRecord).insert(transactionInsertData(t)).onConflict().ignore().execute('run');
    return res.affectedRows === 1;
  }

  async findById(id: string): Promise<WagerTransaction | null> {
    const r = await this.em.findOne(WagerTransactionRecord, { id });
    return r ? toTransaction(r) : null;
  }

  async findByIdempotencyKey(key: string): Promise<WagerTransaction | null> {
    const r = await this.em.findOne(WagerTransactionRecord, { idempotencyKey: key });
    return r ? toTransaction(r) : null;
  }

  async findByExternalId(providerId: string, externalTransactionId: string): Promise<WagerTransaction | null> {
    const r = await this.em.findOne(WagerTransactionRecord, { providerId, externalTransactionId });
    return r ? toTransaction(r) : null;
  }

  async save(t: WagerTransaction): Promise<void> {
    const res = await this.em.createQueryBuilder(WagerTransactionRecord).update(transactionStateData(t)).where({ id: t.id }).execute('run');
    evict(this.em, WagerTransactionRecord, t.id);
    if (res.affectedRows !== 1) throw new Error(`transaction ${t.id} not found while saving`);
  }

  async isReversed(referenceTransactionId: string): Promise<boolean> {
    const count = await this.em.count(WagerTransactionRecord, {
      referenceTransactionId,
      kind: { $in: REVERSAL_KINDS },
      status: WagerTransactionStatus.Processed,
    });
    return count > 0;
  }

  async wakeDependents(providerId: string, referenceExternalTransactionId: string, walletId: string): Promise<void> {
    // Database clock on purpose: "due" is evaluated with now() by every instance (see findDueForReferenceRetry).
    await nativeQuery(
      this.em,
      `UPDATE wager_transactions SET next_reference_attempt_at = now()
       WHERE provider_id = $1 AND reference_external_transaction_id = $2 AND wallet_id = $3 AND status = 'PENDING_REFERENCE'`,
      [providerId, referenceExternalTransactionId, walletId],
    );
  }

  async findDueForReferenceRetry(limit: number): Promise<Array<{ id: string; walletId: string }>> {
    const rows = await nativeQuery(
      this.em,
      `SELECT id, wallet_id FROM wager_transactions
       WHERE status = 'PENDING_REFERENCE' AND next_reference_attempt_at <= now()
       ORDER BY next_reference_attempt_at LIMIT $1`,
      [limit],
    );
    return rows.map((r) => ({ id: str(r, 'id'), walletId: str(r, 'wallet_id') }));
  }

  async lockPendingReferenceIfDue(id: string): Promise<WagerTransaction | null> {
    // Lock the row only if it is still pending AND due by the database clock; then load it through the ORM.
    const locked = await nativeQuery(
      this.em,
      `SELECT id FROM wager_transactions
       WHERE id = $1 AND status = 'PENDING_REFERENCE' AND next_reference_attempt_at <= now() FOR UPDATE`,
      [id],
    );
    if (locked.length === 0) return null;
    const r = await this.em.findOne(WagerTransactionRecord, { id }, { refresh: true });
    return r ? toTransaction(r) : null;
  }
}

// ------------------------------------------------------------------ ledger

export class OrmLedgerRepository implements LedgerRepository {
  constructor(private readonly em: EntityManager) {}

  async insert(e: WalletLedgerEntry): Promise<void> {
    // Unit of Work, flushed explicitly: the entry must exist (and pass the chain trigger) before the transaction moves on.
    this.em.create(LedgerEntryRecord, ledgerEntryData(e));
    await this.em.flush();
  }

  async list(walletId: string, afterSeq: string | null, limit: number): Promise<LedgerEntryRow[]> {
    const rows = await this.em.find(
      LedgerEntryRecord,
      { walletId, seq: { $gt: afterSeq ?? '0' } },
      { orderBy: { seq: 'asc' }, limit },
    );
    return rows.map((r) => ({ seq: String(r.seq), entry: toLedgerEntry(r) }));
  }

  async reconcile(walletId: string): Promise<LedgerReconciliationSnapshot | null> {
    // ONE statement = ONE MVCC snapshot of the wallet row and its whole ledger, even while writers keep committing.
    // Two ORM queries would be two snapshots, and could report a divergence that never existed.
    const rows = await nativeQuery(
      this.em,
      `WITH e AS (
         SELECT direction, amount, balance_before,
                lag(balance_after, 1, 0::numeric) OVER (ORDER BY wallet_version) AS prev_after
         FROM wallet_ledger_entries WHERE wallet_id = $1
       )
       SELECT w.currency::text AS currency, w.balance::text AS stored,
              COALESCE(SUM(CASE WHEN e.direction = 'CREDIT' THEN e.amount ELSE -e.amount END), 0)::text AS calculated,
              count(e.direction)::text AS entries,
              (count(*) FILTER (WHERE e.balance_before <> e.prev_after))::text AS breaks
       FROM wallets w LEFT JOIN e ON true
       WHERE w.id = $1
       GROUP BY w.id`,
      [walletId],
    );
    const r = rows[0];
    if (!r) return null;
    const currency = str(r, 'currency');
    return {
      walletId,
      currency,
      storedBalance: Money.from({ amount: str(r, 'stored'), currency }),
      calculatedBalance: signedMoney(str(r, 'calculated'), currency),
      checkedEntries: int(r, 'entries'),
      chainBreaks: int(r, 'breaks'),
    };
  }
}

/** A corrupted ledger may sum to a negative value; Money.from rejects negatives, so build it from zero. */
function signedMoney(amount: string, currency: string): Money {
  if (amount.startsWith('-')) return Money.zero(currency).subtract(Money.from({ amount: amount.slice(1), currency }));
  return Money.from({ amount, currency });
}

// ------------------------------------------------------------------ inbox

export class OrmInboxRepository implements InboxRepository {
  constructor(private readonly em: EntityManager) {}

  async receiveIfAbsent(m: InboxMessage): Promise<boolean> {
    const res = await this.em
      .createQueryBuilder(InboxRecord)
      .insert({ consumerName: m.consumerName, messageId: m.messageId, payloadHash: m.payloadHash, receivedAt: m.receivedAt })
      .onConflict(['consumerName', 'messageId'])
      .ignore()
      .execute('run');
    return res.affectedRows === 1;
  }

  async find(consumerName: string, messageId: string): Promise<InboxMessage | null> {
    const r = await this.em.findOne(InboxRecord, { consumerName, messageId });
    return r ? toInbox(r) : null;
  }

  async markProcessed(m: InboxMessage): Promise<void> {
    await this.em
      .createQueryBuilder(InboxRecord)
      .update({ processedAt: m.processedAt ?? new Date() })
      .where({ consumerName: m.consumerName, messageId: m.messageId })
      .execute('run');
    evict(this.em, InboxRecord, [m.consumerName, m.messageId]);
  }
}

// ------------------------------------------------------------------ outbox

export class OrmOutboxRepository implements OutboxRepository {
  constructor(private readonly em: EntityManager) {}

  async enqueue(m: OutboxMessage): Promise<void> {
    await this.em
      .createQueryBuilder(OutboxRecord)
      .insert({
        id: m.id,
        aggregateId: m.aggregateId,
        eventType: m.eventType,
        payload: m.payload as Record<string, unknown>,
        occurredAt: m.occurredAt,
        attempts: m.attempts,
        nextAttemptAt: m.nextAttemptAt ?? m.occurredAt,
      })
      .onConflict('id')
      .ignore()
      .execute('run');
  }

  async lockDue(limit: number): Promise<OutboxMessage[]> {
    // SKIP LOCKED: concurrent publishers never claim the same row; the claim lives as long as this transaction.
    const locked = await nativeQuery(
      this.em,
      `SELECT id FROM outbox_messages WHERE published_at IS NULL AND next_attempt_at <= now()
       ORDER BY seq LIMIT $1 FOR UPDATE SKIP LOCKED`,
      [limit],
    );
    if (locked.length === 0) return [];
    const rows = await this.em.find(
      OutboxRecord,
      { id: { $in: locked.map((r) => str(r, 'id')) } },
      { orderBy: { seq: 'asc' }, refresh: true },
    );
    return rows.map(toOutbox);
  }

  async save(m: OutboxMessage): Promise<void> {
    await this.em
      .createQueryBuilder(OutboxRecord)
      .update({ attempts: m.attempts, nextAttemptAt: m.nextAttemptAt ?? new Date(), publishedAt: m.publishedAt ?? null })
      .where({ id: m.id })
      .execute('run');
    evict(this.em, OutboxRecord, m.id);
  }

  async oldestPendingAgeSeconds(): Promise<number> {
    const rows = await nativeQuery(
      this.em,
      `SELECT COALESCE(EXTRACT(EPOCH FROM (now() - (SELECT occurred_at FROM outbox_messages WHERE published_at IS NULL ORDER BY seq LIMIT 1))), 0)::text AS age`,
    );
    return Math.max(0, Number(rows[0]?.age ?? 0));
  }
}

export function buildOrmTxContext(em: EntityManager): TxContext {
  return {
    wallets: new OrmWalletRepository(em),
    transactions: new OrmWagerTransactionRepository(em),
    ledger: new OrmLedgerRepository(em),
    inbox: new OrmInboxRepository(em),
    outbox: new OrmOutboxRepository(em),
  };
}
