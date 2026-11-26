import { type Money, type MoneyProps } from '../domain';
import type { LedgerDirection } from '../domain';
import { FAILURE_RESOLUTION } from '../domain/failure-code';
import { ValidationError, TransactionNotFoundError, WalletNotFoundError } from './errors';
import { noopLogger, noopMetrics, type Logger, type Metrics, type UnitOfWork } from './ports';
import type { SubmissionResult, WalletView } from './wager-engine';

export interface LedgerEntryView {
  id: string;
  transactionId: string;
  direction: LedgerDirection;
  money: MoneyProps;
  balanceBefore: MoneyProps;
  balanceAfter: MoneyProps;
  walletVersion: number;
  createdAt: string;
}

export interface LedgerPage {
  items: LedgerEntryView[];
  nextCursor: string | null;
}

export interface ReconciliationReport {
  walletId: string;
  storedBalance: MoneyProps;
  calculatedBalance: MoneyProps;
  difference: MoneyProps;
  consistent: boolean;
  checkedEntries: number;
  /** entries whose balanceBefore does not continue from the previous entry */
  chainBreaks: number;
}

export function encodeCursor(seq: string): string {
  return Buffer.from(JSON.stringify({ v: 1, s: seq }), 'utf8').toString('base64url');
}

export function decodeCursor(cursor: string): string {
  try {
    const parsed = JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')) as { v?: number; s?: unknown };
    if (parsed.v === 1 && typeof parsed.s === 'string' && /^\d{1,19}$/.test(parsed.s)) return parsed.s;
  } catch {
    /* fall through */
  }
  throw new ValidationError([{ field: 'cursor', message: 'invalid cursor' }]);
}

export class WagerQueries {
  constructor(
    private readonly uow: UnitOfWork,
    private readonly options: { metrics?: Metrics; logger?: Logger } = {},
  ) {}

  async getWallet(id: string): Promise<WalletView> {
    const w = await this.uow.run((tx) => tx.wallets.findById(id));
    if (!w) throw new WalletNotFoundError(`wallet ${id} not found`);
    return { id: w.id, playerId: w.playerId, balance: w.balance.toJSON(), version: w.version };
  }

  async ledger(walletId: string, cursor: string | undefined, limit: number): Promise<LedgerPage> {
    const after = cursor === undefined || cursor === '' ? null : decodeCursor(cursor);
    const rows = await this.uow.run(async (tx) => {
      if (!(await tx.wallets.findById(walletId))) throw new WalletNotFoundError(`wallet ${walletId} not found`);
      return tx.ledger.list(walletId, after, limit + 1);
    });
    const page = rows.slice(0, limit);
    return {
      items: page.map(({ entry }) => ({
        id: entry.id,
        transactionId: entry.transactionId,
        direction: entry.direction,
        money: entry.money.toJSON(),
        balanceBefore: entry.balanceBefore.toJSON(),
        balanceAfter: entry.balanceAfter.toJSON(),
        walletVersion: entry.walletVersion,
        createdAt: entry.createdAt.toISOString(),
      })),
      nextCursor: rows.length > limit ? encodeCursor(page[page.length - 1]!.seq) : null,
    };
  }

  async transactionById(id: string): Promise<SubmissionResult> {
    const t = await this.uow.run((tx) => tx.transactions.findById(id));
    if (!t) throw new TransactionNotFoundError(`transaction ${id} not found`);
    return this.view(t);
  }

  async transactionByExternalId(providerId: string, externalId: string): Promise<SubmissionResult> {
    const t = await this.uow.run((tx) => tx.transactions.findByExternalId(providerId, externalId));
    if (!t) throw new TransactionNotFoundError(`transaction ${providerId}/${externalId} not found`);
    return this.view(t);
  }

  /** Compares the materialized balance with the one rebuilt from the ledger. Never "fixes" anything. */
  async reconcile(walletId: string): Promise<ReconciliationReport> {
    const snap = await this.uow.run((tx) => tx.ledger.reconcile(walletId));
    if (!snap) throw new WalletNotFoundError(`wallet ${walletId} not found`);
    const difference = snap.storedBalance.subtract(snap.calculatedBalance);
    const consistent = difference.isZero() && snap.chainBreaks === 0;
    if (!consistent) {
      (this.options.metrics ?? noopMetrics).inc('wager_reconciliation_divergences_total');
      (this.options.logger ?? noopLogger).error('reconciliation.divergence', {
        walletId,
        difference: difference.toString(),
        chainBreaks: snap.chainBreaks,
        checkedEntries: snap.checkedEntries,
      });
    }
    return {
      walletId,
      storedBalance: snap.storedBalance.toJSON(),
      calculatedBalance: snap.calculatedBalance.toJSON(),
      difference: difference.toJSON(),
      consistent,
      checkedEntries: snap.checkedEntries,
      chainBreaks: snap.chainBreaks,
    };
  }

  private view(t: import('../domain').WagerTransaction): SubmissionResult {
    return {
      transactionId: t.id,
      status: t.status,
      balance: t.observedBalance ? t.observedBalance.toJSON() : null,
      ...(t.failureCode ? { failureCode: t.failureCode, resolution: FAILURE_RESOLUTION[t.failureCode] } : {}),
      idempotentReplay: false,
    };
  }
}

