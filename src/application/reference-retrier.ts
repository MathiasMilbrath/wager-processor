import { TransientInfrastructureError } from './errors';
import { noopLogger, type Logger, type UnitOfWork } from './ports';
import type { WagerEngine } from './wager-engine';

/** Scheduled worker for PENDING_REFERENCE rows. Safe with N instances: the engine serializes on the wallet lock. */
export class ReferenceRetrier {
  constructor(
    private readonly uow: UnitOfWork,
    private readonly engine: WagerEngine,
    private readonly options: { batchSize: number; logger?: Logger },
  ) {}

  async runOnce(): Promise<{ processed: number; rejected: number; pending: number; skipped: number; errors: number }> {
    const due = await this.uow.run((tx) => tx.transactions.findDueForReferenceRetry(this.options.batchSize));
    const totals = { processed: 0, rejected: 0, pending: 0, skipped: 0, errors: 0 };
    for (const row of due) {
      try {
        totals[await this.engine.retryPendingReference(row.id, row.walletId)]++;
      } catch (error) {
        totals.errors++;
        if (!(error instanceof TransientInfrastructureError)) {
          (this.options.logger ?? noopLogger).error('reference_retry.failed', { transactionId: row.id, walletId: row.walletId, error: (error as Error).message });
        }
      }
    }
    return totals;
  }
}
