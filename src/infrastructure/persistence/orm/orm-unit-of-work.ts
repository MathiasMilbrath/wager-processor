import type { EntityManager, MikroORM } from '@mikro-orm/postgresql';
import type { FaultInjector, Metrics, TxContext, UnitOfWork } from '../../../application/ports';
import { NoFaults, noopMetrics } from '../../../application/ports';
import { toApplicationError } from '../sql';
import { buildOrmTxContext } from './orm-repositories';

export interface UnitOfWorkOptions {
  /** `SET LOCAL lock_timeout`: how long a transaction waits for a wallet lock before failing as transient. */
  lockTimeoutMs?: number;
  faults?: FaultInjector;
  metrics?: Metrics;
}

/**
 * One `run` = one forked EntityManager = one SQL transaction (`em.transactional`): inbox, wallet, ledger, transaction row
 * and outbox commit together or not at all. The fork gives every unit of work its own, empty identity map, so nothing
 * read by one request can leak into another.
 */
export class MikroOrmUnitOfWork implements UnitOfWork {
  private readonly lockTimeoutMs: number;
  private readonly faults: FaultInjector;
  private readonly metrics: Metrics;

  constructor(private readonly orm: MikroORM, options: UnitOfWorkOptions = {}) {
    this.lockTimeoutMs = options.lockTimeoutMs ?? 5000;
    this.faults = options.faults ?? NoFaults;
    this.metrics = options.metrics ?? noopMetrics;
  }

  async run<T>(fn: (tx: TxContext) => Promise<T>): Promise<T> {
    try {
      return await this.orm.em.fork().transactional(async (em: EntityManager) => {
        // Transaction-local: bounded wait for row locks (a timeout becomes a transient error, safe to retry).
        await em.execute(`SELECT set_config('lock_timeout', ?, true)`, [`${this.lockTimeoutMs}ms`]);
        const result = await fn(buildOrmTxContext(em));
        // After all writes, right before COMMIT: a throw here rolls everything back (crash-before-commit simulation).
        await this.faults.beforeCommit();
        return result;
      });
    } catch (error) {
      throw toApplicationError(error, this.metrics);
    }
  }
}
