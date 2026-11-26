import {
  FAILURE_RESOLUTION,
  FailureCode,
  InsufficientFundsError,
  InboxMessage,
  LedgerDirection,
  Money,
  OutboxMessage,
  WagerTransaction,
  WagerTransactionKind,
  WagerTransactionPendingReference,
  WagerTransactionProcessed,
  WagerTransactionRejected,
  WagerTransactionStatus,
  Wallet,
  WalletBalanceChanged,
  WalletLedgerEntry,
  type EventContext,
  type FailureResolution,
  type IntegrationEvent,
  type MoneyProps,
} from '../domain';
import { systemClock, type Clock } from '../shared/clock';
import { uuidv7 } from '../shared/uuid';
import type { CreateWalletCommand, SubmitContext, SubmitWagerTransactionCommand } from './commands';
import { IdempotencyConflictError, TransientInfrastructureError, WalletAlreadyExistsError, WalletNotFoundError } from './errors';
import { computePayloadHash } from './payload-hash';
import { noopLogger, noopMetrics, type Logger, type Metrics, type TxContext, type UnitOfWork } from './ports';

export interface ReferencePolicy {
  /** Total number of checks (the first one happens on submission) before giving up with REFERENCE_NOT_FOUND. */
  maxAttempts: number;
  baseDelayMs: number;
  maxDelayMs: number;
}

export const DEFAULT_REFERENCE_POLICY: ReferencePolicy = { maxAttempts: 8, baseDelayMs: 2_000, maxDelayMs: 300_000 };

export interface SubmissionResult {
  transactionId: string;
  status: WagerTransactionStatus;
  /** Wallet balance observed when the transaction reached its terminal state; null while PENDING_REFERENCE. */
  balance: MoneyProps | null;
  failureCode?: FailureCode;
  resolution?: FailureResolution;
  idempotentReplay: boolean;
}

export interface WalletView {
  id: string;
  playerId: string;
  balance: MoneyProps;
  version: number;
}

export type RetryOutcome = 'processed' | 'rejected' | 'pending' | 'skipped';

export interface EngineOptions {
  clock?: Clock;
  metrics?: Metrics;
  logger?: Logger;
  referencePolicy?: ReferencePolicy;
}

interface Outcome {
  result: SubmissionResult;
  /** set only when this call moved the transaction to a new status (drives metrics, after commit) */
  changedTo?: WagerTransactionStatus;
  kind: WagerTransactionKind;
  walletId: string;
  /** a re-evaluation that still lacked the reference (drives wager_reference_retries_total, after commit) */
  referenceMissed?: boolean;
}

/**
 * The single write-side use case shared by HTTP, SQS and the pending-reference worker.
 *
 * Concurrency: every balance change happens while holding `SELECT ... FOR UPDATE` on the wallet row, always acquired
 * FIRST (lock order: wallet -> transaction rows), so wallets never deadlock with each other or with the reference worker.
 */
export class WagerEngine {
  private readonly clock: Clock;
  private readonly metrics: Metrics;
  private readonly logger: Logger;
  private readonly policy: ReferencePolicy;

  constructor(private readonly uow: UnitOfWork, options: EngineOptions = {}) {
    this.clock = options.clock ?? systemClock;
    this.metrics = options.metrics ?? noopMetrics;
    this.logger = options.logger ?? noopLogger;
    this.policy = options.referencePolicy ?? DEFAULT_REFERENCE_POLICY;
  }

  // ------------------------------------------------------------------ wallets

  async createWallet(cmd: CreateWalletCommand, correlationId: string): Promise<WalletView> {
    const now = this.clock.now();
    const wallet = Wallet.open({ id: uuidv7(now.getTime()), playerId: cmd.playerId, initialBalance: cmd.initialBalance, now });
    await this.uow.run(async (tx) => {
      if (!(await tx.wallets.insertIfAbsent(wallet))) {
        throw new WalletAlreadyExistsError(`player ${cmd.playerId} already has a ${wallet.currency} wallet`);
      }
      if (wallet.balance.isPositive()) {
        const opening = WagerTransaction.createOpening({
          walletId: wallet.id,
          playerId: wallet.playerId,
          money: wallet.balance,
          correlationId,
          now,
        });
        await tx.transactions.insertIfAbsent(opening);
        const entry = WalletLedgerEntry.create({
          id: uuidv7(now.getTime()),
          walletId: wallet.id,
          transactionId: opening.id,
          direction: LedgerDirection.Credit,
          money: wallet.balance,
          balanceBefore: Money.zero(wallet.currency),
          balanceAfter: wallet.balance,
          walletVersion: wallet.version,
          createdAt: now,
        });
        await tx.ledger.insert(entry);
        opening.markProcessed(undefined, now, wallet.balance);
        await tx.transactions.save(opening);
        await this.emit(tx, WalletBalanceChanged.from(wallet, entry, { correlationId, occurredAt: now }));
      }
    });
    this.logger.info('wallet.created', { correlationId, walletId: wallet.id });
    return { id: wallet.id, playerId: wallet.playerId, balance: wallet.balance.toJSON(), version: wallet.version };
  }

  // ------------------------------------------------------------------ submit

  async submit(cmd: SubmitWagerTransactionCommand, ctx: SubmitContext): Promise<SubmissionResult> {
    const startedAt = performance.now();
    const payloadHash = computePayloadHash(cmd);
    let outcome: Outcome;
    let duplicate = false;
    try {
      const run = await this.uow.run(async (tx) => {
        let inbox: InboxMessage | undefined;
        if (ctx.inbox) {
          inbox = InboxMessage.receive({
            messageId: ctx.inbox.messageId,
            consumerName: ctx.inbox.consumerName,
            payloadHash: ctx.inbox.payloadHash,
            now: this.clock.now(),
          });
          if (!(await tx.inbox.receiveIfAbsent(inbox))) {
            // Already consumed (its effects were committed in the same transaction as this inbox row).
            const prior = await tx.inbox.find(ctx.inbox.consumerName, ctx.inbox.messageId);
            if (prior && !prior.matchesPayload(ctx.inbox.payloadHash)) {
              throw new IdempotencyConflictError(`messageId ${ctx.inbox.messageId} was already consumed with a different payload`);
            }
            const existing = await this.findExisting(tx, cmd);
            if (existing) return { outcome: this.replayOutcome(existing, cmd, payloadHash), duplicate: true };
            inbox = undefined; // inbox row without a transaction cannot happen; fall through and process normally
          }
        }
        const processed = await this.apply(tx, cmd, payloadHash, ctx);
        if (inbox) {
          inbox.markProcessed(this.clock.now());
          await tx.inbox.markProcessed(inbox);
        }
        return processed;
      });
      outcome = run.outcome;
      duplicate = run.duplicate;
    } catch (error) {
      this.metrics.observe('wager_processing_seconds', (performance.now() - startedAt) / 1000, { source: ctx.source, outcome: 'error' });
      throw error;
    }

    // Metrics and logs only after COMMIT: a rolled-back attempt must not be counted.
    if (duplicate || outcome.result.idempotentReplay) this.metrics.inc('wager_duplicates_total', { source: ctx.source });
    if (outcome.changedTo) this.metrics.inc('wager_transactions_total', { status: outcome.changedTo, kind: outcome.kind });
    this.metrics.observe('wager_processing_seconds', (performance.now() - startedAt) / 1000, {
      source: ctx.source,
      outcome: outcome.result.status,
    });
    this.logger.info('wager.submitted', {
      correlationId: ctx.correlationId,
      messageId: ctx.inbox?.messageId,
      transactionId: outcome.result.transactionId,
      walletId: outcome.walletId,
      providerId: cmd.providerId,
      status: outcome.result.status,
      failureCode: outcome.result.failureCode,
      replay: outcome.result.idempotentReplay,
    });
    return outcome.result;
  }

  private async apply(
    tx: TxContext,
    cmd: SubmitWagerTransactionCommand,
    payloadHash: string,
    ctx: SubmitContext,
  ): Promise<{ outcome: Outcome; duplicate: boolean }> {
    // Fast path (no lock): replays of finished work never touch the hot wallet row.
    const early = await this.findExisting(tx, cmd);
    if (early) return { outcome: this.replayOutcome(early, cmd, payloadHash), duplicate: true };

    const wallet = await tx.wallets.findByIdForUpdate(cmd.walletId);
    if (!wallet) throw new WalletNotFoundError(`wallet ${cmd.walletId} not found`);

    // Re-check under the wallet lock: a concurrent twin may have committed while we waited.
    const late = await this.findExisting(tx, cmd);
    if (late) return { outcome: this.replayOutcome(late, cmd, payloadHash), duplicate: true };

    const now = this.clock.now();
    const created = WagerTransaction.create({
      providerId: cmd.providerId,
      externalTransactionId: cmd.externalTransactionId,
      idempotencyKey: cmd.idempotencyKey,
      payloadHash,
      walletId: cmd.walletId,
      playerId: cmd.playerId,
      roundId: cmd.roundId,
      gameId: cmd.gameId,
      kind: cmd.kind,
      money: cmd.money,
      referenceExternalTransactionId: cmd.referenceExternalTransactionId,
      correlationId: ctx.correlationId,
      now,
    });
    if (!(await tx.transactions.insertIfAbsent(created))) {
      // Same key / external id claimed through ANOTHER wallet row: the database arbitrates, we report it.
      const winner = await this.findExisting(tx, cmd);
      if (winner) return { outcome: this.replayOutcome(winner, cmd, payloadHash), duplicate: true };
      throw new TransientInfrastructureError('transaction insert conflicted but no row is visible', 'serialization');
    }
    return { outcome: await this.evaluate(tx, wallet, created, ctx), duplicate: false };
  }

  private async findExisting(tx: TxContext, cmd: SubmitWagerTransactionCommand): Promise<WagerTransaction | null> {
    return (
      (await tx.transactions.findByIdempotencyKey(cmd.idempotencyKey)) ??
      (await tx.transactions.findByExternalId(cmd.providerId, cmd.externalTransactionId))
    );
  }

  /** The same key (or the same provider transaction id) with a different payload is a conflict, never a replay. */
  private replayOutcome(existing: WagerTransaction, cmd: SubmitWagerTransactionCommand, payloadHash: string): Outcome {
    if (existing.idempotencyKey !== cmd.idempotencyKey) {
      throw new IdempotencyConflictError(
        `transaction ${cmd.providerId}/${cmd.externalTransactionId} already exists under another idempotency key`,
      );
    }
    if (!existing.matchesPayload(payloadHash)) {
      throw new IdempotencyConflictError(`idempotency key ${cmd.idempotencyKey} was already used with a different payload`);
    }
    return { result: this.toResult(existing, true), kind: existing.kind, walletId: existing.walletId };
  }

  // ------------------------------------------------------------------ evaluation (shared by submit and retry)

  /**
   * Decides and persists the fate of `t` (PENDING or PENDING_REFERENCE) while the wallet row is locked.
   * Exactly one of: processed (ledger entry written when money moves), rejected, or (still) waiting for the reference.
   */
  private async evaluate(tx: TxContext, wallet: Wallet, t: WagerTransaction, ctx: SubmitContext): Promise<Outcome> {
    const now = this.clock.now();
    const evCtx: EventContext = { correlationId: ctx.correlationId, causationId: ctx.causationId ?? ctx.inbox?.messageId, occurredAt: now };
    const done = (changedTo?: WagerTransactionStatus): Outcome => ({
      result: this.toResult(t, false),
      changedTo,
      kind: t.kind,
      walletId: wallet.id,
    });

    if (t.playerId !== wallet.playerId) return this.reject(tx, wallet, t, FailureCode.PlayerMismatch, evCtx, done);
    if (t.money.currency !== wallet.currency) return this.reject(tx, wallet, t, FailureCode.CurrencyMismatch, evCtx, done);

    let reference: WagerTransaction | undefined;
    if (t.referenceExternalTransactionId !== undefined) {
      const found = await tx.transactions.findByExternalId(t.providerId, t.referenceExternalTransactionId);
      if (found && found.id === t.id) return this.reject(tx, wallet, t, FailureCode.ReferenceMismatch, evCtx, done);
      const waiting =
        !found || found.status === WagerTransactionStatus.Pending || found.status === WagerTransactionStatus.PendingReference;
      if (waiting) return this.referenceMiss(tx, wallet, t, evCtx, now, done);
      if (found.status !== WagerTransactionStatus.Processed) {
        return this.reject(tx, wallet, t, FailureCode.ReferenceNotProcessed, evCtx, done);
      }
      const problem = t.validateAgainst(found);
      if (problem) return this.reject(tx, wallet, t, problem, evCtx, done);
      if (t.isReversal() && (await tx.transactions.isReversed(found.id))) {
        return this.reject(tx, wallet, t, FailureCode.AlreadyReversed, evCtx, done);
      }
      reference = found;
    }

    if (!t.affectsBalance()) {
      // LOSS and zero-amount WIN: recorded, never touch balance or ledger.
      t.markProcessed(reference?.id, now, wallet.balance);
      await tx.transactions.save(t);
      await this.emit(tx, WagerTransactionProcessed.from(t, wallet, false, evCtx));
      await tx.transactions.wakeDependents(t.providerId, t.externalTransactionId, wallet.id);
      return done(WagerTransactionStatus.Processed);
    }

    const direction = t.ledgerDirectionFor(reference);
    const expectedVersion = wallet.version;
    let entry: WalletLedgerEntry;
    try {
      const movement = { transactionId: t.id, money: t.money, at: now };
      entry = direction === LedgerDirection.Debit ? wallet.debit(movement) : wallet.credit(movement);
    } catch (error) {
      if (error instanceof InsufficientFundsError) {
        // An overdrawing reversal is operationally different from a bet without funds (distinct codes, spec §7).
        const code = t.kind === WagerTransactionKind.Rollback ? FailureCode.ReversalWouldOverdraw : FailureCode.InsufficientFunds;
        return this.reject(tx, wallet, t, code, evCtx, done);
      }
      throw error;
    }

    await tx.wallets.saveBalance(wallet, expectedVersion);
    await tx.ledger.insert(entry);
    t.markProcessed(reference?.id, now, wallet.balance);
    await tx.transactions.save(t);
    await this.emit(tx, WagerTransactionProcessed.from(t, wallet, true, evCtx));
    await this.emit(tx, WalletBalanceChanged.from(wallet, entry, evCtx));
    await tx.transactions.wakeDependents(t.providerId, t.externalTransactionId, wallet.id);
    return done(WagerTransactionStatus.Processed);
  }

  private async reject(
    tx: TxContext,
    wallet: Wallet,
    t: WagerTransaction,
    code: FailureCode,
    evCtx: EventContext,
    done: (changedTo?: WagerTransactionStatus) => Outcome,
  ): Promise<Outcome> {
    t.reject(code, wallet.balance);
    await tx.transactions.save(t);
    await this.emit(tx, WagerTransactionRejected.from(t, code, evCtx));
    await tx.transactions.wakeDependents(t.providerId, t.externalTransactionId, wallet.id);
    return done(WagerTransactionStatus.Rejected);
  }

  private async referenceMiss(
    tx: TxContext,
    wallet: Wallet,
    t: WagerTransaction,
    evCtx: EventContext,
    now: Date,
    done: (changedTo?: WagerTransactionStatus) => Outcome,
  ): Promise<Outcome> {
    if (t.status === WagerTransactionStatus.Pending) {
      t.markPendingReference(this.nextAttemptAt(1, now));
      await tx.transactions.save(t);
      await this.emit(tx, WagerTransactionPendingReference.from(t, evCtx));
      return done(WagerTransactionStatus.PendingReference);
    }
    if (t.referenceAttempts >= this.policy.maxAttempts) {
      return { ...(await this.reject(tx, wallet, t, FailureCode.ReferenceNotFound, evCtx, done)), referenceMissed: true };
    }
    t.recordReferenceMiss(this.nextAttemptAt(t.referenceAttempts + 1, now));
    await tx.transactions.save(t);
    return { ...done(), referenceMissed: true }; // still waiting: no status change, no event
  }

  /** Exponential backoff: base * 2^(attempt-1), capped. No jitter so tests stay deterministic. */
  private nextAttemptAt(attempt: number, now: Date): Date {
    const delay = Math.min(this.policy.maxDelayMs, this.policy.baseDelayMs * 2 ** (attempt - 1));
    return new Date(now.getTime() + delay);
  }

  // ------------------------------------------------------------------ pending-reference worker

  /** Re-evaluates one PENDING_REFERENCE transaction. Safe to call from any number of instances at once. */
  async retryPendingReference(transactionId: string, walletId: string): Promise<RetryOutcome> {
    const outcome = await this.uow.run(async (tx) => {
      const wallet = await tx.wallets.findByIdForUpdate(walletId); // wallet lock FIRST (global lock order)
      if (!wallet) return undefined;
      const t = await tx.transactions.lockPendingReferenceIfDue(transactionId);
      if (!t) return undefined; // another instance already handled it, or it is not due anymore
      return this.evaluate(tx, wallet, t, { correlationId: t.correlationId, source: 'RETRY' });
    });
    if (!outcome) return 'skipped';
    // Metrics only after COMMIT, like submit().
    if (outcome.referenceMissed) this.metrics.inc('wager_reference_retries_total');
    if (outcome.changedTo) this.metrics.inc('wager_transactions_total', { status: outcome.changedTo, kind: outcome.kind });
    switch (outcome.result.status) {
      case WagerTransactionStatus.Processed:
        return 'processed';
      case WagerTransactionStatus.Rejected:
        return 'rejected';
      default:
        return 'pending';
    }
  }

  /**
   * Last resort for a message that can never be processed because of a permanent infrastructure/programming error
   * (it is about to go to the DLQ): persists it as FAILED so the provider can still query a definitive, auditable outcome.
   * Never moves money. Returns undefined when the wallet does not exist (nothing to attach the record to).
   */
  async recordFailed(cmd: SubmitWagerTransactionCommand, ctx: SubmitContext): Promise<SubmissionResult | undefined> {
    const payloadHash = computePayloadHash(cmd);
    return this.uow.run(async (tx) => {
      const wallet = await tx.wallets.findByIdForUpdate(cmd.walletId);
      if (!wallet) return undefined;
      const existing = await this.findExisting(tx, cmd);
      if (existing) return this.replayOutcome(existing, cmd, payloadHash).result;
      const t = WagerTransaction.create({ ...cmd, payloadHash, correlationId: ctx.correlationId, now: this.clock.now() });
      if (!(await tx.transactions.insertIfAbsent(t))) return undefined;
      t.fail(FailureCode.InternalError);
      await tx.transactions.save(t);
      return this.toResult(t, false);
    });
  }

  // ------------------------------------------------------------------ helpers

  private toResult(t: WagerTransaction, replay: boolean): SubmissionResult {
    return {
      transactionId: t.id,
      status: t.status,
      balance: t.observedBalance ? t.observedBalance.toJSON() : null,
      ...(t.failureCode ? { failureCode: t.failureCode, resolution: FAILURE_RESOLUTION[t.failureCode] } : {}),
      idempotentReplay: replay,
    };
  }

  private async emit(tx: TxContext, event: IntegrationEvent<unknown>): Promise<void> {
    await tx.outbox.enqueue(OutboxMessage.enqueue(event));
  }
}
