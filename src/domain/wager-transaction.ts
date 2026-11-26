import { InvalidTransactionError, InvalidTransactionStateError } from './errors';
import { FailureCode } from './failure-code';
import { LedgerDirection } from './ledger-entry';
import { Money } from './money';
import { uuidv7 } from '../shared/uuid';

export enum WagerTransactionKind {
  Opening = 'OPENING', // internal: opening credit of a wallet
  Bet = 'BET',
  Win = 'WIN',
  Loss = 'LOSS',
  Refund = 'REFUND',
  Rollback = 'ROLLBACK',
}

export enum WagerTransactionStatus {
  Pending = 'PENDING', // accepted, not applied yet
  PendingReference = 'PENDING_REFERENCE', // waiting for the referenced transaction
  Processed = 'PROCESSED', // applied (terminal)
  Rejected = 'REJECTED', // business rule violation (terminal)
  Failed = 'FAILED', // permanent infrastructure error (terminal, auditable)
}

/** Kinds that providers may submit (OPENING is internal only). */
export const EXTERNAL_KINDS: readonly WagerTransactionKind[] = [
  WagerTransactionKind.Bet,
  WagerTransactionKind.Win,
  WagerTransactionKind.Loss,
  WagerTransactionKind.Refund,
  WagerTransactionKind.Rollback,
];

/**
 * Valid transitions (everything else throws InvalidTransactionStateError):
 *
 *   PENDING            -> PROCESSED | REJECTED | PENDING_REFERENCE | FAILED
 *   PENDING_REFERENCE  -> PROCESSED | REJECTED | FAILED        (and stays PENDING_REFERENCE via recordReferenceMiss)
 *   PROCESSED | REJECTED | FAILED -> (terminal, nothing)
 */
const TERMINAL: ReadonlySet<WagerTransactionStatus> = new Set([
  WagerTransactionStatus.Processed,
  WagerTransactionStatus.Rejected,
  WagerTransactionStatus.Failed,
]);

export interface CreateWagerTransactionProps {
  id?: string;
  providerId: string;
  externalTransactionId: string;
  idempotencyKey: string;
  payloadHash: string;
  walletId: string;
  playerId: string;
  roundId: string;
  gameId: string;
  kind: WagerTransactionKind;
  money: Money;
  referenceExternalTransactionId?: string;
  correlationId: string;
  now?: Date;
}

export interface WagerTransactionState {
  id: string;
  providerId: string;
  externalTransactionId: string;
  idempotencyKey: string;
  payloadHash: string;
  walletId: string;
  playerId: string;
  roundId: string;
  gameId: string;
  kind: WagerTransactionKind;
  money: Money;
  referenceExternalTransactionId?: string;
  correlationId: string;
  createdAt: Date;
  status: WagerTransactionStatus;
  referenceTransactionId?: string;
  failureCode?: FailureCode;
  processedAt?: Date;
  /** Wallet balance observed when the transaction reached a terminal state (returned on replays). */
  observedBalance?: Money;
  referenceAttempts: number;
  nextReferenceAttemptAt?: Date;
}

export class WagerTransaction {
  private constructor(
    public readonly id: string,
    public readonly providerId: string,
    public readonly externalTransactionId: string,
    public readonly idempotencyKey: string,
    public readonly payloadHash: string,
    public readonly walletId: string,
    public readonly playerId: string,
    public readonly roundId: string,
    public readonly gameId: string,
    public readonly kind: WagerTransactionKind,
    public readonly money: Money,
    /** id at the provider, NOT the internal id */
    public readonly referenceExternalTransactionId: string | undefined,
    public readonly correlationId: string,
    public readonly createdAt: Date,
    private _status: WagerTransactionStatus,
    private _referenceTransactionId?: string,
    private _failureCode?: FailureCode,
    private _processedAt?: Date,
    private _observedBalance?: Money,
    private _referenceAttempts: number = 0,
    private _nextReferenceAttemptAt?: Date,
  ) {}

  /**
   * Shape rules per kind. Returns a human-readable problem or undefined.
   * Shared by `create` (throws) and by input validation (reports an issue).
   */
  static validateShape(
    kind: WagerTransactionKind,
    money: Money,
    referenceExternalTransactionId: string | undefined,
  ): string | undefined {
    const hasReference = referenceExternalTransactionId !== undefined;
    switch (kind) {
      case WagerTransactionKind.Opening:
        return hasReference ? 'OPENING cannot carry a reference' : undefined;
      case WagerTransactionKind.Bet:
        if (hasReference) return 'BET cannot carry a referenceExternalTransactionId';
        if (!money.isPositive()) return 'BET amount must be greater than zero';
        return undefined;
      case WagerTransactionKind.Win:
      case WagerTransactionKind.Loss:
        // a zero WIN/LOSS is legitimate (provider reporting an empty outcome); it never moves the balance
        return undefined;
      case WagerTransactionKind.Refund:
      case WagerTransactionKind.Rollback:
        if (!hasReference) return `${kind} requires referenceExternalTransactionId`;
        if (!money.isPositive()) return `${kind} amount must be greater than zero`;
        return undefined;
    }
  }

  /** Born PENDING. Validates the reference requirement per kind. OPENING must use createOpening. */
  static create(props: CreateWagerTransactionProps): WagerTransaction {
    if (props.kind === WagerTransactionKind.Opening) {
      throw new InvalidTransactionError('OPENING is internal and cannot be created from a submission');
    }
    const problem = WagerTransaction.validateShape(props.kind, props.money, props.referenceExternalTransactionId);
    if (problem) throw new InvalidTransactionError(problem);
    return WagerTransaction.build(props);
  }

  /** Internal opening credit of a wallet. Born PENDING; the caller marks it processed. */
  static createOpening(props: { walletId: string; playerId: string; money: Money; correlationId: string; now?: Date }): WagerTransaction {
    if (!props.money.isPositive()) {
      throw new InvalidTransactionError('OPENING amount must be greater than zero');
    }
    const id = uuidv7();
    return WagerTransaction.build({
      id,
      providerId: 'internal',
      externalTransactionId: `opening:${props.walletId}`,
      idempotencyKey: `internal:opening:${props.walletId}`,
      payloadHash: 'internal',
      walletId: props.walletId,
      playerId: props.playerId,
      roundId: 'opening',
      gameId: 'internal',
      kind: WagerTransactionKind.Opening,
      money: props.money,
      correlationId: props.correlationId,
      now: props.now,
    });
  }

  static rehydrate(state: WagerTransactionState): WagerTransaction {
    return new WagerTransaction(
      state.id,
      state.providerId,
      state.externalTransactionId,
      state.idempotencyKey,
      state.payloadHash,
      state.walletId,
      state.playerId,
      state.roundId,
      state.gameId,
      state.kind,
      state.money,
      state.referenceExternalTransactionId,
      state.correlationId,
      state.createdAt,
      state.status,
      state.referenceTransactionId,
      state.failureCode,
      state.processedAt,
      state.observedBalance,
      state.referenceAttempts,
      state.nextReferenceAttemptAt,
    );
  }

  private static build(props: CreateWagerTransactionProps): WagerTransaction {
    const now = props.now ?? new Date();
    return new WagerTransaction(
      props.id ?? uuidv7(now.getTime()),
      props.providerId,
      props.externalTransactionId,
      props.idempotencyKey,
      props.payloadHash,
      props.walletId,
      props.playerId,
      props.roundId,
      props.gameId,
      props.kind,
      props.money,
      props.referenceExternalTransactionId,
      props.correlationId,
      now,
      WagerTransactionStatus.Pending,
    );
  }

  // ---- state accessors

  get status(): WagerTransactionStatus {
    return this._status;
  }
  get referenceTransactionId(): string | undefined {
    return this._referenceTransactionId;
  }
  get failureCode(): FailureCode | undefined {
    return this._failureCode;
  }
  get processedAt(): Date | undefined {
    return this._processedAt;
  }
  get observedBalance(): Money | undefined {
    return this._observedBalance;
  }
  get referenceAttempts(): number {
    return this._referenceAttempts;
  }
  get nextReferenceAttemptAt(): Date | undefined {
    return this._nextReferenceAttemptAt;
  }

  // ---- transitions (throw InvalidTransactionStateError when the current state does not allow them)

  markProcessed(referenceTransactionId: string | undefined, at: Date, observedBalance: Money): void {
    this.assertNotTerminal('markProcessed');
    this._status = WagerTransactionStatus.Processed;
    this._referenceTransactionId = referenceTransactionId;
    this._processedAt = at;
    this._observedBalance = observedBalance;
    this._nextReferenceAttemptAt = undefined;
  }

  /** PENDING -> PENDING_REFERENCE. Counts as the first reference miss. */
  markPendingReference(nextAttemptAt: Date): void {
    if (this._status !== WagerTransactionStatus.Pending) {
      throw new InvalidTransactionStateError(`markPendingReference not allowed from ${this._status}`);
    }
    this._status = WagerTransactionStatus.PendingReference;
    this._referenceAttempts = 1;
    this._nextReferenceAttemptAt = nextAttemptAt;
  }

  /** PENDING_REFERENCE stays PENDING_REFERENCE: one more miss, schedule the next check. */
  recordReferenceMiss(nextAttemptAt: Date): void {
    if (this._status !== WagerTransactionStatus.PendingReference) {
      throw new InvalidTransactionStateError(`recordReferenceMiss not allowed from ${this._status}`);
    }
    this._referenceAttempts += 1;
    this._nextReferenceAttemptAt = nextAttemptAt;
  }

  reject(code: FailureCode, observedBalance: Money): void {
    this.assertNotTerminal('reject');
    this._status = WagerTransactionStatus.Rejected;
    this._failureCode = code;
    this._observedBalance = observedBalance;
    this._nextReferenceAttemptAt = undefined;
  }

  fail(code: FailureCode): void {
    this.assertNotTerminal('fail');
    this._status = WagerTransactionStatus.Failed;
    this._failureCode = code;
    this._nextReferenceAttemptAt = undefined;
  }

  // ---- domain queries

  isTerminal(): boolean {
    return TERMINAL.has(this._status);
  }

  /** false for LOSS and for zero-amount WIN: they are recorded but never touch the ledger. */
  affectsBalance(): boolean {
    return this.kind !== WagerTransactionKind.Loss && !this.money.isZero();
  }

  requiresReference(): boolean {
    return this.kind === WagerTransactionKind.Refund || this.kind === WagerTransactionKind.Rollback;
  }

  isReversal(): boolean {
    return this.requiresReference();
  }

  matchesPayload(payloadHash: string): boolean {
    return this.payloadHash === payloadHash;
  }

  /** Kinds this operation is allowed to reference. */
  allowedReferenceKinds(): readonly WagerTransactionKind[] {
    switch (this.kind) {
      case WagerTransactionKind.Refund:
        return [WagerTransactionKind.Bet];
      case WagerTransactionKind.Rollback:
        return [WagerTransactionKind.Bet, WagerTransactionKind.Win, WagerTransactionKind.Refund];
      case WagerTransactionKind.Win:
      case WagerTransactionKind.Loss:
        return [WagerTransactionKind.Bet];
      default:
        return [];
    }
  }

  /**
   * Checks this operation against the (PROCESSED) transaction it references.
   * Returns the FailureCode to reject with, or undefined when consistent.
   * Provider equality holds by construction (the reference is resolved by providerId) but is checked anyway.
   */
  validateAgainst(reference: WagerTransaction): FailureCode | undefined {
    if (!this.allowedReferenceKinds().includes(reference.kind)) return FailureCode.InvalidReferenceKind;
    if (
      reference.providerId !== this.providerId ||
      reference.playerId !== this.playerId ||
      reference.walletId !== this.walletId ||
      reference.money.currency !== this.money.currency ||
      reference.roundId !== this.roundId
    ) {
      return FailureCode.ReferenceMismatch;
    }
    if (this.isReversal() && !reference.money.equals(this.money)) return FailureCode.ReferenceAmountMismatch;
    return undefined;
  }

  /**
   * Ledger direction produced by this operation.
   *   BET -> DEBIT; WIN / REFUND / OPENING -> CREDIT
   *   ROLLBACK -> the inverse of what the referenced transaction did to the balance
   * LOSS has no direction (it never touches the ledger).
   */
  ledgerDirectionFor(reference?: WagerTransaction): LedgerDirection {
    switch (this.kind) {
      case WagerTransactionKind.Bet:
        return LedgerDirection.Debit;
      case WagerTransactionKind.Win:
      case WagerTransactionKind.Refund:
      case WagerTransactionKind.Opening:
        return LedgerDirection.Credit;
      case WagerTransactionKind.Rollback: {
        if (!reference) throw new InvalidTransactionError('ROLLBACK needs the referenced transaction to know its direction');
        if (!this.allowedReferenceKinds().includes(reference.kind)) {
          throw new InvalidTransactionError(`ROLLBACK cannot reference ${reference.kind}`);
        }
        const original =
          reference.kind === WagerTransactionKind.Bet ? LedgerDirection.Debit : LedgerDirection.Credit;
        return original === LedgerDirection.Debit ? LedgerDirection.Credit : LedgerDirection.Debit;
      }
      case WagerTransactionKind.Loss:
        throw new InvalidTransactionError('LOSS does not move the balance and has no ledger direction');
    }
  }

  private assertNotTerminal(action: string): void {
    if (this.isTerminal()) {
      throw new InvalidTransactionStateError(`${action} not allowed: transaction ${this.id} is already ${this._status}`);
    }
  }
}
