import { CurrencyMismatchError, InsufficientFundsError, InvalidWalletError } from './errors';
import { LedgerDirection, WalletLedgerEntry } from './ledger-entry';
import { Money } from './money';
import { uuidv7 } from '../shared/uuid';

export interface WalletState {
  id: string;
  playerId: string;
  currency: string;
  balance: Money;
  version: number;
  createdAt: Date;
  updatedAt: Date;
}

export interface MovementProps {
  transactionId: string;
  money: Money;
  at: Date;
}

/**
 * Wallet aggregate root.
 *
 * Invariants kept here: non-negative balance, operation currency == wallet currency,
 * every balance change returns the ledger entry that explains it, and `version`
 * starts at 1 and increments only when the balance changes.
 *
 * The aggregate does not protect itself against concurrent writers: that is the job of the
 * repository (row lock + version-guarded UPDATE) and of the database constraints.
 */
export class Wallet {
  private constructor(
    public readonly id: string,
    public readonly playerId: string,
    public readonly currency: string,
    private _balance: Money,
    private _version: number,
    public readonly createdAt: Date,
    private _updatedAt: Date,
  ) {}

  static open(props: { id: string; playerId: string; initialBalance: Money; now?: Date }): Wallet {
    if (props.initialBalance.isNegative()) {
      throw new InvalidWalletError('initial balance cannot be negative');
    }
    const now = props.now ?? new Date();
    return new Wallet(
      props.id,
      props.playerId,
      props.initialBalance.currency,
      props.initialBalance,
      1,
      now,
      now,
    );
  }

  /** Reconstruction from persistence; does not revalidate transitions. */
  static rehydrate(state: WalletState): Wallet {
    return new Wallet(
      state.id,
      state.playerId,
      state.currency,
      state.balance,
      state.version,
      state.createdAt,
      state.updatedAt,
    );
  }

  get balance(): Money {
    return this._balance;
  }

  get version(): number {
    return this._version;
  }

  get updatedAt(): Date {
    return this._updatedAt;
  }

  /** Removes money. Throws InsufficientFundsError if the balance would become negative. */
  debit(props: MovementProps): WalletLedgerEntry {
    this.assertMovable(props.money);
    if (this._balance.isLessThan(props.money)) {
      throw new InsufficientFundsError(`wallet ${this.id} cannot cover ${props.money} ${this.currency}`);
    }
    return this.apply(LedgerDirection.Debit, props, this._balance.subtract(props.money));
  }

  /** Adds money. */
  credit(props: MovementProps): WalletLedgerEntry {
    this.assertMovable(props.money);
    return this.apply(LedgerDirection.Credit, props, this._balance.add(props.money));
  }

  private apply(direction: LedgerDirection, props: MovementProps, balanceAfter: Money): WalletLedgerEntry {
    const balanceBefore = this._balance;
    const nextVersion = this._version + 1;
    const entry = WalletLedgerEntry.create({
      id: uuidv7(props.at.getTime()),
      walletId: this.id,
      transactionId: props.transactionId,
      direction,
      money: props.money,
      balanceBefore,
      balanceAfter,
      walletVersion: nextVersion,
      createdAt: props.at,
    });
    // State only changes after the entry was successfully built (entry validation can throw).
    this._balance = balanceAfter;
    this._version = nextVersion;
    this._updatedAt = props.at;
    return entry;
  }

  private assertMovable(money: Money): void {
    this.assertSameCurrency(money);
    if (!money.isPositive()) {
      throw new InvalidWalletError('movement amount must be positive');
    }
  }

  private assertSameCurrency(money: Money): void {
    if (money.currency !== this.currency) {
      throw new CurrencyMismatchError(`wallet currency ${this.currency} != operation currency ${money.currency}`);
    }
  }
}
