import { CurrencyMismatchError, InvalidMoneyError } from './errors';

export interface MoneyProps {
  /** Decimal string with exactly 2 fraction digits when serialized, e.g. "25.00". */
  amount: string;
  /** ISO-4217 alphabetic code, e.g. "BRL". */
  currency: string;
}

/** Up to 15 integer digits, optional fraction of 1..2 digits. No sign, no exponent, no separators. */
const AMOUNT_RE = /^(\d{1,15})(?:\.(\d{1,2}))?$/;
const CURRENCY_RE = /^[A-Z]{3}$/;

/**
 * Immutable monetary value. Stored as an integer count of minor units (BigInt, scale fixed at 2),
 * so arithmetic is exact: no number/float/double is ever involved.
 *
 * `Money.from` is the *input-contract* parser and therefore rejects negative amounts.
 * Results of arithmetic (subtract / negate) can be negative; the Wallet is what forbids a negative balance.
 */
export class Money {
  private constructor(
    private readonly minor: bigint,
    public readonly currency: string,
  ) {}

  static from(props: MoneyProps): Money {
    if (props === null || typeof props !== 'object') {
      throw new InvalidMoneyError('money must be an object { amount, currency }');
    }
    const { amount, currency } = props;
    if (typeof currency !== 'string' || !CURRENCY_RE.test(currency)) {
      throw new InvalidMoneyError('currency must be a 3-letter uppercase ISO-4217 code');
    }
    if (typeof amount !== 'string') {
      throw new InvalidMoneyError('amount must be a decimal string');
    }
    const match = AMOUNT_RE.exec(amount);
    if (!match) {
      throw new InvalidMoneyError(
        'amount must be a non-negative decimal string with at most 2 decimal places (no exponent, NaN or Infinity)',
      );
    }
    const whole = match[1]!;
    const fraction = (match[2] ?? '').padEnd(2, '0');
    return new Money(BigInt(whole) * 100n + BigInt(fraction), currency);
  }

  static zero(currency: string): Money {
    if (!CURRENCY_RE.test(currency)) {
      throw new InvalidMoneyError('currency must be a 3-letter uppercase ISO-4217 code');
    }
    return new Money(0n, currency);
  }

  add(other: Money): Money {
    this.assertSameCurrency(other);
    return new Money(this.minor + other.minor, this.currency);
  }

  subtract(other: Money): Money {
    this.assertSameCurrency(other);
    return new Money(this.minor - other.minor, this.currency);
  }

  negate(): Money {
    return new Money(-this.minor, this.currency);
  }

  isZero(): boolean {
    return this.minor === 0n;
  }

  isPositive(): boolean {
    return this.minor > 0n;
  }

  isNegative(): boolean {
    return this.minor < 0n;
  }

  isLessThan(other: Money): boolean {
    this.assertSameCurrency(other);
    return this.minor < other.minor;
  }

  /** Same currency and same amount. Different currencies are simply "not equal" (no throw). */
  equals(other: Money): boolean {
    return this.currency === other.currency && this.minor === other.minor;
  }

  toJSON(): MoneyProps {
    return { amount: this.toString(), currency: this.currency };
  }

  /** Decimal string with exactly 2 fraction digits (e.g. "25.00", "-0.05"). Currency not included. */
  toString(): string {
    const negative = this.minor < 0n;
    const abs = negative ? -this.minor : this.minor;
    const whole = abs / 100n;
    const fraction = (abs % 100n).toString().padStart(2, '0');
    return `${negative ? '-' : ''}${whole}.${fraction}`;
  }

  private assertSameCurrency(other: Money): void {
    if (this.currency !== other.currency) {
      throw new CurrencyMismatchError(`currency mismatch: ${this.currency} vs ${other.currency}`);
    }
  }
}
