import { describe, expect, test } from 'bun:test';
import { CurrencyMismatchError, InvalidMoneyError, Money } from '../../src/domain';

const brl = (amount: string) => Money.from({ amount, currency: 'BRL' });

describe('Money', () => {
  test('normalizes to exactly 2 decimals', () => {
    expect(brl('25').toString()).toBe('25.00');
    expect(brl('25.5').toString()).toBe('25.50');
    expect(brl('0.07').toJSON()).toEqual({ amount: '0.07', currency: 'BRL' });
  });

  test('arithmetic is exact (no float drift)', () => {
    let sum = Money.zero('BRL');
    for (let i = 0; i < 10; i++) sum = sum.add(brl('0.10'));
    expect(sum.toString()).toBe('1.00');
    expect(brl('0.30').subtract(brl('0.10')).toString()).toBe('0.20');
    expect(brl('999999999999999.99').add(brl('0.01')).toString()).toBe('1000000000000000.00');
  });

  test('is immutable: operations return new instances', () => {
    const a = brl('10.00');
    const b = a.add(brl('1.00'));
    expect(a.toString()).toBe('10.00');
    expect(b).not.toBe(a);
  });

  test.each([
    ['NaN'], ['Infinity'], ['-Infinity'], ['1e3'], ['1E3'], [''], [' '], ['1.234'], ['1.005'], ['-1.00'], ['+1.00'], ['1,00'],
    ['.5'], ['5.'], ['0x10'], ['١٢٣'], [' 1.00'], ['1.00 '],
  ])('rejects invalid amount %p', (amount) => {
    expect(() => brl(amount)).toThrow(InvalidMoneyError);
  });

  test('rejects non-string amounts and bad currencies', () => {
    expect(() => Money.from({ amount: 25 as unknown as string, currency: 'BRL' })).toThrow(InvalidMoneyError);
    expect(() => Money.from({ amount: '1.00', currency: 'brl' })).toThrow(InvalidMoneyError);
    expect(() => Money.from({ amount: '1.00', currency: 'REAL' })).toThrow(InvalidMoneyError);
    expect(() => Money.from(null as unknown as { amount: string; currency: string })).toThrow(InvalidMoneyError);
  });

  test('currency conflicts raise a domain error', () => {
    const usd = Money.from({ amount: '1.00', currency: 'USD' });
    expect(() => brl('1.00').add(usd)).toThrow(CurrencyMismatchError);
    expect(() => brl('1.00').subtract(usd)).toThrow(CurrencyMismatchError);
    expect(() => brl('1.00').isLessThan(usd)).toThrow(CurrencyMismatchError);
    expect(brl('1.00').equals(usd)).toBe(false);
  });

  test('predicates', () => {
    expect(Money.zero('BRL').isZero()).toBe(true);
    expect(brl('0.01').isPositive()).toBe(true);
    expect(brl('1.00').subtract(brl('2.00')).isNegative()).toBe(true);
    expect(brl('1.00').subtract(brl('2.00')).toString()).toBe('-1.00');
    expect(brl('1.00').negate().toString()).toBe('-1.00');
    expect(brl('1.00').isLessThan(brl('1.01'))).toBe(true);
    expect(brl('1.0').equals(brl('1.00'))).toBe(true);
  });
});
