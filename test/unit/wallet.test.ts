import { describe, expect, test } from 'bun:test';
import {
  CurrencyMismatchError, InsufficientFundsError, InvalidLedgerEntryError, InvalidWalletError, LedgerDirection, Money, Wallet, WalletLedgerEntry,
} from '../../src/domain';

const brl = (a: string) => Money.from({ amount: a, currency: 'BRL' });
const at = new Date('2026-01-01T00:00:00Z');
const open = (b = '100.00') => Wallet.open({ id: crypto.randomUUID(), playerId: crypto.randomUUID(), initialBalance: brl(b) });
const mv = (a: string) => ({ transactionId: crypto.randomUUID(), money: brl(a), at });

describe('Wallet', () => {
  test('opens at version 1 with the initial balance', () => {
    const w = open();
    expect(w.version).toBe(1);
    expect(w.balance.toString()).toBe('100.00');
    expect(w.currency).toBe('BRL');
  });

  test('debit/credit return the matching ledger entry and bump the version once per change', () => {
    const w = open();
    const d = w.debit(mv('30.00'));
    expect(d.direction).toBe(LedgerDirection.Debit);
    expect(d.balanceBefore.toString()).toBe('100.00');
    expect(d.balanceAfter.toString()).toBe('70.00');
    expect(d.walletVersion).toBe(2);
    const c = w.credit(mv('5.50'));
    expect(c.balanceAfter.toString()).toBe('75.50');
    expect(w.version).toBe(3);
    expect(d.isBalanced() && c.isBalanced()).toBe(true);
  });

  test('never goes negative and a failed debit changes nothing', () => {
    const w = open('10.00');
    expect(() => w.debit(mv('10.01'))).toThrow(InsufficientFundsError);
    expect(w.balance.toString()).toBe('10.00');
    expect(w.version).toBe(1);
    expect(w.debit(mv('10.00')).balanceAfter.isZero()).toBe(true);
  });

  test('rejects other currencies and non-positive movements', () => {
    const w = open();
    const usd = { transactionId: 'x', money: Money.from({ amount: '1.00', currency: 'USD' }), at };
    expect(() => w.debit(usd)).toThrow(CurrencyMismatchError);
    expect(() => w.credit(usd)).toThrow(CurrencyMismatchError);
    expect(() => w.credit(mv('0.00'))).toThrow(InvalidWalletError);
    expect(w.version).toBe(1);
  });

  test('rehydrate restores state without revalidation', () => {
    const w = open();
    const r = Wallet.rehydrate({ id: w.id, playerId: w.playerId, currency: 'BRL', balance: brl('7.00'), version: 9, createdAt: at, updatedAt: at });
    expect(r.version).toBe(9);
    expect(r.balance.toString()).toBe('7.00');
  });
});

describe('WalletLedgerEntry', () => {
  const base = { id: 'e', walletId: 'w', transactionId: 't', createdAt: at, walletVersion: 2 };
  test('create validates the arithmetic', () => {
    expect(() =>
      WalletLedgerEntry.create({ ...base, direction: LedgerDirection.Debit, money: brl('10.00'), balanceBefore: brl('100.00'), balanceAfter: brl('89.00') }),
    ).toThrow(InvalidLedgerEntryError);
    expect(() =>
      WalletLedgerEntry.create({ ...base, direction: LedgerDirection.Credit, money: brl('10.00'), balanceBefore: brl('100.00'), balanceAfter: brl('110.00') }),
    ).not.toThrow();
  });

  test('has no mutators (immutability is structural)', () => {
    const e = WalletLedgerEntry.create({ ...base, direction: LedgerDirection.Credit, money: brl('1.00'), balanceBefore: brl('0.00'), balanceAfter: brl('1.00') });
    const proto = Object.getOwnPropertyNames(Object.getPrototypeOf(e));
    expect(proto.filter((n) => /^(set|mark|update|change)/.test(n))).toEqual([]);
  });
});
