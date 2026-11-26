import { Type } from '@mikro-orm/core';

/** What `numeric(20,2)` must look like on both sides: non-negative, at most 2 fraction digits (the DB always returns 2). */
const AMOUNT_RE = /^\d{1,18}(\.\d{1,2})?$/;

/**
 * MikroORM mapping of a monetary amount column (`numeric(20,2)`) to a decimal STRING.
 *
 * Money never passes through `number` (spec §5): node-postgres already returns `numeric` as text, and this type refuses a
 * JS number on either side instead of silently accepting a float. The string is turned into `Money` by the mappers
 * (`Money.from({ amount, currency })`), because the currency lives in its own column.
 */
export class DecimalAmountType extends Type<string | null | undefined, string | null | undefined> {
  override convertToDatabaseValue(value: string | null | undefined): string | null | undefined {
    if (value === null || value === undefined) return value;
    if (typeof value !== 'string' || !AMOUNT_RE.test(value)) {
      throw new TypeError(`monetary amount must be a decimal string, got ${typeof value === 'string' ? `"${value}"` : typeof value}`);
    }
    return value;
  }

  override convertToJSValue(value: string | null | undefined): string | null | undefined {
    if (value === null || value === undefined) return value;
    if (typeof value !== 'string') {
      throw new TypeError(`numeric column arrived as ${typeof value}; refusing a non-string monetary value`);
    }
    return value;
  }

  override compareAsType(): string {
    return 'string';
  }

  override getColumnType(): string {
    return 'numeric(20,2)';
  }
}
