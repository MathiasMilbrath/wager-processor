import { InvalidMoneyError, Money } from '../domain';
import { EXTERNAL_KINDS, WagerTransaction, WagerTransactionKind } from '../domain/wager-transaction';
import { isUuid } from '../shared/uuid';
import { ValidationError, ValidationIssue } from './errors';
import type { CreateWalletCommand, SubmitWagerTransactionCommand } from './commands';
import { computePayloadHash } from './payload-hash';

const MAX_ID_LENGTH = 128;
const MAX_KEY_LENGTH = 255;
// printable ASCII without spaces keeps keys/ids safe to log and to use as broker dedup ids
const SAFE_TOKEN_RE = /^[\x21-\x7e]+$/;

export const SQS_MESSAGE_TYPE = 'WagerTransactionRequested';

class Issues {
  readonly list: ValidationIssue[] = [];
  add(field: string, message: string): void {
    this.list.push({ field, message });
  }
  throwIfAny(): void {
    if (this.list.length > 0) throw new ValidationError(this.list);
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function readToken(source: Record<string, unknown>, field: string, issues: Issues, max = MAX_ID_LENGTH): string {
  const value = source[field];
  if (typeof value !== 'string' || value.length === 0) {
    issues.add(field, 'must be a non-empty string');
    return '';
  }
  if (value.length > max) issues.add(field, `must have at most ${max} characters`);
  else if (!SAFE_TOKEN_RE.test(value)) issues.add(field, 'must contain only printable ASCII characters without spaces');
  return value;
}

function readUuid(source: Record<string, unknown>, field: string, issues: Issues): string {
  const value = source[field];
  if (!isUuid(value)) {
    issues.add(field, 'must be a UUID');
    return '';
  }
  return value;
}

function readMoney(source: Record<string, unknown>, field: string, issues: Issues): Money | undefined {
  const value = source[field];
  if (!isRecord(value)) {
    issues.add(field, 'must be an object { amount, currency }');
    return undefined;
  }
  try {
    return Money.from({ amount: value.amount as string, currency: value.currency as string });
  } catch (error) {
    if (error instanceof InvalidMoneyError) {
      issues.add(field, error.message);
      return undefined;
    }
    throw error;
  }
}

export function validateIdempotencyKey(key: string | undefined, issues: Issues): string {
  if (key === undefined || key.length === 0) {
    issues.add('Idempotency-Key', 'header is required');
    return '';
  }
  if (key.length > MAX_KEY_LENGTH) issues.add('Idempotency-Key', `must have at most ${MAX_KEY_LENGTH} characters`);
  else if (!SAFE_TOKEN_RE.test(key)) issues.add('Idempotency-Key', 'must contain only printable ASCII characters without spaces');
  return key;
}

/** Parses the business fields shared by the HTTP body and the SQS `data` object. */
function parseBusinessFields(data: Record<string, unknown>, idempotencyKey: string, issues: Issues): SubmitWagerTransactionCommand | undefined {
  const providerId = readToken(data, 'providerId', issues);
  if (providerId === 'internal') issues.add('providerId', '"internal" is reserved for system transactions');
  const externalTransactionId = readToken(data, 'externalTransactionId', issues);
  const playerId = readUuid(data, 'playerId', issues);
  const walletId = readUuid(data, 'walletId', issues);
  const roundId = readToken(data, 'roundId', issues);
  const gameId = readToken(data, 'gameId', issues);
  const money = readMoney(data, 'money', issues);

  let kind: WagerTransactionKind | undefined;
  const rawKind = data.kind;
  if (typeof rawKind !== 'string') {
    issues.add('kind', 'must be a string');
  } else if (rawKind === WagerTransactionKind.Opening) {
    issues.add('kind', 'OPENING is internal and cannot be submitted');
  } else if (!(EXTERNAL_KINDS as readonly string[]).includes(rawKind)) {
    issues.add('kind', `must be one of ${EXTERNAL_KINDS.join(', ')}`);
  } else {
    kind = rawKind as WagerTransactionKind;
  }

  let referenceExternalTransactionId: string | undefined;
  const rawReference = data.referenceExternalTransactionId;
  if (rawReference !== undefined && rawReference !== null) {
    referenceExternalTransactionId = readToken(data, 'referenceExternalTransactionId', issues);
  }

  if (kind !== undefined && money !== undefined) {
    const problem = WagerTransaction.validateShape(kind, money, referenceExternalTransactionId);
    if (problem) issues.add('kind', problem);
  }

  if (issues.list.length > 0 || kind === undefined || money === undefined) return undefined;
  return {
    idempotencyKey,
    providerId,
    externalTransactionId,
    playerId,
    walletId,
    roundId,
    gameId,
    kind,
    money,
    ...(referenceExternalTransactionId !== undefined ? { referenceExternalTransactionId } : {}),
  };
}

/** HTTP entry: body + Idempotency-Key header (the header is the source of truth for the key). */
export function parseSubmission(body: unknown, idempotencyKeyHeader: string | undefined): SubmitWagerTransactionCommand {
  const issues = new Issues();
  const key = validateIdempotencyKey(idempotencyKeyHeader, issues);
  if (!isRecord(body)) {
    issues.add('body', 'must be a JSON object');
    issues.throwIfAny();
  }
  const command = parseBusinessFields(body as Record<string, unknown>, key, issues);
  issues.throwIfAny();
  return command as SubmitWagerTransactionCommand;
}

export interface ParsedSqsMessage {
  messageId: string;
  occurredAt: Date;
  command: SubmitWagerTransactionCommand;
  /** Hash of the business payload (not of the whole envelope) used by the inbox. */
  payloadHash: string;
}

/** SQS entry: { messageId, type, occurredAt, data: { ..., idempotencyKey } }. */
export function parseSqsMessage(raw: unknown): ParsedSqsMessage {
  const issues = new Issues();
  if (!isRecord(raw)) {
    throw new ValidationError([{ field: 'body', message: 'must be a JSON object' }]);
  }
  const messageId = readToken(raw, 'messageId', issues);
  if (raw.type !== SQS_MESSAGE_TYPE) issues.add('type', `must be "${SQS_MESSAGE_TYPE}"`);

  let occurredAt = new Date(0);
  if (typeof raw.occurredAt !== 'string' || Number.isNaN(Date.parse(raw.occurredAt))) {
    issues.add('occurredAt', 'must be an ISO-8601 timestamp');
  } else {
    occurredAt = new Date(raw.occurredAt);
  }

  if (!isRecord(raw.data)) {
    issues.add('data', 'must be an object');
    issues.throwIfAny();
  }
  const data = raw.data as Record<string, unknown>;
  const key = readToken(data, 'idempotencyKey', issues, MAX_KEY_LENGTH);
  const command = parseBusinessFields(data, key, issues);
  issues.throwIfAny();
  const cmd = command as SubmitWagerTransactionCommand;
  return { messageId, occurredAt, command: cmd, payloadHash: computePayloadHash(cmd) };
}

export function parseCreateWallet(body: unknown): CreateWalletCommand {
  const issues = new Issues();
  if (!isRecord(body)) {
    throw new ValidationError([{ field: 'body', message: 'must be a JSON object' }]);
  }
  const playerId = readUuid(body, 'playerId', issues);
  const initialBalance = readMoney(body, 'initialBalance', issues);
  issues.throwIfAny();
  return { playerId, initialBalance: initialBalance as Money };
}

export function requireUuidParam(field: string, value: string): string {
  if (!isUuid(value)) throw new ValidationError([{ field, message: 'must be a UUID' }]);
  return value;
}

export function parseLimit(raw: string | undefined, defaultValue = 50, max = 200): number {
  if (raw === undefined || raw === '') return defaultValue;
  if (!/^\d+$/.test(raw)) throw new ValidationError([{ field: 'limit', message: 'must be a positive integer' }]);
  const n = Number(raw);
  if (n < 1 || n > max) throw new ValidationError([{ field: 'limit', message: `must be between 1 and ${max}` }]);
  return n;
}
