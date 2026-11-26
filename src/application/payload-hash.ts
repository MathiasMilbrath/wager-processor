import { createHash } from 'node:crypto';
import { canonicalJson } from '../shared/canonical-json';
import type { SubmitWagerTransactionCommand } from './commands';

/**
 * payloadHash = lowercase hex SHA-256 of the canonical JSON (keys sorted, no whitespace) of the
 * BUSINESS fields only:
 *
 *   providerId, externalTransactionId, playerId, walletId, roundId, gameId, kind,
 *   money { amount (normalized to 2 decimals), currency },
 *   referenceExternalTransactionId (null when absent)
 *
 * The Idempotency-Key header, the inbox messageId, timestamps and any other transport metadata
 * are NOT part of the hash. Money is normalized through Money.toJSON(), so "25" and "25.00" hash equally.
 */
export function businessPayload(cmd: SubmitWagerTransactionCommand): Record<string, unknown> {
  return {
    providerId: cmd.providerId,
    externalTransactionId: cmd.externalTransactionId,
    playerId: cmd.playerId,
    walletId: cmd.walletId,
    roundId: cmd.roundId,
    gameId: cmd.gameId,
    kind: cmd.kind,
    money: cmd.money.toJSON(),
    referenceExternalTransactionId: cmd.referenceExternalTransactionId ?? null,
  };
}

export function computePayloadHash(cmd: SubmitWagerTransactionCommand): string {
  return sha256Hex(canonicalJson(businessPayload(cmd)));
}

export function sha256Hex(value: string): string {
  return createHash('sha256').update(value).digest('hex');
}
