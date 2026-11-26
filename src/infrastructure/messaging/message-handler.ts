import { DomainError } from '../../domain';
import { ApplicationError, IdempotencyConflictError, TransientInfrastructureError, ValidationError, WalletNotFoundError } from '../../application/errors';
import type { Logger, Metrics } from '../../application/ports';
import { noopLogger, noopMetrics } from '../../application/ports';
import { parseSqsMessage } from '../../application/validation';
import type { WagerEngine } from '../../application/wager-engine';
import { uuidv7 } from '../../shared/uuid';

/**
 * What the consumer must do with the SQS message once `handle` returns:
 *
 *   ACK   delete it. Covers success, replays AND business rejections (a REJECTED transaction is a final, persisted answer).
 *   RETRY leave it in the queue (visibility timeout = backoff); SQS redrives to the DLQ after maxReceiveCount.
 *   DLQ   permanent problem: send to the DLQ now and delete.
 */
export type Disposition = 'ACK' | 'RETRY' | 'DLQ';

export interface HandleResult {
  disposition: Disposition;
  reason: string;
  /** seconds to hide the message before the next attempt (RETRY only) */
  retryDelaySeconds?: number;
}

export interface MessageMeta {
  /** ApproximateReceiveCount */
  receiveCount: number;
}

export interface HandlerOptions {
  consumerName: string;
  maxReceiveCount: number;
  logger?: Logger;
  metrics?: Metrics;
}

export const CONSUMER_NAME = 'wager-transactions-consumer';

export function backoffSeconds(receiveCount: number): number {
  return Math.min(300, 2 ** Math.max(0, receiveCount - 1)); // 1s, 2s, 4s ... capped at 5 min
}

export class WagerMessageHandler {
  private readonly logger: Logger;
  private readonly metrics: Metrics;

  constructor(private readonly engine: WagerEngine, private readonly options: HandlerOptions) {
    this.logger = options.logger ?? noopLogger;
    this.metrics = options.metrics ?? noopMetrics;
  }

  async handle(body: string, meta: MessageMeta): Promise<HandleResult> {
    let raw: unknown;
    try {
      raw = JSON.parse(body);
    } catch {
      return this.permanent('malformed JSON body');
    }

    let parsed: ReturnType<typeof parseSqsMessage>;
    try {
      parsed = parseSqsMessage(raw);
    } catch (error) {
      if (error instanceof ValidationError) return this.permanent(error.message);
      throw error;
    }

    const correlationId = uuidv7();
    const ctx = {
      correlationId,
      source: 'SQS' as const,
      inbox: { consumerName: this.options.consumerName, messageId: parsed.messageId, payloadHash: parsed.payloadHash },
    };
    const log = { correlationId, messageId: parsed.messageId, walletId: parsed.command.walletId, providerId: parsed.command.providerId, receiveCount: meta.receiveCount };

    try {
      const result = await this.engine.submit(parsed.command, ctx);
      return { disposition: 'ACK', reason: `${result.status}${result.idempotentReplay ? ' (replay)' : ''}` };
    } catch (error) {
      if (error instanceof IdempotencyConflictError || error instanceof WalletNotFoundError || error instanceof ValidationError) {
        this.logger.warn('sqs.permanent_error', { ...log, error: (error as Error).message, code: (error as ApplicationError).code });
        return this.permanent((error as Error).message);
      }
      if (error instanceof TransientInfrastructureError) {
        this.metrics.inc('wager_message_retries_total', { reason: error.kind });
        this.logger.warn('sqs.transient_error', { ...log, kind: error.kind });
        return { disposition: 'RETRY', reason: error.kind, retryDelaySeconds: backoffSeconds(meta.receiveCount) };
      }
      // Unknown failure (bug, domain invariant violated, ...). Retry up to the limit; on the last attempt, leave an audit trail.
      const last = meta.receiveCount >= this.options.maxReceiveCount;
      this.logger.error('sqs.unexpected_error', { ...log, error: (error as Error).message, isDomainError: error instanceof DomainError, last });
      if (!last) {
        this.metrics.inc('wager_message_retries_total', { reason: 'unexpected' });
        return { disposition: 'RETRY', reason: 'unexpected', retryDelaySeconds: backoffSeconds(meta.receiveCount) };
      }
      try {
        await this.engine.recordFailed(parsed.command, ctx);
      } catch (recordError) {
        this.logger.error('sqs.record_failed_error', { ...log, error: (recordError as Error).message });
      }
      return this.permanent((error as Error).message);
    }
  }

  private permanent(reason: string): HandleResult {
    this.metrics.inc('wager_messages_dlq_total');
    return { disposition: 'DLQ', reason };
  }
}
