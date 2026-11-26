import { systemClock, type Clock } from '../shared/clock';
import { noopLogger, noopMetrics, type EventPublisher, type Logger, type Metrics, type UnitOfWork } from './ports';

export interface PublishBatchResult {
  published: number;
  failed: number;
}

/**
 * Publishes committed outbox rows. Any number of instances can run it concurrently:
 *
 *  - rows are claimed with `FOR UPDATE SKIP LOCKED`, so two publishers never hold the same row at once;
 *  - the claim lives in a SQL transaction: if a publisher dies mid-batch the locks vanish and the rows stay
 *    unpublished, so another instance takes them over (at-least-once);
 *  - a crash AFTER the broker accepted but BEFORE the commit republishes the same eventId: consumers must dedupe by
 *    eventId (the SQS FIFO deduplication id is the eventId, which also absorbs it within the 5-minute window).
 */
export class OutboxPublisher {
  constructor(
    private readonly uow: UnitOfWork,
    private readonly publisher: EventPublisher,
    private readonly options: { batchSize: number; clock?: Clock; metrics?: Metrics; logger?: Logger },
  ) {}

  async publishBatch(): Promise<PublishBatchResult> {
    const clock = this.options.clock ?? systemClock;
    const metrics = this.options.metrics ?? noopMetrics;
    const logger = this.options.logger ?? noopLogger;
    let published = 0;
    let failed = 0;

    await this.uow.run(async (tx) => {
      const due = await tx.outbox.lockDue(this.options.batchSize);
      for (const message of due) {
        try {
          await this.publisher.publish(message);
          message.markPublished(clock.now());
          published++;
        } catch (error) {
          message.scheduleRetry(clock.now());
          failed++;
          logger.warn('outbox.publish_failed', {
            eventId: message.id,
            eventType: message.eventType,
            aggregateId: message.aggregateId,
            attempts: message.attempts,
            error: (error as Error).message,
          });
        }
        await tx.outbox.save(message);
      }
    });

    if (published) metrics.inc('wager_outbox_published_total', {}, published);
    if (failed) metrics.inc('wager_outbox_publish_failures_total', {}, failed);
    return { published, failed };
  }

  /** Refreshes the "outbox lag" gauge: age of the oldest unpublished event. */
  async refreshLag(): Promise<number> {
    const lag = await this.uow.run((tx) => tx.outbox.oldestPendingAgeSeconds());
    (this.options.metrics ?? noopMetrics).set('wager_outbox_lag_seconds', lag);
    return lag;
  }
}
