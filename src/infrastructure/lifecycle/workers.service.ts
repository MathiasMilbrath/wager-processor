import { BeforeApplicationShutdown, Inject, Injectable, OnApplicationBootstrap, OnApplicationShutdown } from '@nestjs/common';
import type { OutboxPublisher } from '../../application/outbox-publisher';
import type { Logger } from '../../application/ports';
import type { ReferenceRetrier } from '../../application/reference-retrier';
import type { AppConfig } from '../config/config';
import type { SqsConsumer } from '../messaging/sqs-consumer';
import type { SqsQueues } from '../messaging/sqs-client';
import type { SqlDriver } from '../persistence/sql';
import { PollingWorker } from '../polling-worker';
import { T } from '../http/tokens';

/**
 * Starts the background roles of THIS instance (each can be switched off by env) and stops them in order on SIGTERM:
 *   1. stop receiving SQS messages and finish the ones in flight (the rest is handed back with visibility 0);
 *   2. stop the pollers; 3. (Nest closes the HTTP server); 4. close the database pool.
 */
@Injectable()
export class WorkersService implements OnApplicationBootstrap, BeforeApplicationShutdown, OnApplicationShutdown {
  private readonly pollers: PollingWorker[] = [];

  constructor(
    @Inject(T.CONFIG) private readonly config: AppConfig,
    @Inject(T.LOGGER) private readonly logger: Logger,
    @Inject(T.QUEUES) private readonly queues: SqsQueues,
    @Inject(T.CONSUMER) private readonly consumer: SqsConsumer,
    @Inject(T.OUTBOX_PUBLISHER) private readonly outbox: OutboxPublisher,
    @Inject(T.REFERENCE_RETRIER) private readonly retrier: ReferenceRetrier,
    @Inject(T.DRIVER) private readonly driver: SqlDriver,
  ) {}

  async onApplicationBootstrap(): Promise<void> {
    const w = this.config.workers;
    if (this.config.queues.autoCreate) await this.retryUntilUp('ensure queues', () => this.queues.ensureQueues());
    if (w.consumer) this.consumer.start();
    if (w.outboxPublisher) {
      this.pollers.push(new PollingWorker('outbox-publisher', w.outboxPollMs, async () => {
        await this.outbox.publishBatch();
        await this.outbox.refreshLag();
      }, this.logger));
    }
    if (w.referenceRetry) this.pollers.push(new PollingWorker('reference-retry', w.referencePollMs, () => this.retrier.runOnce(), this.logger));
    this.pollers.forEach((p) => p.start());
    this.logger.info('workers.started', { consumer: w.consumer, outboxPublisher: w.outboxPublisher, referenceRetry: w.referenceRetry });
  }

  async beforeApplicationShutdown(signal?: string): Promise<void> {
    this.logger.info('shutdown.begin', { signal });
    await this.consumer.stop(this.config.shutdownTimeoutMs);
    await Promise.all(this.pollers.map((p) => p.stop()));
  }

  async onApplicationShutdown(): Promise<void> {
    await this.driver.close();
    this.logger.info('shutdown.complete');
  }

  /** The broker may still be starting (docker compose): keep trying instead of crashing the instance. */
  private async retryUntilUp(what: string, fn: () => Promise<void>): Promise<void> {
    for (let attempt = 1; ; attempt++) {
      try {
        return await fn();
      } catch (error) {
        if (attempt >= 30) throw error;
        this.logger.warn('startup.retry', { what, attempt, error: (error as Error).message });
        await new Promise((r) => setTimeout(r, 2000));
      }
    }
  }
}
