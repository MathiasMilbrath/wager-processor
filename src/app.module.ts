import { MiddlewareConsumer, Module, NestModule } from '@nestjs/common';
import { APP_FILTER, APP_GUARD } from '@nestjs/core';
import { OutboxPublisher } from './application/outbox-publisher';
import type { FaultInjector } from './application/ports';
import { NoFaults } from './application/ports';
import { WagerQueries } from './application/queries';
import { ReferenceRetrier } from './application/reference-retrier';
import { WagerEngine } from './application/wager-engine';
import { loadConfig, type AppConfig } from './infrastructure/config/config';
import { AllExceptionsFilter } from './infrastructure/http/all-exceptions.filter';
import { CorrelationMiddleware } from './infrastructure/http/correlation.middleware';
import { HealthController } from './infrastructure/http/health.controller';
import { T } from './infrastructure/http/tokens';
import { WagerController } from './infrastructure/http/wagering.controller';
import { NoopAuthGuard } from './infrastructure/auth/provider-identity.port';
import { WorkersService } from './infrastructure/lifecycle/workers.service';
import { CONSUMER_NAME, WagerMessageHandler } from './infrastructure/messaging/message-handler';
import { SqsQueues } from './infrastructure/messaging/sqs-client';
import { SqsConsumer } from './infrastructure/messaging/sqs-consumer';
import { SqsEventPublisher } from './infrastructure/messaging/sqs-event-publisher';
import { JsonLogger } from './infrastructure/observability/json-logger';
import { MetricsRegistry } from './infrastructure/observability/metrics-registry';
import { createOrm } from './infrastructure/persistence/mikro-orm.config';
import { MikroOrmSqlDriver } from './infrastructure/persistence/mikro-orm-driver';
import { MikroOrmUnitOfWork } from './infrastructure/persistence/orm/orm-unit-of-work';
import type { MikroORM } from '@mikro-orm/postgresql';
import type { SqlDriver } from './infrastructure/persistence/sql';

/** Test-only crash simulation (CHAOS_ENABLED=true): kills the process between COMMIT and the SQS ack. */
function chaosFaults(config: AppConfig): FaultInjector {
  if (!config.chaosEnabled) return NoFaults;
  const killAfter = Number(process.env.CHAOS_KILL_AFTER_COMMITS ?? '0');
  let commits = 0;
  return {
    beforeCommit: () => undefined,
    afterCommitBeforeAck: () => {
      if (killAfter > 0 && ++commits >= killAfter) process.kill(process.pid, 'SIGKILL');
    },
  };
}

@Module({
  controllers: [WagerController, HealthController],
  providers: [
    { provide: T.CONFIG, useFactory: () => loadConfig() },
    { provide: T.LOGGER, useFactory: () => new JsonLogger() },
    { provide: T.METRICS, useFactory: () => new MetricsRegistry() },
    { provide: T.ORM, inject: [T.CONFIG], useFactory: (config: AppConfig): Promise<MikroORM> => createOrm(config) },
    // health check (ping) and shutdown (close the pool) over the same ORM instance
    { provide: T.DRIVER, inject: [T.ORM], useFactory: (orm: MikroORM): SqlDriver => new MikroOrmSqlDriver(orm) },
    {
      provide: T.UOW,
      inject: [T.ORM, T.CONFIG, T.METRICS],
      useFactory: (orm: MikroORM, config: AppConfig, metrics: MetricsRegistry) =>
        new MikroOrmUnitOfWork(orm, { lockTimeoutMs: config.dbLockTimeoutMs, metrics, faults: chaosFaults(config) }),
    },
    {
      provide: T.ENGINE,
      inject: [T.UOW, T.CONFIG, T.METRICS, T.LOGGER],
      useFactory: (uow: MikroOrmUnitOfWork, config: AppConfig, metrics: MetricsRegistry, logger: JsonLogger) =>
        new WagerEngine(uow, { metrics, logger, referencePolicy: config.reference }),
    },
    {
      provide: T.QUERIES,
      inject: [T.UOW, T.METRICS, T.LOGGER],
      useFactory: (uow: MikroOrmUnitOfWork, metrics: MetricsRegistry, logger: JsonLogger) => new WagerQueries(uow, { metrics, logger }),
    },
    { provide: T.QUEUES, inject: [T.CONFIG], useFactory: (config: AppConfig) => new SqsQueues(config) },
    {
      provide: T.OUTBOX_PUBLISHER,
      inject: [T.UOW, T.QUEUES, T.CONFIG, T.METRICS, T.LOGGER],
      useFactory: (uow: MikroOrmUnitOfWork, queues: SqsQueues, config: AppConfig, metrics: MetricsRegistry, logger: JsonLogger) =>
        new OutboxPublisher(uow, new SqsEventPublisher(queues, config.queues.events), { batchSize: config.workers.outboxBatchSize, metrics, logger }),
    },
    {
      provide: T.REFERENCE_RETRIER,
      inject: [T.UOW, T.ENGINE, T.LOGGER],
      useFactory: (uow: MikroOrmUnitOfWork, engine: WagerEngine, logger: JsonLogger) => new ReferenceRetrier(uow, engine, { batchSize: 50, logger }),
    },
    {
      provide: T.CONSUMER,
      inject: [T.QUEUES, T.ENGINE, T.CONFIG, T.METRICS, T.LOGGER],
      useFactory: (queues: SqsQueues, engine: WagerEngine, config: AppConfig, metrics: MetricsRegistry, logger: JsonLogger) =>
        new SqsConsumer(
          queues,
          new WagerMessageHandler(engine, { consumerName: CONSUMER_NAME, maxReceiveCount: config.queues.maxReceiveCount, metrics, logger }),
          { queue: config.queues.wager, dlq: config.queues.wagerDlq, waitTimeSeconds: config.queues.waitTimeSeconds, faults: chaosFaults(config), logger },
        ),
    },
    WorkersService,
    { provide: APP_FILTER, useClass: AllExceptionsFilter },
    { provide: APP_GUARD, useClass: NoopAuthGuard },
  ],
})
export class AppModule implements NestModule {
  configure(consumer: MiddlewareConsumer): void {
    consumer.apply(CorrelationMiddleware).forRoutes('*');
  }
}

