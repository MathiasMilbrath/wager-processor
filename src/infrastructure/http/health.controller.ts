import { Controller, Get, Inject, Res } from '@nestjs/common';
import type { Response } from 'express';
import type { MetricsRegistry } from '../observability/metrics-registry';
import type { SqlDriver } from '../persistence/sql';
import type { SqsQueues } from '../messaging/sqs-client';
import { Public } from '../auth/provider-identity.port';
import { T } from './tokens';

const withTimeout = <V>(p: Promise<V>, ms: number): Promise<V> =>
  Promise.race([p, new Promise<V>((_, reject) => setTimeout(() => reject(new Error('timeout')), ms))]);

/** Health and metrics endpoints are intentionally public (see ARCHITECTURE.md §4.14). */
@Controller()
@Public()
export class HealthController {
  constructor(
    @Inject(T.DRIVER) private readonly db: SqlDriver,
    @Inject(T.QUEUES) private readonly queues: SqsQueues,
    @Inject(T.METRICS) private readonly metrics: MetricsRegistry,
  ) {}

  /** Liveness: the process is up and its event loop answers. Touches no dependency, so a DB outage never restarts the pod. */
  @Get('health/live')
  live() {
    return { status: 'ok' };
  }

  /** Readiness: PostgreSQL and SQS are reachable. 503 takes the instance out of the load balancer. */
  @Get('health/ready')
  async ready(@Res({ passthrough: true }) res: Response) {
    const check = async (fn: () => Promise<unknown>) => {
      try {
        await withTimeout(fn(), 2000);
        return 'up';
      } catch {
        return 'down';
      }
    };
    const [postgres, sqs] = await Promise.all([check(() => this.db.ping()), check(() => this.queues.ping())]);
    const ok = postgres === 'up' && sqs === 'up';
    res.status(ok ? 200 : 503);
    return { status: ok ? 'ok' : 'unavailable', checks: { postgres, sqs } };
  }

  @Get('metrics')
  prometheus(@Res() res: Response) {
    res.type('text/plain; version=0.0.4').send(this.metrics.render());
  }
}
