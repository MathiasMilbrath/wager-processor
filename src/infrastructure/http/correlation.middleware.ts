import { Inject, Injectable, NestMiddleware } from '@nestjs/common';
import type { NextFunction, Request, Response } from 'express';
import type { Metrics } from '../../application/ports';
import { uuidv7 } from '../../shared/uuid';
import { T } from './tokens';

export const CORRELATION_HEADER = 'x-correlation-id';
const SAFE = /^[A-Za-z0-9._:-]{1,128}$/;

export function correlationIdOf(req: Request): string {
  return (req as Request & { correlationId?: string }).correlationId ?? uuidv7();
}

/** Accepts the caller's X-Correlation-Id when it is safe, otherwise generates one; echoes it back and counts requests. */
@Injectable()
export class CorrelationMiddleware implements NestMiddleware {
  constructor(@Inject(T.METRICS) private readonly metrics: Metrics) {}

  use(req: Request, res: Response, next: NextFunction): void {
    const incoming = req.header(CORRELATION_HEADER);
    const id = incoming && SAFE.test(incoming) ? incoming : uuidv7();
    (req as Request & { correlationId?: string }).correlationId = id;
    res.setHeader(CORRELATION_HEADER, id);
    res.on('finish', () => {
      this.metrics.inc('wager_http_requests_total', { method: req.method, route: req.route?.path ?? 'unmatched', status: String(res.statusCode) });
    });
    next();
  }
}
