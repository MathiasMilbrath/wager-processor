import { ArgumentsHost, Catch, ExceptionFilter, Inject } from '@nestjs/common';
import type { Request, Response } from 'express';
import type { Logger } from '../../application/ports';
import { correlationIdOf } from './correlation.middleware';
import { mapError } from './http-mapping';
import { T } from './tokens';

/** Single place where errors become HTTP responses: same mapping for every endpoint. */
@Catch()
export class AllExceptionsFilter implements ExceptionFilter {
  constructor(@Inject(T.LOGGER) private readonly logger: Logger) {}

  catch(error: unknown, host: ArgumentsHost): void {
    const ctx = host.switchToHttp();
    const req = ctx.getRequest<Request>();
    const res = ctx.getResponse<Response>();
    const correlationId = correlationIdOf(req);
    // Nest's own HttpException (404 for unknown routes, body-parser 400/413...) exposes its status via getStatus()
    const status = typeof (error as { getStatus?: () => number })?.getStatus === 'function' ? (error as { getStatus: () => number }).getStatus() : undefined;
    const mapped = mapError(status === undefined ? error : Object.assign(new Error('http'), { status }), correlationId);
    if (mapped.status >= 500) {
      this.logger.error('http.error', { correlationId, method: req.method, path: req.route?.path ?? req.path, status: mapped.status, error: (error as Error)?.message });
    }
    for (const [k, v] of Object.entries(mapped.headers ?? {})) res.setHeader(k, v);
    res.status(mapped.status).json(mapped.body);
  }
}
