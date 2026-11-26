import { Body, Controller, Get, Headers, HttpCode, Inject, Param, Post, Query, Req, Res } from '@nestjs/common';
import type { Request, Response } from 'express';
import { parseCreateWallet, parseLimit, parseSubmission, requireUuidParam } from '../../application/validation';
import type { WagerQueries } from '../../application/queries';
import type { WagerEngine } from '../../application/wager-engine';
import { correlationIdOf } from './correlation.middleware';
import { statusForSubmission, submissionBody } from './http-mapping';
import { T } from './tokens';

@Controller()
export class WagerController {
  constructor(
    @Inject(T.ENGINE) private readonly engine: WagerEngine,
    @Inject(T.QUERIES) private readonly queries: WagerQueries,
  ) {}

  @Post('wallets')
  async createWallet(@Body() body: unknown, @Req() req: Request, @Res({ passthrough: true }) res: Response) {
    const wallet = await this.engine.createWallet(parseCreateWallet(body), correlationIdOf(req));
    res.status(201);
    return wallet;
  }

  @Get('wallets/:walletId')
  getWallet(@Param('walletId') walletId: string) {
    return this.queries.getWallet(requireUuidParam('walletId', walletId));
  }

  @Get('wallets/:walletId/ledger')
  ledger(@Param('walletId') walletId: string, @Query('cursor') cursor?: string, @Query('limit') limit?: string) {
    return this.queries.ledger(requireUuidParam('walletId', walletId), cursor, parseLimit(limit));
  }

  @Post('wallets/:walletId/reconciliation')
  @HttpCode(200)
  reconcile(@Param('walletId') walletId: string) {
    return this.queries.reconcile(requireUuidParam('walletId', walletId));
  }

  @Post('wagering/transactions')
  async submit(
    @Body() body: unknown,
    @Headers('idempotency-key') idempotencyKey: string | undefined,
    @Req() req: Request,
    @Res({ passthrough: true }) res: Response,
  ) {
    const command = parseSubmission(body, idempotencyKey);
    const result = await this.engine.submit(command, { correlationId: correlationIdOf(req), source: 'HTTP' });
    res.status(statusForSubmission(result));
    return submissionBody(result);
  }

  @Get('wagering/transactions/:transactionId')
  async transaction(@Param('transactionId') id: string) {
    return submissionBody(await this.queries.transactionById(requireUuidParam('transactionId', id)));
  }

  @Get('providers/:providerId/wagering/transactions/:externalTransactionId')
  async byExternalId(@Param('providerId') providerId: string, @Param('externalTransactionId') externalId: string) {
    return submissionBody(await this.queries.transactionByExternalId(providerId, externalId));
  }
}
