/**
 * End-to-end through a REAL SQS emulator (MiniStack / LocalStack) and a REAL PostgreSQL.
 * Uses SQS_TEST_ENDPOINT (default http://localhost:4566: docker compose up -d postgres sqs; see README "Testes").
 * NOTE: written against the AWS SDK v3 API; it needs `bun install` and a running emulator.
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { loadConfig } from '../../src/infrastructure/config/config';
import { CONSUMER_NAME, WagerMessageHandler } from '../../src/infrastructure/messaging/message-handler';
import { SqsQueues } from '../../src/infrastructure/messaging/sqs-client';
import { SqsConsumer } from '../../src/infrastructure/messaging/sqs-consumer';
import { SqsEventPublisher } from '../../src/infrastructure/messaging/sqs-event-publisher';
import { OutboxPublisher } from '../../src/application/outbox-publisher';
import { SQS_MESSAGE_TYPE } from '../../src/application/validation';
import { WagerTransactionKind as K } from '../../src/domain';
import { assertBalanceMatchesLedger, brl, command, makeDriver, makeHarness, openWallet, resetDatabase, uuid, type Harness } from '../support/harness';

// Real broker by default (the MiniStack of docker compose, like TEST_DATABASE_URL defaults to the compose PostgreSQL).
// SQS_TEST_ENDPOINT=off skips the suite explicitly; an emulator that is down makes it FAIL, never silently skip.
const endpoint = process.env.SQS_TEST_ENDPOINT === 'off' ? undefined : (process.env.SQS_TEST_ENDPOINT || 'http://localhost:4566');
const suite = endpoint ? describe : describe.skip;

suite('SQS consumer + outbox publisher (real broker)', () => {
  let h: Harness;
  let queues: SqsQueues;
  let consumer: SqsConsumer;
  const run = uuid().slice(0, 8);
  const config = loadConfig({
    ...process.env, AWS_ENDPOINT_URL: endpoint, AWS_ACCESS_KEY_ID: 'test', AWS_SECRET_ACCESS_KEY: 'test', QUEUE_NAME_PREFIX: `t${run}-`,
    SQS_MAX_RECEIVE_COUNT: '2', SQS_VISIBILITY_TIMEOUT_SECONDS: '2', SQS_WAIT_TIME_SECONDS: '1',
  });

  beforeAll(async () => {
    const driver = makeDriver();
    await resetDatabase(driver);
    h = makeHarness(driver);
    queues = new SqsQueues(config);
    await queues.ensureQueues();
    consumer = new SqsConsumer(
      queues,
      new WagerMessageHandler(h.engine, { consumerName: CONSUMER_NAME, maxReceiveCount: config.queues.maxReceiveCount }),
      { queue: config.queues.wager, dlq: config.queues.wagerDlq, waitTimeSeconds: 1 },
    );
    consumer.start();
  });
  afterAll(async () => {
    await consumer.stop(10_000);
    await h.driver.close();
  });

  const message = (w: { id: string; playerId: string }, over: Record<string, unknown> = {}, messageId = `m-${uuid()}`) => {
    const c = command(w, { kind: K.Bet, money: brl('25.00') });
    return {
      messageId,
      body: JSON.stringify({
        messageId, type: SQS_MESSAGE_TYPE, occurredAt: new Date().toISOString(),
        data: { providerId: c.providerId, externalTransactionId: c.externalTransactionId, idempotencyKey: c.idempotencyKey, playerId: w.playerId, walletId: w.id,
          roundId: 'r', gameId: 'g', kind: 'BET', money: { amount: '25.00', currency: 'BRL' }, ...over },
      }),
    };
  };
  const until = async (predicate: () => Promise<boolean>, ms = 20_000) => {
    const end = Date.now() + ms;
    while (Date.now() < end) { if (await predicate()) return; await new Promise((r) => setTimeout(r, 200)); }
    throw new Error('timeout waiting for condition');
  };
  const balance = async (id: string) => (await h.queries.getWallet(id)).balance.amount;

  test('a message is consumed, applied and acked; a redelivered copy (new dedup id) does not debit twice', async () => {
    const w = await openWallet(h, '100.00');
    const m = message(w);
    await queues.send(config.queues.wager, m.body, w.id, `d-${uuid()}`);
    await queues.send(config.queues.wager, m.body, w.id, `d-${uuid()}`); // broker-level redelivery of the same logical message
    await until(async () => (await balance(w.id)) === '75.00');
    await new Promise((r) => setTimeout(r, 2500));
    expect(await balance(w.id)).toBe('75.00');
    await assertBalanceMatchesLedger(h.driver, w.id);
  }, 40_000);

  test('an invalid message goes to the DLQ and never touches a balance', async () => {
    const w = await openWallet(h, '100.00');
    const bad = message(w, { money: { amount: '1.999', currency: 'BRL' } });
    await queues.send(config.queues.wager, bad.body, w.id, `d-${uuid()}`);
    let found = false;
    await until(async () => {
      const got = await queues.receive(config.queues.wagerDlq, 10, 1);
      found = got.some((g) => g.body.includes(bad.messageId));
      return found;
    });
    expect(await balance(w.id)).toBe('100.00');
  }, 40_000);

  test('outbox events reach the events queue once published', async () => {
    const w = await openWallet(h, '100.00');
    await h.engine.submit(command(w, { kind: K.Bet }), { correlationId: 'c', source: 'HTTP' });
    const pub = new OutboxPublisher(h.uow, new SqsEventPublisher(queues, config.queues.events), { batchSize: 100 });
    expect((await pub.publishBatch()).published).toBeGreaterThan(0);
    const got = await queues.receive(config.queues.events, 10, 2);
    expect(got.length).toBeGreaterThan(0);
    expect(JSON.parse(got[0]!.body)).toHaveProperty('eventType');
  }, 30_000);
});
