/**
 * Graceful shutdown (spec §10: "em SIGTERM, concluir mensagens em andamento ou devolver a visibilidade") against a REAL
 * SQS emulator and a REAL PostgreSQL (SQS_TEST_ENDPOINT, default http://localhost:4566).
 *
 * On SIGTERM the app calls WorkersService.beforeApplicationShutdown -> SqsConsumer.stop(); this test drives stop() directly
 * while a message is provably in flight (blocked right before COMMIT). The OS-signal wiring itself is exercised by the
 * Docker stack (`docker compose stop app-1` -> shutdown.begin -> shutdown.complete, exit 0): Windows has no POSIX signals,
 * so sending SIGTERM to a child process would not be portable here.
 */
import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { GetQueueAttributesCommand } from '@aws-sdk/client-sqs';
import type { FaultInjector } from '../../src/application/ports';
import { SQS_MESSAGE_TYPE } from '../../src/application/validation';
import { loadConfig } from '../../src/infrastructure/config/config';
import { CONSUMER_NAME, WagerMessageHandler } from '../../src/infrastructure/messaging/message-handler';
import { SqsQueues } from '../../src/infrastructure/messaging/sqs-client';
import { SqsConsumer } from '../../src/infrastructure/messaging/sqs-consumer';
import type { SqlDriver } from '../../src/infrastructure/persistence/sql';
import { assertBalanceMatchesLedger, makeDriver, makeHarness, openWallet, resetDatabase, scalar, uuid, type Harness } from '../support/harness';

// Real broker by default (the MiniStack of docker compose, like TEST_DATABASE_URL defaults to the compose PostgreSQL).
// SQS_TEST_ENDPOINT=off skips the suite explicitly; an emulator that is down makes it FAIL, never silently skip.
const endpoint = process.env.SQS_TEST_ENDPOINT === 'off' ? undefined : (process.env.SQS_TEST_ENDPOINT || 'http://localhost:4566');
const suite = endpoint ? describe : describe.skip;

suite('graceful shutdown of the SQS consumer (real broker)', () => {
  const run = uuid().slice(0, 8);
  // Long visibility timeout ON PURPOSE: a message that was neither acked nor handed back would stay invisible for 60 s,
  // far beyond this test's deadline. Finishing quickly therefore proves the shutdown released what it did not process.
  const config = loadConfig({
    ...process.env, AWS_ENDPOINT_URL: endpoint, AWS_ACCESS_KEY_ID: 'test', AWS_SECRET_ACCESS_KEY: 'test', QUEUE_NAME_PREFIX: `s${run}-`,
    SQS_MAX_RECEIVE_COUNT: '5', SQS_VISIBILITY_TIMEOUT_SECONDS: '60', SQS_WAIT_TIME_SECONDS: '1',
  });
  let driver: SqlDriver;
  let queues: SqsQueues;

  beforeAll(async () => {
    driver = makeDriver();
    await resetDatabase(driver);
    queues = new SqsQueues(config);
    await queues.ensureQueues();
  });
  afterAll(async () => {
    await driver.close();
  });

  const consumerFor = (h: Harness) =>
    new SqsConsumer(
      queues,
      new WagerMessageHandler(h.engine, { consumerName: CONSUMER_NAME, maxReceiveCount: config.queues.maxReceiveCount }),
      { queue: config.queues.wager, dlq: config.queues.wagerDlq, waitTimeSeconds: 1 },
    );

  const betMessage = (w: { id: string; playerId: string }, i: number) => {
    const ext = `shutdown-${run}-${i}`;
    return JSON.stringify({
      messageId: `m-${ext}`, type: SQS_MESSAGE_TYPE, occurredAt: new Date().toISOString(),
      data: { providerId: 'provider-a', externalTransactionId: ext, idempotencyKey: `provider-a:${ext}`, playerId: w.playerId, walletId: w.id,
        roundId: 'r', gameId: 'g', kind: 'BET', money: { amount: '1.00', currency: 'BRL' } },
    });
  };

  const queueDepth = async () => {
    const out = await queues.client.send(new GetQueueAttributesCommand({
      QueueUrl: await queues.url(config.queues.wager),
      AttributeNames: ['ApproximateNumberOfMessages', 'ApproximateNumberOfMessagesNotVisible'],
    }));
    return Number(out.Attributes?.ApproximateNumberOfMessages ?? 0) + Number(out.Attributes?.ApproximateNumberOfMessagesNotVisible ?? 0);
  };

  const until = async (predicate: () => Promise<boolean>, ms: number) => {
    const end = Date.now() + ms;
    while (Date.now() < end) { if (await predicate()) return; await new Promise((r) => setTimeout(r, 200)); }
    throw new Error('timeout waiting for condition');
  };

  test('stop() finishes the in-flight message (commit + ack) and hands the unstarted ones back; another instance finishes the rest exactly once', async () => {
    const TOTAL = 8;
    // Instance A: every submission blocks right before COMMIT until we let it go, so "in flight" is deterministic.
    let armed = false;
    let inFlight!: () => void;
    const reachedCommit = new Promise<void>((r) => { inFlight = r; });
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    const slow: FaultInjector = {
      beforeCommit: async () => { if (armed) { inFlight(); await gate; } },
      afterCommitBeforeAck: () => undefined,
    };
    const a = makeHarness(driver, { faults: slow });
    const w = await openWallet(a, '100.00'); // not armed yet: the wallet opens normally

    // One wallet = one FIFO group: the consumer handles these strictly one after the other.
    for (let i = 0; i < TOTAL; i++) await queues.send(config.queues.wager, betMessage(w, i), w.id, `d-${run}-${i}`);

    armed = true;
    const consumerA = consumerFor(a);
    consumerA.start();
    await reachedCommit; // a message is now inside its SQL transaction, not committed yet

    const stopping = consumerA.stop(20_000); // what SIGTERM triggers
    await new Promise((r) => setTimeout(r, 300));
    release(); // the in-flight one may now commit; stop() must wait for it and ack it
    await stopping;

    const committedByA = await scalar<number>(driver, `SELECT count(*)::int FROM wager_transactions WHERE wallet_id=$1 AND kind='BET'`, [w.id]);
    expect(committedByA).toBe(1); // finished the in-flight message, did NOT start the next ones

    // Instance B (no faults) takes over the rest. With a 60 s visibility timeout this only completes in time
    // if A handed the unstarted messages back (visibility 0) and deleted (acked) the one it committed.
    const b = makeHarness(driver);
    const consumerB = consumerFor(b);
    consumerB.start();
    try {
      await until(async () => (await b.queries.getWallet(w.id)).balance.amount === `${100 - TOTAL}.00`, 15_000);
      await until(async () => (await queueDepth()) === 0, 10_000); // nothing left behind, nothing invisible
    } finally {
      await consumerB.stop(10_000);
    }

    expect(await scalar<number>(driver, `SELECT count(*)::int FROM wallet_ledger_entries WHERE wallet_id=$1 AND direction='DEBIT'`, [w.id])).toBe(TOTAL);
    expect(await scalar<number>(driver, `SELECT count(*)::int FROM inbox_messages WHERE message_id LIKE $1 AND processed_at IS NOT NULL`, [`m-shutdown-${run}-%`])).toBe(TOTAL);
    await assertBalanceMatchesLedger(driver, w.id);
  }, 60_000);
});
