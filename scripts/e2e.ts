/**
 * End-to-end smoke test against the REAL running stack: `docker compose up --build` (3 app instances + PostgreSQL + MiniStack).
 *
 *   bun run test:e2e
 *   BASE_URLS=http://localhost:3001,http://localhost:3002,http://localhost:3003 SQS_ENDPOINT=http://localhost:4566 bun run test:e2e
 *
 * Exercises the wiring the automated suites do not: NestJS controllers/filter, the MikroORM driver, the SQS consumer and the
 * outbox publisher running inside the app containers. Requests are spread over the instances on purpose.
 * Every run uses fresh ids, so it can be repeated against the same stack. Exit code 0 = all checks passed.
 */
import {
  DeleteMessageCommand, GetQueueUrlCommand, ReceiveMessageCommand, SendMessageCommand, SQSClient,
} from '@aws-sdk/client-sqs';

const BASES = (process.env.BASE_URLS ?? 'http://localhost:3001,http://localhost:3002,http://localhost:3003').split(',').map((s) => s.trim());
const at = (i: number) => BASES[i % BASES.length]!;
const sqs = new SQSClient({
  region: process.env.AWS_REGION ?? 'us-east-1',
  endpoint: process.env.SQS_ENDPOINT ?? 'http://localhost:4566',
  credentials: { accessKeyId: 'test', secretAccessKey: 'test' },
});
const RUN = crypto.randomUUID().slice(0, 8);
const PROVIDER = 'provider-e2e';

let failures = 0;
function check(name: string, ok: boolean, info?: unknown): void {
  if (!ok) failures++;
  console.log(`${ok ? 'OK  ' : 'FAIL'} ${name}${ok ? '' : `  -> ${JSON.stringify(info)}`}`);
}

async function call(base: string, method: string, path: string, body?: unknown, headers: Record<string, string> = {}) {
  const res = await fetch(base + path, {
    method,
    headers: { 'content-type': 'application/json', ...headers },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await res.text();
  return { status: res.status, body: text ? JSON.parse(text) : null };
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const queueUrl = async (name: string) => (await sqs.send(new GetQueueUrlCommand({ QueueName: name }))).QueueUrl!;

// ------------------------------------------------------------------ readiness
for (const base of BASES) {
  const ready = await call(base, 'GET', '/health/ready').catch((e) => ({ status: 0, body: String(e) }));
  check(`${base} /health/ready`, ready.status === 200, ready);
}
if (failures) {
  console.log('\nstack not ready: run `docker compose up --build` first');
  process.exit(1);
}

// ------------------------------------------------------------------ wallet
const player = crypto.randomUUID();
const w = await call(at(0), 'POST', '/wallets', { playerId: player, initialBalance: { amount: '100.00', currency: 'BRL' } });
check('POST /wallets -> 201, version 1, balance 100.00', w.status === 201 && w.body.version === 1 && w.body.balance.amount === '100.00', w);
const walletId: string = w.body.id;
const dupWallet = await call(at(1), 'POST', '/wallets', { playerId: player, initialBalance: { amount: '5.00', currency: 'BRL' } });
check('duplicate wallet (same player + currency) -> 409', dupWallet.status === 409, dupWallet);

const ext = (name: string) => `${name}-${RUN}`;
const tx = (name: string, kind: string, amount: string, extra: Record<string, unknown> = {}) => ({
  providerId: PROVIDER, externalTransactionId: ext(name), playerId: player, walletId, roundId: `round-${RUN}`, gameId: 'fortune-chimp',
  kind, money: { amount, currency: 'BRL' }, ...extra,
});
const key = (name: string) => ({ 'Idempotency-Key': `${PROVIDER}:${ext(name)}` });
const submit = (i: number, name: string, kind: string, amount: string, extra: Record<string, unknown> = {}) =>
  call(at(i), 'POST', '/wagering/transactions', tx(name, kind, amount, extra), key(name));

// ------------------------------------------------------------------ mandatory scenario across instances
const [a, b] = await Promise.all([submit(0, 'bet-a', 'BET', '80.00'), submit(1, 'bet-b', 'BET', '80.00')]);
check(
  '2 x 80.00 on 100.00, one per instance, in parallel -> one 201, one 422 INSUFFICIENT_FUNDS',
  [a.status, b.status].sort().join() === '201,422' && [a, b].some((r) => r.body.failureCode === 'INSUFFICIENT_FUNDS'),
  [a, b],
);
const winner = a.status === 201 ? 'bet-a' : 'bet-b';

// ------------------------------------------------------------------ idempotency and validation
const replay = await submit(2, winner, 'BET', '80.00');
check('replay on another instance -> 200, idempotentReplay, original balance 20.00',
  replay.status === 200 && replay.body.idempotentReplay === true && replay.body.balance?.amount === '20.00', replay);
const conflict = await submit(2, winner, 'BET', '1.00');
check('same Idempotency-Key + different payload -> 409', conflict.status === 409, conflict);
const badAmount = await submit(0, 'bad-amount', 'BET', '1.005');
check('amount with 3 decimals -> 400', badAmount.status === 400, badAmount);
const noKey = await call(at(0), 'POST', '/wagering/transactions', tx('no-key', 'BET', '1.00'));
check('missing Idempotency-Key -> 400', noKey.status === 400, noKey);
const opening = await submit(0, 'opening', 'OPENING', '1.00');
check('OPENING cannot be submitted -> 400', opening.status === 400, opening);

// ------------------------------------------------------------------ out-of-order reference over HTTP
const refund = await submit(0, 'refund-early', 'REFUND', '5.00', { referenceExternalTransactionId: ext('bet-late') });
check('REFUND before its BET -> 202 PENDING_REFERENCE', refund.status === 202 && refund.body.status === 'PENDING_REFERENCE', refund);
const late = await submit(1, 'bet-late', 'BET', '5.00');
check('the referenced BET arrives -> 201', late.status === 201, late);

// ------------------------------------------------------------------ SQS: duplicate delivery + poison message
const wagerQueue = await queueUrl('wager-transactions.fifo');
const message = {
  messageId: `msg-${RUN}`, type: 'WagerTransactionRequested', occurredAt: new Date().toISOString(),
  data: { ...tx('win-sqs', 'WIN', '10.00'), idempotencyKey: `${PROVIDER}:${ext('win-sqs')}` },
};
for (let i = 0; i < 2; i++) { // same messageId delivered twice (distinct broker dedup ids, so SQS does not absorb it)
  await sqs.send(new SendMessageCommand({ QueueUrl: wagerQueue, MessageBody: JSON.stringify(message), MessageGroupId: walletId, MessageDeduplicationId: `${message.messageId}-${i}` }));
}
const poison = { ...message, messageId: `poison-${RUN}`, data: { ...message.data, money: { amount: 'abc', currency: 'BRL' } } };
await sqs.send(new SendMessageCommand({ QueueUrl: wagerQueue, MessageBody: JSON.stringify(poison), MessageGroupId: `poison-${RUN}`, MessageDeduplicationId: poison.messageId }));

let viaSqs: Awaited<ReturnType<typeof call>> | undefined;
let refundNow: Awaited<ReturnType<typeof call>> | undefined;
for (let i = 0; i < 60; i++) {
  viaSqs = await call(at(i), 'GET', `/providers/${PROVIDER}/wagering/transactions/${ext('win-sqs')}`);
  refundNow = await call(at(i), 'GET', `/providers/${PROVIDER}/wagering/transactions/${ext('refund-early')}`);
  if (viaSqs.status === 200 && refundNow.body?.status === 'PROCESSED') break;
  await sleep(500);
}
check('WIN sent through SQS -> PROCESSED', viaSqs?.status === 200 && viaSqs.body.status === 'PROCESSED', viaSqs);
check('pending REFUND applied by the reference worker after its BET arrived', refundNow?.body?.status === 'PROCESSED', refundNow);

const dlq = await queueUrl('wager-transactions-dlq.fifo');
let inDlq = false;
for (let i = 0; i < 15 && !inDlq; i++) {
  const got = await sqs.send(new ReceiveMessageCommand({ QueueUrl: dlq, MaxNumberOfMessages: 10, WaitTimeSeconds: 1 }));
  for (const m of got.Messages ?? []) {
    if (m.Body?.includes(poison.messageId)) {
      inDlq = true;
      await sqs.send(new DeleteMessageCommand({ QueueUrl: dlq, ReceiptHandle: m.ReceiptHandle }));
    }
  }
}
check('invalid SQS message -> DLQ', inDlq);

// ------------------------------------------------------------------ final state: 100 - 80 - 5 + 5 + 10 = 30.00
await sleep(1500); // give a (wrong) second delivery of the WIN time to show up before asserting
const wallet = await call(at(2), 'GET', `/wallets/${walletId}`);
check('final balance 30.00 (the doubly delivered WIN credited once)', wallet.body?.balance?.amount === '30.00', wallet.body);

const page1 = await call(at(1), 'GET', `/wallets/${walletId}/ledger?limit=2`);
const page2 = page1.body?.nextCursor
  ? await call(at(1), 'GET', `/wallets/${walletId}/ledger?limit=50&cursor=${encodeURIComponent(page1.body.nextCursor)}`)
  : { status: 0, body: { items: [] } };
const entries = [...(page1.body?.items ?? []), ...(page2.body?.items ?? [])];
// OPENING + winning BET + late BET + REFUND + WIN = 5 entries, read through two pages of the opaque cursor
check('ledger: 5 entries across 2 pages of the opaque cursor', page1.body?.items?.length === 2 && entries.length === 5, { page1: page1.body, page2: page2.body });

const rec = await call(at(0), 'POST', `/wallets/${walletId}/reconciliation`);
check('reconciliation -> consistent, stored == calculated == 30.00',
  rec.status === 200 && rec.body.consistent === true && rec.body.storedBalance.amount === '30.00' && rec.body.calculatedBalance.amount === '30.00', rec.body);

// ------------------------------------------------------------------ transactional outbox -> wager-events.fifo
const events = await queueUrl('wager-events.fifo');
const types = new Set<string>();
const expected = ['WagerTransactionProcessed', 'WagerTransactionRejected', 'WalletBalanceChanged', 'WagerTransactionPendingReference'];
for (let i = 0; i < 30 && !expected.every((t) => types.has(t)); i++) {
  const got = await sqs.send(new ReceiveMessageCommand({ QueueUrl: events, MaxNumberOfMessages: 10, WaitTimeSeconds: 1 }));
  for (const m of got.Messages ?? []) {
    const event = JSON.parse(m.Body!);
    if (m.Body!.includes(walletId)) {
      types.add(event.eventType);
      await sqs.send(new DeleteMessageCommand({ QueueUrl: events, ReceiptHandle: m.ReceiptHandle }));
    }
  }
}
check('outbox published the 4 event types for this wallet', expected.every((t) => types.has(t)), [...types]);

const metrics = await (await fetch(`${at(0)}/metrics`)).text();
check('/metrics exposes Prometheus series', metrics.includes('wager_transactions_total') && metrics.includes('wager_outbox_lag_seconds'));

console.log(failures === 0 ? '\nALL CHECKS PASSED' : `\n${failures} CHECK(S) FAILED`);
process.exit(failures ? 1 : 0);
