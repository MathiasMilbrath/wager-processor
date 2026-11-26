/**
 * Load test. `bun run test:load [--mode=engine|http] [--duration=10] [--concurrency=64] [--wallets=200] [--hot=0.2]`
 *
 *  mode=http    drives POST /wagering/transactions on BASE_URLS (default: the 3 compose instances), round-robin.
 *               This is the end-to-end number (HTTP + NestJS + MikroORM + PostgreSQL).
 *  mode=engine  drives the WagerEngine directly on PostgreSQL (TEST_DATABASE_URL). No HTTP / NestJS / SQS in the path:
 *               it measures the financial core (locks, ledger, outbox writes) and nothing else.
 *
 * Workload: BET (70%) / WIN (20%) / LOSS (10%) against `wallets` wallets; `hot` of the traffic hits ONE wallet
 * (the hot-wallet case). 10% of the requests are exact duplicates of an earlier one (idempotent replays).
 * Reported: throughput, p50/p95/p99 of the latency (all requests), error rate, lock conflicts, outbox lag, and the
 * ledger invariant checked at the end of the run.
 */
import { WagerTransactionKind as K } from '../src/domain';
import { brl, closeOrms, makeDriver, makeHarness, openWallet, resetDatabase, uuid, assertBalanceMatchesLedger, collectingMetrics, TEST_DATABASE_URL } from '../test/support/harness';

const arg = (name: string, fallback: string) => process.argv.find((a) => a.startsWith(`--${name}=`))?.split('=')[1] ?? fallback;
const mode = arg('mode', process.env.BASE_URLS ? 'http' : 'engine');
const durationS = Number(arg('duration', '10'));
const concurrency = Number(arg('concurrency', '64'));
const walletCount = Number(arg('wallets', '200'));
const hotRatio = Number(arg('hot', '0.2'));
const baseUrls = (process.env.BASE_URLS ?? 'http://localhost:3001,http://localhost:3002,http://localhost:3003').split(',');

interface Wallet { id: string; playerId: string }
const pct = (sorted: number[], p: number) => sorted[Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))] ?? 0;

async function main() {
  const metrics = collectingMetrics();
  const driver = makeDriver(concurrency + 5);
  let submit: (w: Wallet, body: Record<string, unknown>, key: string) => Promise<{ ok: boolean; status: number | string }>;
  let wallets: Wallet[] = [];

  if (mode === 'engine') {
    await resetDatabase(driver);
    const h = makeHarness(driver, { metrics });
    wallets = await Promise.all(Array.from({ length: walletCount }, () => openWallet(h, '1000000.00')));
    submit = async (_w, body, key) => {
      try {
        const r = await h.engine.submit(
          { idempotencyKey: key, providerId: 'load', externalTransactionId: body.externalTransactionId as string, playerId: body.playerId as string, walletId: body.walletId as string,
            roundId: 'r', gameId: 'g', kind: body.kind as K, money: brl((body.money as { amount: string }).amount) },
          { correlationId: uuid(), source: 'HTTP' });
        return { ok: true, status: r.status };
      } catch (e) {
        return { ok: false, status: (e as { code?: string }).code ?? 'ERR' };
      }
    };
  } else {
    wallets = await Promise.all(Array.from({ length: walletCount }, async (_, i) => {
      const playerId = uuid();
      const res = await fetch(`${baseUrls[i % baseUrls.length]}/wallets`, {
        method: 'POST', headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ playerId, initialBalance: { amount: '1000000.00', currency: 'BRL' } }),
      });
      if (res.status !== 201) throw new Error(`wallet creation failed: ${res.status}`);
      return { id: ((await res.json()) as { id: string }).id, playerId };
    }));
    let rr = 0;
    submit = async (_w, body, key) => {
      const res = await fetch(`${baseUrls[rr++ % baseUrls.length]}/wagering/transactions`, {
        method: 'POST', headers: { 'content-type': 'application/json', 'idempotency-key': key }, body: JSON.stringify(body),
      });
      await res.arrayBuffer();
      return { ok: [200, 201, 202, 422].includes(res.status), status: res.status };
    };
  }

  const hot = wallets[0]!;
  const latencies: number[] = [];
  const statuses = new Map<string | number, number>();
  const recent: Array<{ wallet: Wallet; body: Record<string, unknown>; key: string }> = [];
  let sent = 0;
  let errors = 0;
  const deadline = performance.now() + durationS * 1000;
  const startedAt = performance.now();

  async function worker() {
    while (performance.now() < deadline) {
      let item: (typeof recent)[number];
      if (recent.length > 50 && Math.random() < 0.1) {
        item = recent[Math.floor(Math.random() * recent.length)]!; // exact duplicate
      } else {
        const wallet = Math.random() < hotRatio ? hot : wallets[Math.floor(Math.random() * wallets.length)]!;
        const r = Math.random();
        const kind = r < 0.7 ? K.Bet : r < 0.9 ? K.Win : K.Loss;
        const ext = `ld-${uuid()}`;
        item = {
          wallet, key: ext,
          body: { providerId: 'load', externalTransactionId: ext, playerId: wallet.playerId, walletId: wallet.id, roundId: 'r', gameId: 'g', kind, money: { amount: '1.00', currency: 'BRL' } },
        };
        recent.push(item);
        if (recent.length > 500) recent.shift();
      }
      const t0 = performance.now();
      const res = await submit(item.wallet, item.body, item.key);
      latencies.push(performance.now() - t0);
      sent++;
      if (!res.ok) errors++;
      statuses.set(res.status, (statuses.get(res.status) ?? 0) + 1);
    }
  }
  await Promise.all(Array.from({ length: concurrency }, worker));
  const elapsed = (performance.now() - startedAt) / 1000;

  latencies.sort((a, b) => a - b);
  let outboxLag = 'n/a';
  let conflicts: string | number = 'n/a';
  if (mode === 'engine') {
    const rows = await driver.query(`SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(occurred_at)),0)::float8 AS lag, count(*)::int AS n FROM outbox_messages WHERE published_at IS NULL`);
    outboxLag = `${Number(rows[0]!.lag).toFixed(1)}s oldest unpublished (no publisher running in this mode; ${rows[0]!.n} events pending)`;
    conflicts = [...metrics.counters.entries()].filter(([k]) => k.startsWith('wager_lock_conflicts_total')).reduce((a, [, v]) => a + v, 0);
    await assertBalanceMatchesLedger(driver);
  } else {
    for (const url of baseUrls) {
      const text = await (await fetch(`${url}/metrics`)).text();
      const lag = /wager_outbox_lag_seconds ([\d.]+)/.exec(text)?.[1];
      if (lag !== undefined) outboxLag = `${lag}s (last gauge value on ${url})`;
      const c = [...text.matchAll(/wager_lock_conflicts_total\{[^}]*\} (\d+)/g)].reduce((a, m) => a + Number(m[1]), 0);
      conflicts = (typeof conflicts === 'number' ? conflicts : 0) + c;
    }
  }

  const report = {
    mode, environment: { bun: Bun.version, cpus: navigator.hardwareConcurrency, db: mode === 'engine' ? TEST_DATABASE_URL.replace(/\/\/.*@/, '//') : baseUrls },
    workload: { durationS, concurrency, wallets: walletCount, hotWalletShare: hotRatio, duplicateShare: 0.1 },
    requests: sent, throughputPerSec: Number((sent / elapsed).toFixed(1)),
    latencyMs: { p50: Number(pct(latencies, 50).toFixed(1)), p95: Number(pct(latencies, 95).toFixed(1)), p99: Number(pct(latencies, 99).toFixed(1)) },
    errorRate: Number((errors / Math.max(1, sent)).toFixed(4)), outcomes: Object.fromEntries(statuses),
    lockConflicts: conflicts, outboxLag,
    ledgerInvariant: mode === 'engine' ? 'verified for every wallet' : 'run `POST /wallets/:id/reconciliation` to verify',
  };
  console.log(JSON.stringify(report, null, 2));
  await closeOrms();
  await driver.close();
}
await main();
