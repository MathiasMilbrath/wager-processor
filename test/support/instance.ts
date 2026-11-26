/**
 * One application "instance" as a separate OS process: own connection pool, own engine.
 * Usage: bun run instance.ts <walletId> <playerId> <count> <amount> [keyPrefix]
 * Env: CRASH_AFTER_COMMIT=<n>  -> SIGKILL itself right after the n-th committed submission, before "acking".
 * Prints one JSON line per result and a final summary line.
 */
import { WagerTransactionKind } from '../../src/domain';
import { brl, closeOrms, command, http, makeDriver, makeHarness, makeOrm } from './harness';

const [walletId, playerId, countArg, amount, prefix = 'k'] = process.argv.slice(2) as [string, string, string, string, string?];
const count = Number(countArg);
const crashAt = process.env.CRASH_AFTER_COMMIT ? Number(process.env.CRASH_AFTER_COMMIT) : undefined;

const driver = makeDriver(10);
const h = makeHarness(driver, { orm: makeOrm(10) });
const wallet = { id: walletId, playerId };
const tally: Record<string, number> = {};
let committed = 0;

await Promise.all(
  Array.from({ length: count }, async (_, i) => {
    const cmd = command(wallet, {
      kind: WagerTransactionKind.Bet,
      money: brl(amount),
      externalTransactionId: `${prefix}-${i}`,
      idempotencyKey: `${prefix}-${i}`,
    });
    for (let attempt = 0; attempt < 20; attempt++) {
      try {
        const r = await h.engine.submit(cmd, http());
        committed++;
        if (crashAt !== undefined && committed >= crashAt) process.kill(process.pid, 'SIGKILL'); // dies after COMMIT, before the ack
        const key = `${r.status}${r.idempotentReplay ? '+replay' : ''}`;
        tally[key] = (tally[key] ?? 0) + 1;
        return;
      } catch (error) {
        if ((error as { code?: string }).code !== 'TRANSIENT_INFRASTRUCTURE_ERROR') throw error;
        await new Promise((r) => setTimeout(r, 5 + Math.random() * 20)); // what an SQS retry would do
      }
    }
    throw new Error(`gave up on ${cmd.idempotencyKey}`);
  }),
);
console.log(JSON.stringify({ summary: tally }));
await closeOrms();
await driver.close();
