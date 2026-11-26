import { describe, expect, test } from 'bun:test';
import { JsonLogger, sanitize } from '../../src/infrastructure/observability/json-logger';
import { MetricsRegistry } from '../../src/infrastructure/observability/metrics-registry';
import { loadConfig } from '../../src/infrastructure/config/config';

describe('JsonLogger', () => {
  test('emits one JSON line with the standard correlation fields', () => {
    const lines: string[] = [];
    new JsonLogger((l) => lines.push(l), 'info').info('wager.submitted', {
      correlationId: 'c1', messageId: 'm1', transactionId: 't1', walletId: 'w1', providerId: 'p1', status: 'PROCESSED',
    });
    const parsed = JSON.parse(lines[0]!);
    expect(parsed).toMatchObject({ level: 'info', msg: 'wager.submitted', correlationId: 'c1', messageId: 'm1', transactionId: 't1', walletId: 'w1', providerId: 'p1' });
    expect(typeof parsed.ts).toBe('string');
  });

  test('never writes financial payloads or secrets', () => {
    const out = sanitize({ walletId: 'w', money: { amount: '10.00' }, balance: '5.00', payload: { a: 1 }, Authorization: 'Bearer x', body: '{}' });
    expect(out).toEqual({ walletId: 'w', money: '[redacted]', balance: '[redacted]', payload: '[redacted]', Authorization: '[redacted]', body: '[redacted]' });
  });

  test('redacts forbidden keys nested inside other fields', () => {
    const out = sanitize({ cmd: { walletId: 'w', money: { amount: '10.00', currency: 'BRL' } }, items: [{ amount: '1.00', id: 'x' }] });
    expect(out).toEqual({ cmd: { walletId: 'w', money: '[redacted]' }, items: [{ amount: '[redacted]', id: 'x' }] });
  });

  test('respects the minimum level', () => {
    const lines: string[] = [];
    const log = new JsonLogger((l) => lines.push(l), 'warn');
    log.info('x');
    log.debug('x');
    log.warn('y');
    expect(lines).toHaveLength(1);
  });
});

describe('MetricsRegistry', () => {
  test('renders counters, gauges and histograms in Prometheus text format', () => {
    const m = new MetricsRegistry();
    m.inc('wager_transactions_total', { status: 'PROCESSED', kind: 'BET' });
    m.inc('wager_transactions_total', { status: 'PROCESSED', kind: 'BET' });
    m.inc('wager_lock_conflicts_total', { kind: 'deadlock' }, 3);
    m.set('wager_outbox_lag_seconds', 4.5);
    m.observe('wager_processing_seconds', 0.03, { source: 'HTTP' });
    m.observe('wager_processing_seconds', 3, { source: 'HTTP' });
    const text = m.render();
    expect(text).toContain('# TYPE wager_transactions_total counter');
    expect(text).toContain('wager_transactions_total{kind="BET",status="PROCESSED"} 2');
    expect(text).toContain('wager_lock_conflicts_total{kind="deadlock"} 3');
    expect(text).toContain('wager_outbox_lag_seconds 4.5');
    expect(text).toContain('wager_processing_seconds_bucket{source="HTTP",le="0.05"} 1');
    expect(text).toContain('wager_processing_seconds_bucket{source="HTTP",le="+Inf"} 2');
    expect(text).toContain('wager_processing_seconds_count{source="HTTP"} 2');
  });
});

describe('loadConfig', () => {
  test('defaults and overrides', () => {
    const c = loadConfig({});
    expect(c.queues.wager).toBe('wager-transactions.fifo');
    expect(c.queues.wagerDlq).toBe('wager-transactions-dlq.fifo');
    expect(c.workers.consumer).toBe(true);
    expect(loadConfig({ CONSUMER_ENABLED: 'false', QUEUE_NAME_PREFIX: 'dev-' }).queues.wager).toBe('dev-wager-transactions.fifo');
  });
  test('rejects garbage numbers', () => {
    expect(() => loadConfig({ PORT: 'abc' })).toThrow(/PORT/);
  });
});
