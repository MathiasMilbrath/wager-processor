import type { Labels, Metrics } from '../../application/ports';

const DEFAULT_BUCKETS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10];

const HELP: Record<string, { type: 'counter' | 'gauge' | 'histogram'; help: string }> = {
  wager_transactions_total: { type: 'counter', help: 'Transactions that reached a status, by status and kind' },
  wager_duplicates_total: { type: 'counter', help: 'Duplicate submissions detected (idempotent replays / redelivered messages)' },
  wager_reference_retries_total: { type: 'counter', help: 'Re-evaluations of PENDING_REFERENCE transactions that still lacked the reference' },
  wager_message_retries_total: { type: 'counter', help: 'SQS messages left for retry, by reason' },
  wager_messages_dlq_total: { type: 'counter', help: 'SQS messages sent to the dead-letter queue' },
  wager_lock_conflicts_total: { type: 'counter', help: 'Lock conflicts (lock timeout, deadlock, version conflict), by kind' },
  wager_outbox_published_total: { type: 'counter', help: 'Outbox events published' },
  wager_outbox_publish_failures_total: { type: 'counter', help: 'Outbox publish failures (will be retried with backoff)' },
  wager_outbox_lag_seconds: { type: 'gauge', help: 'Age in seconds of the oldest unpublished outbox event' },
  wager_processing_seconds: { type: 'histogram', help: 'Latency of processing a submission, by source and outcome' },
  wager_reconciliation_divergences_total: { type: 'counter', help: 'Wallets found with stored balance != balance rebuilt from the ledger' },
  wager_http_requests_total: { type: 'counter', help: 'HTTP requests by method, route and status' },
};

const keyOf = (name: string, labels: Labels = {}) =>
  name + '\u0000' + Object.entries(labels).sort(([a], [b]) => a.localeCompare(b)).map(([k, v]) => `${k}=${v}`).join(',');

const labelText = (labels: Labels, extra?: Labels) => {
  const sorted = Object.entries(labels).sort(([a], [b]) => a.localeCompare(b));
  const parts = [...sorted, ...Object.entries(extra ?? {})].map(([k, v]) => `${k}="${String(v).replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n')}"`);
  return parts.length ? `{${parts.join(',')}}` : '';
};

interface Series { name: string; labels: Labels }
interface Hist extends Series { counts: number[]; sum: number; count: number }

/** In-process Prometheus-format registry (per instance; Prometheus aggregates across instances). */
export class MetricsRegistry implements Metrics {
  private readonly counters = new Map<string, Series & { value: number }>();
  private readonly gauges = new Map<string, Series & { value: number }>();
  private readonly histograms = new Map<string, Hist>();

  inc(name: string, labels: Labels = {}, value = 1): void {
    const k = keyOf(name, labels);
    const s = this.counters.get(k) ?? { name, labels, value: 0 };
    s.value += value;
    this.counters.set(k, s);
  }

  set(name: string, value: number, labels: Labels = {}): void {
    this.gauges.set(keyOf(name, labels), { name, labels, value });
  }

  observe(name: string, seconds: number, labels: Labels = {}): void {
    const k = keyOf(name, labels);
    const h = this.histograms.get(k) ?? { name, labels, counts: DEFAULT_BUCKETS.map(() => 0), sum: 0, count: 0 };
    DEFAULT_BUCKETS.forEach((b, i) => { if (seconds <= b) h.counts[i]!++; });
    h.sum += seconds;
    h.count++;
    this.histograms.set(k, h);
  }

  render(): string {
    const lines: string[] = [];
    const header = (name: string) => {
      const meta = HELP[name];
      if (meta) lines.push(`# HELP ${name} ${meta.help}`, `# TYPE ${name} ${meta.type}`);
    };
    const group = <T extends Series>(map: Map<string, T>) => {
      const byName = new Map<string, T[]>();
      for (const s of map.values()) byName.set(s.name, [...(byName.get(s.name) ?? []), s]);
      return byName;
    };
    for (const [name, list] of group(this.counters)) {
      header(name);
      for (const s of list) lines.push(`${name}${labelText(s.labels)} ${s.value}`);
    }
    for (const [name, list] of group(this.gauges)) {
      header(name);
      for (const s of list) lines.push(`${name}${labelText(s.labels)} ${s.value}`);
    }
    for (const [name, list] of group(this.histograms)) {
      header(name);
      for (const h of list) {
        DEFAULT_BUCKETS.forEach((b, i) => lines.push(`${name}_bucket${labelText(h.labels, { le: String(b) })} ${h.counts[i]}`));
        lines.push(`${name}_bucket${labelText(h.labels, { le: '+Inf' })} ${h.count}`, `${name}_sum${labelText(h.labels)} ${h.sum}`, `${name}_count${labelText(h.labels)} ${h.count}`);
      }
    }
    return lines.join('\n') + '\n';
  }
}
