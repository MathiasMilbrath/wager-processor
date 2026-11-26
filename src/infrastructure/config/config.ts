export interface AppConfig {
  port: number;
  databaseUrl: string;
  dbPoolMax: number;
  dbLockTimeoutMs: number;
  aws: { region: string; endpoint?: string; accessKeyId?: string; secretAccessKey?: string };
  queues: { wager: string; wagerDlq: string; events: string; autoCreate: boolean; maxReceiveCount: number; visibilityTimeoutSeconds: number; waitTimeSeconds: number };
  workers: { consumer: boolean; outboxPublisher: boolean; referenceRetry: boolean; outboxBatchSize: number; outboxPollMs: number; referencePollMs: number };
  reference: { maxAttempts: number; baseDelayMs: number; maxDelayMs: number };
  shutdownTimeoutMs: number;
  chaosEnabled: boolean;
}

type Env = Record<string, string | undefined>;

function int(env: Env, key: string, fallback: number): number {
  const raw = env[key];
  if (raw === undefined || raw === '') return fallback;
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 0) throw new Error(`${key} must be a non-negative integer, got "${raw}"`);
  return n;
}

function bool(env: Env, key: string, fallback: boolean): boolean {
  const raw = env[key];
  return raw === undefined || raw === '' ? fallback : ['1', 'true', 'yes'].includes(raw.toLowerCase());
}

export function loadConfig(env: Env = process.env): AppConfig {
  const prefix = env.QUEUE_NAME_PREFIX ?? '';
  return {
    port: int(env, 'PORT', 3000),
    databaseUrl: env.DATABASE_URL ?? 'postgres://wager:wager@localhost:5432/wager',
    dbPoolMax: int(env, 'DB_POOL_MAX', 10),
    dbLockTimeoutMs: int(env, 'DB_LOCK_TIMEOUT_MS', 5000),
    aws: {
      region: env.AWS_REGION ?? 'us-east-1',
      endpoint: env.AWS_ENDPOINT_URL || undefined,
      accessKeyId: env.AWS_ACCESS_KEY_ID || undefined,
      secretAccessKey: env.AWS_SECRET_ACCESS_KEY || undefined,
    },
    queues: {
      wager: prefix + (env.QUEUE_WAGER_TRANSACTIONS ?? 'wager-transactions.fifo'),
      wagerDlq: prefix + (env.QUEUE_WAGER_TRANSACTIONS_DLQ ?? 'wager-transactions-dlq.fifo'),
      events: prefix + (env.QUEUE_WAGER_EVENTS ?? 'wager-events.fifo'),
      autoCreate: bool(env, 'QUEUE_AUTO_CREATE', true),
      maxReceiveCount: int(env, 'SQS_MAX_RECEIVE_COUNT', 5),
      visibilityTimeoutSeconds: int(env, 'SQS_VISIBILITY_TIMEOUT_SECONDS', 30),
      waitTimeSeconds: int(env, 'SQS_WAIT_TIME_SECONDS', 5),
    },
    workers: {
      consumer: bool(env, 'CONSUMER_ENABLED', true),
      outboxPublisher: bool(env, 'OUTBOX_PUBLISHER_ENABLED', true),
      referenceRetry: bool(env, 'REFERENCE_RETRY_ENABLED', true),
      outboxBatchSize: int(env, 'OUTBOX_BATCH_SIZE', 50),
      outboxPollMs: int(env, 'OUTBOX_POLL_MS', 500),
      referencePollMs: int(env, 'REFERENCE_POLL_MS', 1000),
    },
    reference: {
      maxAttempts: int(env, 'REFERENCE_MAX_ATTEMPTS', 8),
      baseDelayMs: int(env, 'REFERENCE_BASE_DELAY_MS', 2000),
      maxDelayMs: int(env, 'REFERENCE_MAX_DELAY_MS', 300000),
    },
    shutdownTimeoutMs: int(env, 'SHUTDOWN_TIMEOUT_MS', 25000),
    chaosEnabled: bool(env, 'CHAOS_ENABLED', false),
  };
}
