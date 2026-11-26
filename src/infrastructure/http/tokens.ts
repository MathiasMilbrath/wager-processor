export const T = {
  CONFIG: Symbol('CONFIG'),
  ORM: Symbol('MIKRO_ORM'),
  DRIVER: Symbol('SQL_DRIVER'),
  UOW: Symbol('UNIT_OF_WORK'),
  ENGINE: Symbol('WAGER_ENGINE'),
  QUERIES: Symbol('WAGER_QUERIES'),
  LOGGER: Symbol('LOGGER'),
  METRICS: Symbol('METRICS'),
  QUEUES: Symbol('SQS_QUEUES'),
  OUTBOX_PUBLISHER: Symbol('OUTBOX_PUBLISHER'),
  REFERENCE_RETRIER: Symbol('REFERENCE_RETRIER'),
  CONSUMER: Symbol('SQS_CONSUMER'),
} as const;
