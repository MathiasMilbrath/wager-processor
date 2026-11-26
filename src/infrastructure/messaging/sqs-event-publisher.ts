import type { EventPublisher } from '../../application/ports';
import type { OutboxMessage } from '../../domain/outbox-message';
import type { SqsQueues } from './sqs-client';

/**
 * Publishes outbox events to the events FIFO queue.
 * MessageGroupId = aggregateId (a wallet's events stay ordered); MessageDeduplicationId = eventId, so a
 * republication after a crash is absorbed by SQS within its 5-minute window and by consumers (eventId) beyond it.
 */
export class SqsEventPublisher implements EventPublisher {
  constructor(private readonly queues: SqsQueues, private readonly queueName: string) {}

  async publish(message: OutboxMessage): Promise<void> {
    await this.queues.send(this.queueName, JSON.stringify(message.payload), message.aggregateId, message.id);
  }
}
