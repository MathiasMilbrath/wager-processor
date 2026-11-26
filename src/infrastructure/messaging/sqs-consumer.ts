import type { FaultInjector, Logger } from '../../application/ports';
import { NoFaults, noopLogger } from '../../application/ports';
import type { WagerMessageHandler } from './message-handler';
import type { ReceivedMessage, SqsQueues } from './sqs-client';

export interface ConsumerOptions {
  queue: string;
  dlq: string;
  waitTimeSeconds: number;
  faults?: FaultInjector;
  logger?: Logger;
}

/**
 * Long-polling consumer for the FIFO queue.
 *
 *  - Ack (delete) happens strictly AFTER `handler.handle` returned, i.e. after the SQL commit.
 *  - Messages of one MessageGroupId (= wallet) are handled sequentially, groups in parallel.
 *  - If a message of a group is not acked (retry/DLQ failure), the REST of that group in the batch is handed back
 *    immediately so the group order is preserved.
 *  - stop(): finish what is in flight, hand back what was received but not started, then return.
 */
export class SqsConsumer {
  private running = false;
  private loop?: Promise<void>;
  private readonly abort = new AbortController();
  private readonly faults: FaultInjector;
  private readonly logger: Logger;

  constructor(private readonly queues: SqsQueues, private readonly handler: WagerMessageHandler, private readonly options: ConsumerOptions) {
    this.faults = options.faults ?? NoFaults;
    this.logger = options.logger ?? noopLogger;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.loop = this.run();
  }

  async stop(timeoutMs = 25_000): Promise<void> {
    this.running = false;
    this.abort.abort(); // interrupts the long poll; in-flight handlers are NOT interrupted
    if (!this.loop) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<void>((resolve) => { timer = setTimeout(() => resolve(), timeoutMs); });
    await Promise.race([this.loop, timeout]);
    clearTimeout(timer);
  }

  private async run(): Promise<void> {
    while (this.running) {
      let batch: ReceivedMessage[] = [];
      try {
        batch = await this.queues.receive(this.options.queue, 10, this.options.waitTimeSeconds, this.abort.signal);
      } catch (error) {
        if (!this.running) return;
        this.logger.warn('sqs.receive_failed', { error: (error as Error).message });
        await new Promise<void>((r) => setTimeout(() => r(), 1000));
        continue;
      }
      const groups = new Map<string, ReceivedMessage[]>();
      for (const m of batch) groups.set(m.groupId, [...(groups.get(m.groupId) ?? []), m]);
      await Promise.all([...groups.values()].map((g) => this.processGroup(g)));
    }
  }

  private async processGroup(messages: ReceivedMessage[]): Promise<void> {
    for (let i = 0; i < messages.length; i++) {
      const message = messages[i]!;
      if (!this.running) return this.release(messages.slice(i)); // shutting down: give back what we did not start
      const acked = await this.processOne(message);
      if (!acked) return this.release(messages.slice(i + 1)); // keep FIFO order within the wallet's group
    }
  }

  /** Returns true when the message left the queue (acked or moved to DLQ). */
  private async processOne(message: ReceivedMessage): Promise<boolean> {
    try {
      const result = await this.handler.handle(message.body, { receiveCount: message.receiveCount });
      await this.faults.afterCommitBeforeAck(); // chaos hook: the process may die right here
      if (result.disposition === 'ACK') {
        await this.queues.delete(this.options.queue, message.receiptHandle);
        return true;
      }
      if (result.disposition === 'DLQ') {
        this.logger.warn('sqs.to_dlq', { messageId: message.id, reason: result.reason });
        await this.queues.send(this.options.dlq, message.body, message.groupId, `${message.id}:${message.receiveCount}`);
        await this.queues.delete(this.options.queue, message.receiptHandle);
        return true;
      }
      await this.queues.changeVisibility(this.options.queue, message.receiptHandle, result.retryDelaySeconds ?? 1);
      return false;
    } catch (error) {
      // Anything thrown here (broker hiccup after commit, ...) leaves the message in the queue: redelivery is safe (inbox + idempotency).
      this.logger.error('sqs.message_failed', { messageId: message.id, error: (error as Error).message });
      return false;
    }
  }

  private async release(messages: ReceivedMessage[]): Promise<void> {
    await Promise.allSettled(messages.map((m) => this.queues.changeVisibility(this.options.queue, m.receiptHandle, 0)));
  }
}
