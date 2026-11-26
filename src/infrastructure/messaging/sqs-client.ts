import {
  ChangeMessageVisibilityCommand,
  CreateQueueCommand,
  DeleteMessageCommand,
  GetQueueAttributesCommand,
  GetQueueUrlCommand,
  QueueDoesNotExist,
  ReceiveMessageCommand,
  SQSClient,
  SendMessageCommand,
} from '@aws-sdk/client-sqs';
import type { AppConfig } from '../config/config';

export interface ReceivedMessage {
  id: string;
  receiptHandle: string;
  body: string;
  groupId: string;
  receiveCount: number;
}

/** Thin, test-friendly wrapper over the SQS API: the only file that imports the AWS SDK. */
export class SqsQueues {
  readonly client: SQSClient;
  private urls = new Map<string, string>();

  constructor(private readonly config: AppConfig) {
    this.client = new SQSClient({
      region: config.aws.region,
      endpoint: config.aws.endpoint,
      credentials: config.aws.accessKeyId && config.aws.secretAccessKey
        ? { accessKeyId: config.aws.accessKeyId, secretAccessKey: config.aws.secretAccessKey }
        : undefined,
    });
  }

  /** Creates DLQ first, then the main queue with a redrive policy: SQS itself moves poison messages after maxReceiveCount. */
  async ensureQueues(): Promise<void> {
    const q = this.config.queues;
    const fifo = { FifoQueue: 'true', ContentBasedDeduplication: 'false' };
    const dlqUrl = await this.create(q.wagerDlq, { ...fifo, MessageRetentionPeriod: '1209600' });
    const dlqArn = (await this.client.send(new GetQueueAttributesCommand({ QueueUrl: dlqUrl, AttributeNames: ['QueueArn'] }))).Attributes?.QueueArn;
    await this.create(q.wager, {
      ...fifo,
      VisibilityTimeout: String(q.visibilityTimeoutSeconds),
      RedrivePolicy: JSON.stringify({ deadLetterTargetArn: dlqArn, maxReceiveCount: q.maxReceiveCount }),
    });
    await this.create(q.events, { ...fifo, VisibilityTimeout: String(q.visibilityTimeoutSeconds) });
  }

  private async create(name: string, attributes: Record<string, string>): Promise<string> {
    const out = await this.client.send(new CreateQueueCommand({ QueueName: name, Attributes: attributes })); // idempotent when attributes match
    this.urls.set(name, out.QueueUrl!);
    return out.QueueUrl!;
  }

  async url(name: string): Promise<string> {
    const cached = this.urls.get(name);
    if (cached) return cached;
    const out = await this.client.send(new GetQueueUrlCommand({ QueueName: name }));
    this.urls.set(name, out.QueueUrl!);
    return out.QueueUrl!;
  }

  /** Readiness probe: the main queue must exist and answer. */
  async ping(): Promise<void> {
    try {
      await this.client.send(new GetQueueAttributesCommand({ QueueUrl: await this.url(this.config.queues.wager), AttributeNames: ['QueueArn'] }));
    } catch (error) {
      if (error instanceof QueueDoesNotExist) this.urls.clear();
      throw error;
    }
  }

  async receive(queueName: string, max: number, waitSeconds: number, abortSignal?: AbortSignal): Promise<ReceivedMessage[]> {
    const out = await this.client.send(
      new ReceiveMessageCommand({
        QueueUrl: await this.url(queueName),
        MaxNumberOfMessages: max,
        WaitTimeSeconds: waitSeconds,
        MessageSystemAttributeNames: ['ApproximateReceiveCount', 'MessageGroupId'],
        AttributeNames: ['All'], // legacy field: some emulators only honour this one for system attributes
      }),
      { abortSignal },
    );
    return (out.Messages ?? []).map((m) => ({
      id: m.MessageId ?? '',
      receiptHandle: m.ReceiptHandle!,
      body: m.Body ?? '',
      groupId: m.Attributes?.MessageGroupId ?? 'default',
      receiveCount: Number(m.Attributes?.ApproximateReceiveCount ?? '1'),
    }));
  }

  async delete(queueName: string, receiptHandle: string): Promise<void> {
    await this.client.send(new DeleteMessageCommand({ QueueUrl: await this.url(queueName), ReceiptHandle: receiptHandle }));
  }

  /** seconds = 0 hands the message back immediately (used on shutdown / to preserve group order). */
  async changeVisibility(queueName: string, receiptHandle: string, seconds: number): Promise<void> {
    await this.client.send(new ChangeMessageVisibilityCommand({ QueueUrl: await this.url(queueName), ReceiptHandle: receiptHandle, VisibilityTimeout: seconds }));
  }

  async send(queueName: string, body: string, groupId: string, deduplicationId: string): Promise<void> {
    await this.client.send(
      new SendMessageCommand({ QueueUrl: await this.url(queueName), MessageBody: body, MessageGroupId: groupId, MessageDeduplicationId: deduplicationId }),
    );
  }
}
