export type DriverName = 'google-pubsub' | 'postgres' | 'rabbitmq' | 'memory';

export interface EventBusLogger {
  info(message: string, meta?: Record<string, unknown>): void;
  warn?(message: string, meta?: Record<string, unknown>): void;
  error?(message: string, meta?: Record<string, unknown>): void;
  debug?(message: string, meta?: Record<string, unknown>): void;
}

export interface PublishAck {
  driver: DriverName;
  topic: string;
  messageId?: string;
  publishedAt: string;
}

export interface EventMessage<TPayload = unknown> {
  topic: string;
  payload: TPayload;
  id?: string;
  attributes?: Record<string, string>;
  publishedAt?: string;
  raw?: unknown;
  ack(): Promise<void>;
  nack(): Promise<void>;
}

export type EventHandler<TPayload = unknown> = (
  message: EventMessage<TPayload>
) => Promise<void> | void;

export interface SubscriptionHandle {
  driver: DriverName;
  topic: string;
  unsubscribe(): Promise<void>;
}

export interface SubscribeOptions {
  consumerName?: string;
  /** RabbitMQ and memory: this process's own queue, so every process hears every message (not shared work). */
  broadcast?: boolean;
  /** RabbitMQ: the named queue is a priority queue, 0 … maxPriority. */
  maxPriority?: number;
}

export interface PublishOptions {
  /** RabbitMQ: the message's priority on a priority queue. */
  priority?: number;
  /** RabbitMQ and memory: ms to wait before the topic hears the message. */
  after?: number;
}

export interface EventBusDriver {
  publish<TPayload = unknown>(topic: string, payload: TPayload, options?: PublishOptions): Promise<PublishAck>;
  subscribe<TPayload = unknown>(
    topic: string,
    handler: EventHandler<TPayload>,
    options?: SubscribeOptions
  ): Promise<SubscriptionHandle>;
  close(): Promise<void>;
}

export interface EventBus extends EventBusDriver {
  driver: DriverName;
}

export interface GooglePubSubDriverConfig {
  projectId: string;
  topicPrefix?: string;
  subscriptionPrefix?: string;
  autoCreateTopics?: boolean;
  autoCreateSubscriptions?: boolean;
  logger?: EventBusLogger;
}

export interface RabbitMqDriverConfig {
  url: string;
  exchange?: string;
  exchangeType?: 'topic' | 'direct' | 'fanout' | 'headers';
  queuePrefix?: string;
  durable?: boolean;
  prefetch?: number;
  messagePersistent?: boolean;
  reconnectMinMs?: number;
  reconnectMaxMs?: number;
  connectTimeoutMs?: number;
  /** How long a publish waits for a lost connection to come back before it fails. */
  publishWaitMs?: number;
  /** Tests: an amqplib stand-in, and the wait between reconnects. */
  amqplib?: import('./drivers/rabbitmq').AmqplibModule;
  sleep?: (ms: number) => Promise<void>;
  logger?: EventBusLogger;
}

export interface MemoryDriverConfig {
  logger?: EventBusLogger;
}

export interface PostgresDriverConfig {
  connectionString: string;
  channelPrefix?: string;
  logger?: EventBusLogger;
}

export interface DriverConfigMap {
  'google-pubsub': GooglePubSubDriverConfig;
  rabbitmq: RabbitMqDriverConfig;
  postgres: PostgresDriverConfig;
  memory: MemoryDriverConfig;
}

export type CreateEventBusOptions =
  | {
      driver: 'google-pubsub';
      config: GooglePubSubDriverConfig;
      logger?: EventBusLogger;
    }
  | {
      driver: 'rabbitmq';
      config: RabbitMqDriverConfig;
      logger?: EventBusLogger;
    }
  | {
      driver: 'postgres';
      config: PostgresDriverConfig;
      logger?: EventBusLogger;
    }
  | {
      driver: 'memory';
      config?: MemoryDriverConfig;
      logger?: EventBusLogger;
    };
