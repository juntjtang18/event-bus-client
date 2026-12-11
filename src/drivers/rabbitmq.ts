import { randomBytes } from 'node:crypto';

import { maskConnectionString } from '../logger';
import type {
  EventBusDriver,
  EventBusLogger,
  EventHandler,
  PublishAck,
  PublishOptions,
  RabbitMqDriverConfig,
  SubscribeOptions,
  SubscriptionHandle
} from '../types';

const DEFAULT_RECONNECT_MIN_MS = 1000;
const DEFAULT_RECONNECT_MAX_MS = 30000;
const DEFAULT_CONNECT_TIMEOUT_MS = 10000;
const DEFAULT_PUBLISH_WAIT_MS = 15000;

interface RabbitMessageShape<TPayload = unknown> {
  topic: string;
  payload: TPayload;
  publishedAt: string;
}

type Listener = (...args: any[]) => void;

type RabbitConnection = {
  createChannel(): Promise<RabbitChannel>;
  close(): Promise<void>;
  on?(event: string, listener: Listener): void;
};

type RabbitChannel = {
  assertExchange(exchange: string, type: string, options: { durable: boolean }): Promise<unknown>;
  assertQueue(queue: string, options: Record<string, unknown>): Promise<{ queue: string }>;
  bindQueue(queue: string, exchange: string, pattern: string): Promise<unknown>;
  publish(exchange: string, routingKey: string, content: Buffer, options: Record<string, unknown>): boolean;
  sendToQueue(queue: string, content: Buffer, options: Record<string, unknown>): boolean;
  prefetch(count: number): Promise<unknown>;
  consume(
    queue: string,
    onMessage: (message: RabbitConsumedMessage | null) => void,
    options: { noAck: boolean }
  ): Promise<{ consumerTag: string }>;
  cancel(consumerTag: string): Promise<unknown>;
  ack(message: RabbitConsumedMessage): void;
  nack(message: RabbitConsumedMessage, allUpTo?: boolean, requeue?: boolean): void;
  close(): Promise<void>;
  on?(event: string, listener: Listener): void;
};

type RabbitConsumedMessage = {
  content: Buffer;
  fields?: { routingKey?: string; redelivered?: boolean };
  properties: { messageId?: string; headers?: Record<string, string> };
};

export type AmqplibModule = {
  connect(url: string, options?: { timeout?: number }): Promise<RabbitConnection>;
};

interface Subscription {
  id: number;
  topic: string;
  handler: EventHandler<any>;
  options: SubscribeOptions;
  queue: string | null;
  consumerTag: string | null;
  broadcastQueue: string | null;
}

function sanitizeName(value: string): string {
  return value.replace(/[^a-zA-Z0-9-_.]/g, '.');
}

function loadAmqplibModule(injected?: AmqplibModule): AmqplibModule {
  if (injected) return injected;
  try {
    return require('amqplib') as AmqplibModule;
  } catch (error) {
    const reason = error instanceof Error ? ` ${error.message}` : '';
    throw new Error(
      'Driver "rabbitmq" requires the optional peer dependency "amqplib". Install it in the consuming project before using this driver.' +
        reason
    );
  }
}

/** A message's id: its publish, receipt and finish lines carry it. */
function newId(): string {
  return `e-${randomBytes(3).toString('hex')}`;
}

/** The payload as one short line for the log. */
function shown(payload: unknown): string {
  const text = JSON.stringify(payload === undefined ? null : payload);
  return text.length > 300 ? `${text.slice(0, 300)}…` : text;
}

function positive(value: unknown, fallback: number): number {
  const n = Number(value);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

function reasonOf(err: unknown): string {
  return err instanceof Error ? err.message : String(err ?? 'closed');
}

function unavailable(cause?: unknown): Error {
  const err = new Error('RabbitMQ is unavailable') as Error & { code: string; cause?: unknown };
  err.code = 'EVENT_BUS_UNAVAILABLE';
  if (cause) err.cause = cause;
  return err;
}

/**
 * A broken connection or channel never throws out of this driver: amqplib rethrows an 'error' event that has no
 * listener, which would exit the process. The driver drops the dead channel, waits, reconnects with backoff, and
 * re-subscribes every live subscription. A publish while RabbitMQ is down waits up to `publishWaitMs`, then fails with
 * code EVENT_BUS_UNAVAILABLE.
 */
export class RabbitMqDriver implements EventBusDriver {
  private connection?: RabbitConnection;
  private channel?: RabbitChannel;
  private connecting: Promise<RabbitChannel> | null = null;
  private closing = false;
  private waitingPublishes = 0;
  private nextSubscriptionId = 1;
  private readonly subscriptions = new Map<number, Subscription>();
  private readonly reconnectMinMs: number;
  private readonly reconnectMaxMs: number;
  private readonly connectTimeoutMs: number;
  private readonly publishWaitMs: number;
  // Not unref'd: while RabbitMQ is down this timer keeps a subscriber's process alive.
  private readonly sleep: (ms: number) => Promise<void>;

  constructor(
    private readonly config: RabbitMqDriverConfig,
    private readonly logger: EventBusLogger
  ) {
    this.reconnectMinMs = positive(config.reconnectMinMs, DEFAULT_RECONNECT_MIN_MS);
    this.reconnectMaxMs = positive(config.reconnectMaxMs, DEFAULT_RECONNECT_MAX_MS);
    this.connectTimeoutMs = positive(config.connectTimeoutMs, DEFAULT_CONNECT_TIMEOUT_MS);
    this.publishWaitMs = positive(config.publishWaitMs, DEFAULT_PUBLISH_WAIT_MS);
    this.sleep = config.sleep ?? ((ms) => new Promise((resolve) => setTimeout(resolve, ms)));
  }

  /**
   * `options.priority`: the message's place on a priority queue (its subscriber set `maxPriority`).
   * `options.after`: ms to wait before the topic hears it. The message waits on a queue no one takes from
   * (<prefix>.wait.<topic>.<ms>); when it expires, RabbitMQ hands it to the exchange under its topic. Kept by the
   * broker, so a restart meanwhile loses nothing.
   */
  async publish<TPayload = unknown>(topic: string, payload: TPayload, options: PublishOptions = {}): Promise<PublishAck> {
    const id = newId();
    const ch = await this.channelForPublish().catch((err) => {
      this.warn(`[event-bus-client] publish ${topic} ${id} failed: RabbitMQ unavailable`, { payload: shown(payload) });
      throw err;
    });
    const publishedAt = new Date().toISOString();
    const after = Number(options.after) > 0 ? Math.round(Number(options.after)) : 0;
    const body = Buffer.from(JSON.stringify({ topic, payload, publishedAt } satisfies RabbitMessageShape<TPayload>));
    const props = {
      persistent: this.config.messagePersistent ?? true,
      messageId: id,
      ...(options.priority != null ? { priority: options.priority } : {})
    };
    try {
      if (after) {
        const wait = this.queueName(`wait.${topic}.${after}`);
        await ch.assertQueue(wait, {
          durable: this.config.durable ?? true,
          arguments: { 'x-message-ttl': after, 'x-dead-letter-exchange': this.exchange(), 'x-dead-letter-routing-key': topic }
        });
        ch.sendToQueue(wait, body, props);
      } else {
        ch.publish(this.exchange(), topic, body, props);
      }
    } catch (err) {
      this.warn(`[event-bus-client] publish ${topic} ${id} failed`, { reason: reasonOf(err), payload: shown(payload) });
      this.lost(this.connection, err);
      throw unavailable(err);
    }
    this.debug(`[event-bus-client] published ${topic} ${id}`, { ...(after ? { after } : {}), payload: shown(payload) });
    return { driver: 'rabbitmq', topic, messageId: id, publishedAt };
  }

  /**
   * A named queue by default: every subscriber with the same `consumerName` shares it, and each message goes to one of
   * them. `broadcast`: this process's own queue (exclusive, removed with its connection), so every process hears
   * every message; for telling open pages, not for work.
   */
  async subscribe<TPayload = unknown>(
    topic: string,
    handler: EventHandler<TPayload>,
    options: SubscribeOptions = {}
  ): Promise<SubscriptionHandle> {
    const id = this.nextSubscriptionId++;
    const sub: Subscription = {
      id,
      topic,
      handler,
      options,
      queue: null,
      consumerTag: null,
      broadcastQueue: options.broadcast ? this.queueName(`${topic}.${process.pid}-${Math.random().toString(36).slice(2, 8)}`) : null
    };
    this.subscriptions.set(id, sub);
    try {
      const ch = await this.ensureChannel();
      if (!sub.consumerTag && ch === this.channel) await this.consumeOn(ch, sub);
    } catch (err) {
      this.subscriptions.delete(id);
      throw err;
    }
    this.logger.info('[event-bus-client] subscribing to event', {
      driver: 'rabbitmq',
      topic,
      queue: sub.queue,
      consumerName: options.consumerName,
      broadcast: Boolean(options.broadcast)
    });
    return {
      driver: 'rabbitmq',
      topic,
      unsubscribe: async () => {
        this.subscriptions.delete(id);
        if (this.channel && sub.consumerTag) await this.channel.cancel(sub.consumerTag).catch(() => undefined);
        sub.consumerTag = null;
      }
    };
  }

  async close(): Promise<void> {
    this.logger.info('[event-bus-client] closing RabbitMQ driver', { driver: 'rabbitmq' });
    this.closing = true;
    const ch = this.channel;
    const conn = this.connection;
    this.channel = undefined;
    this.connection = undefined;
    await ch?.close().catch(() => undefined);
    await conn?.close().catch(() => undefined);
  }

  private exchange(): string {
    return this.config.exchange ?? 'event-bus';
  }

  /** The environment's prefix first, a named consumer's name after it, then the topic: aierp.ve-worker.ve.job. */
  private queueName(topic: string, consumerName?: string): string {
    const head = [this.config.queuePrefix, consumerName].filter(Boolean);
    return sanitizeName([...(head.length ? head : ['event-bus-client']), topic].join('.'));
  }

  private warn(message: string, meta?: Record<string, unknown>): void {
    (this.logger.warn ?? this.logger.info).call(this.logger, message, meta);
  }

  /** Each message's own lines (published, received, ack): only with a logger that has debug. */
  private debug(message: string, meta?: Record<string, unknown>): void {
    this.logger.debug?.(message, meta);
  }

  private wanted(): boolean {
    return !this.closing && (this.subscriptions.size > 0 || this.waitingPublishes > 0);
  }

  private lost(conn: RabbitConnection | undefined, reason: unknown): void {
    if (!conn || conn !== this.connection) return;
    const ch = this.channel;
    this.channel = undefined;
    this.connection = undefined;
    for (const sub of this.subscriptions.values()) sub.consumerTag = null;
    if (this.closing) return;
    this.warn('[event-bus-client] RabbitMQ connection lost', { reason: reasonOf(reason) });
    try {
      ch?.close().catch(() => undefined);
    } catch {
      /* already closed */
    }
    try {
      conn.close().catch(() => undefined);
    } catch {
      /* already closed */
    }
    if (this.subscriptions.size > 0) this.ensureChannel().catch(() => undefined);
  }

  private async consumeOn(ch: RabbitChannel, sub: Subscription): Promise<void> {
    const queueName = sub.broadcastQueue ?? this.queueName(sub.topic, sub.options.consumerName);
    const asserted = await ch.assertQueue(
      queueName,
      sub.broadcastQueue
        ? { exclusive: true, autoDelete: true, durable: false }
        : {
            durable: this.config.durable ?? true,
            // A priority queue: a message's priority orders the queue, 0 … maxPriority.
            ...(sub.options.maxPriority ? { arguments: { 'x-max-priority': sub.options.maxPriority } } : {})
          }
    );
    await ch.bindQueue(asserted.queue, this.exchange(), sub.topic);
    const { consumerTag } = await ch.consume(
      asserted.queue,
      (message) => {
        if (!message) {
          this.warn('[event-bus-client] RabbitMQ cancelled the consumer', { queue: asserted.queue });
          this.lost(this.connection, new Error(`consumer cancelled on ${asserted.queue}`));
          return;
        }
        const topic = message.fields?.routingKey || sub.topic;
        const id = message.properties?.messageId || newId();
        const started = Date.now();
        void this.handleMessage(ch, sub, message, topic, id, started).catch((err) => {
          this.warn(`[event-bus-client] ${topic} ${id} failed in ${Date.now() - started}ms; nack, RabbitMQ redelivers it`, { reason: reasonOf(err) });
          this.settle(ch, message, 'nack');
        });
      },
      { noAck: false }
    );
    sub.queue = asserted.queue;
    sub.consumerTag = consumerTag;
  }

  private async openOnce(): Promise<RabbitChannel> {
    const amqplib = loadAmqplibModule(this.config.amqplib);
    this.logger.info('[event-bus-client] connecting RabbitMQ client', {
      driver: 'rabbitmq',
      url: maskConnectionString(this.config.url),
      exchange: this.exchange()
    });
    const conn = await amqplib.connect(this.config.url, { timeout: this.connectTimeoutMs });
    conn.on?.('error', (err: unknown) => this.lost(conn, err));
    conn.on?.('close', (err: unknown) => this.lost(conn, err));
    try {
      const ch = await conn.createChannel();
      ch.on?.('error', (err: unknown) => this.lost(conn, err));
      ch.on?.('close', () => this.lost(conn, new Error('channel closed')));
      await ch.assertExchange(this.exchange(), this.config.exchangeType ?? 'topic', { durable: this.config.durable ?? true });
      if (this.config.prefetch) await ch.prefetch(this.config.prefetch);
      this.connection = conn;
      this.channel = ch;
      for (const sub of this.subscriptions.values()) await this.consumeOn(ch, sub);
      return ch;
    } catch (err) {
      if (this.connection === conn) {
        this.connection = undefined;
        this.channel = undefined;
      }
      await conn.close().catch(() => undefined);
      throw err;
    }
  }

  private async connectLoop(): Promise<RabbitChannel> {
    let delay = this.reconnectMinMs;
    for (let attempt = 1; ; attempt++) {
      if (this.closing) throw unavailable();
      try {
        const ch = await this.openOnce();
        if (attempt > 1) this.logger.info('[event-bus-client] RabbitMQ reconnected', { attempt, subscriptions: this.subscriptions.size });
        return ch;
      } catch (err) {
        if (!this.wanted()) throw unavailable(err);
        this.warn('[event-bus-client] RabbitMQ connect failed; retrying', { attempt, retryInMs: delay, reason: reasonOf(err) });
        await this.sleep(delay);
        delay = Math.min(delay * 2, this.reconnectMaxMs);
      }
    }
  }

  private ensureChannel(): Promise<RabbitChannel> {
    if (this.channel) return Promise.resolve(this.channel);
    this.connecting ??= this.connectLoop().finally(() => {
      this.connecting = null;
    });
    return this.connecting;
  }

  private async channelForPublish(): Promise<RabbitChannel> {
    if (this.channel) return this.channel;
    this.waitingPublishes += 1;
    let timer: NodeJS.Timeout | undefined;
    try {
      return await Promise.race([
        this.ensureChannel(),
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(unavailable()), this.publishWaitMs);
          timer.unref?.();
        })
      ]);
    } finally {
      clearTimeout(timer);
      this.waitingPublishes -= 1;
    }
  }

  private settle(ch: RabbitChannel, message: RabbitConsumedMessage, kind: 'ack' | 'nack'): void {
    if (ch !== this.channel) {
      this.warn(`[event-bus-client] skip ${kind}: the channel was replaced; RabbitMQ redelivers the message`);
      return;
    }
    try {
      if (kind === 'ack') ch.ack(message);
      else ch.nack(message, false, true);
    } catch (err) {
      this.warn(`[event-bus-client] ${kind} failed; RabbitMQ redelivers the message`, { reason: reasonOf(err) });
    }
  }

  private async handleMessage(
    ch: RabbitChannel,
    sub: Subscription,
    message: RabbitConsumedMessage,
    topic: string,
    id: string,
    started: number
  ): Promise<void> {
    const parsed = JSON.parse(message.content.toString('utf8')) as RabbitMessageShape;
    this.debug(`[event-bus-client] received ${topic} ${id}`, { queue: sub.queue, payload: shown(parsed.payload) });
    const finish = (kind: 'ack' | 'nack') => async () => {
      this.settle(ch, message, kind);
      this.debug(`[event-bus-client] ${kind} ${topic} ${id} in ${Date.now() - started}ms`);
    };
    await sub.handler({
      topic: parsed.topic ?? topic,
      payload: parsed.payload,
      id,
      attributes: message.properties?.headers ?? {},
      publishedAt: parsed.publishedAt,
      raw: message,
      ack: finish('ack'),
      nack: finish('nack')
    });
  }
}
