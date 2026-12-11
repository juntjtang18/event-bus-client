import { randomBytes } from 'node:crypto';

import type {
  EventBusDriver,
  EventBusLogger,
  EventHandler,
  PublishAck,
  PublishOptions,
  SubscribeOptions,
  SubscriptionHandle
} from '../types';

interface Subscription {
  pattern: RegExp;
  topic: string;
  handler: EventHandler<any>;
  group: string | null; // a named queue's subscribers share its messages; null: a broadcast hears every one
}

/** A RabbitMQ topic pattern: `*` is one word, `#` is any number of words. */
function patternOf(topic: string): RegExp {
  const words = topic.split('.').map((w) => (w === '#' ? '.*' : w === '*' ? '[^.]+' : w.replace(/[^a-zA-Z0-9-_]/g, '\\$&')));
  return new RegExp(`^${words.join('\\.')}$`);
}

/**
 * One process's bus, for tests and runs with no broker: what one part of the process publishes, the others hear.
 * Like the RabbitMQ driver, subscribers with the same `consumerName` take turns and a broadcast hears every message.
 * `ack` and `nack` do nothing; a handler that throws is logged.
 */
export class MemoryDriver implements EventBusDriver {
  private readonly subscriptions = new Set<Subscription>();
  private readonly turns = new Map<string, number>();

  constructor(private readonly logger: EventBusLogger) {}

  async publish<TPayload = unknown>(topic: string, payload: TPayload, options: PublishOptions = {}): Promise<PublishAck> {
    const publishedAt = new Date().toISOString();
    const id = `e-${randomBytes(3).toString('hex')}`;
    const deliver = () => {
      const heard = [...this.subscriptions].filter((s) => s.pattern.test(topic));
      const groups = new Map<string, Subscription[]>();
      for (const s of heard) if (s.group !== null) groups.set(s.group, [...(groups.get(s.group) ?? []), s]);
      const chosen = [...groups].map(([group, subs]) => {
        const turn = this.turns.get(group) ?? 0;
        this.turns.set(group, turn + 1);
        return subs[turn % subs.length]!;
      });
      for (const s of [...heard.filter((h) => h.group === null), ...chosen]) {
        const message = { topic, payload: structuredClone(payload), id, attributes: {}, publishedAt, ack: async () => {}, nack: async () => {} };
        void Promise.resolve()
          .then(() => s.handler(message))
          .catch((err) => (this.logger.warn ?? this.logger.info).call(this.logger, `[event-bus-client] ${topic} ${id} failed`, { reason: err instanceof Error ? err.message : String(err) }));
      }
    };
    const after = Number(options.after) > 0 ? Number(options.after) : 0;
    if (after) setTimeout(deliver, after).unref?.();
    else setImmediate(deliver);
    return { driver: 'memory', topic, messageId: id, publishedAt };
  }

  async subscribe<TPayload = unknown>(topic: string, handler: EventHandler<TPayload>, options: SubscribeOptions = {}): Promise<SubscriptionHandle> {
    const sub: Subscription = { pattern: patternOf(topic), topic, handler, group: options.broadcast ? null : `${options.consumerName ?? ''}|${topic}` };
    this.subscriptions.add(sub);
    return {
      driver: 'memory',
      topic,
      unsubscribe: async () => {
        this.subscriptions.delete(sub);
      }
    };
  }

  async close(): Promise<void> {
    this.subscriptions.clear();
  }
}
