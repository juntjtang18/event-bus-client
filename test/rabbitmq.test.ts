import { EventEmitter } from 'node:events';

import { describe, expect, it } from 'vitest';

import { createEventBus } from '../src';

const quiet = { info: () => undefined, warn: () => undefined };
const tick = () => new Promise((resolve) => setImmediate(resolve));

// A broker in memory with amqplib's shape: a topic exchange, queues bound by exact topic, one consumer per queue
// taking turns. `drop()` breaks every live connection as a lost socket does.
function fakeAmqplib(failFirstConnects = 0) {
  const queues = new Map<string, { bindings: Set<string>; consumers: { tag: string; onMessage: (m: unknown) => void }[]; turn: number; options: Record<string, unknown> }>();
  const connections = new Set<EventEmitter>();
  let connects = 0;
  let tags = 0;
  const amqplib = {
    async connect() {
      connects += 1;
      if (connects <= failFirstConnects) throw new Error('ECONNREFUSED');
      const conn = new EventEmitter() as EventEmitter & Record<string, unknown>;
      connections.add(conn);
      const channel = Object.assign(new EventEmitter(), {
        assertExchange: async () => undefined,
        prefetch: async () => undefined,
        async assertQueue(name: string, options: Record<string, unknown>) {
          if (!queues.has(name)) queues.set(name, { bindings: new Set(), consumers: [], turn: 0, options });
          return { queue: name };
        },
        async bindQueue(name: string, _exchange: string, topic: string) {
          queues.get(name)!.bindings.add(topic);
        },
        publish(_exchange: string, topic: string, content: Buffer, properties: Record<string, unknown>) {
          for (const q of queues.values()) {
            if (!q.bindings.has(topic) || !q.consumers.length) continue;
            const consumer = q.consumers[q.turn++ % q.consumers.length]!;
            setImmediate(() => consumer.onMessage({ content, fields: { routingKey: topic }, properties }));
          }
          return true;
        },
        sendToQueue: () => true,
        async consume(name: string, onMessage: (m: unknown) => void) {
          const tag = `t${++tags}`;
          queues.get(name)!.consumers.push({ tag, onMessage });
          return { consumerTag: tag };
        },
        async cancel(tag: string) {
          for (const q of queues.values()) q.consumers = q.consumers.filter((c) => c.tag !== tag);
        },
        ack: () => undefined,
        nack: () => undefined,
        close: async () => undefined
      });
      Object.assign(conn, {
        createChannel: async () => channel,
        close: async () => {
          connections.delete(conn);
        }
      });
      return conn as never;
    }
  };
  return {
    amqplib,
    queues,
    connects: () => connects,
    drop() {
      for (const conn of [...connections]) {
        connections.delete(conn);
        for (const q of queues.values()) q.consumers = [];
        conn.emit('error', new Error('socket closed'));
      }
    }
  };
}

const busOn = (broker: ReturnType<typeof fakeAmqplib>, queuePrefix = 'app') =>
  createEventBus({ driver: 'rabbitmq', config: { url: 'amqp://localhost', exchange: 'app', queuePrefix, amqplib: broker.amqplib, sleep: async () => undefined, logger: quiet } });

describe('rabbitmq driver', () => {
  it('names a queue <prefix>.<consumer>.<topic>, and subscribers of one queue take turns', async () => {
    const broker = fakeAmqplib();
    const bus = busOn(broker);
    const heard: string[] = [];
    await bus.subscribe('case.job.run', async (m) => void heard.push(`a:${(m.payload as { n: number }).n}`), { consumerName: 'worker' });
    await bus.subscribe('case.job.run', async (m) => void heard.push(`b:${(m.payload as { n: number }).n}`), { consumerName: 'worker' });
    expect([...broker.queues.keys()]).toEqual(['app.worker.case.job.run']);
    await bus.publish('case.job.run', { n: 1 });
    await bus.publish('case.job.run', { n: 2 });
    await tick();
    expect(heard.sort()).toEqual(['a:1', 'b:2']);
  });

  it('a broadcast is each subscriber\'s own exclusive queue: every one hears every message', async () => {
    const broker = fakeAmqplib();
    const [web1, web2, worker] = [busOn(broker), busOn(broker), busOn(broker)];
    const heard: string[] = [];
    await web1.subscribe('case.turn.progressed', async (m) => void heard.push(`1:${m.payload}`), { broadcast: true });
    await web2.subscribe('case.turn.progressed', async (m) => void heard.push(`2:${m.payload}`), { broadcast: true });
    const own = [...broker.queues.values()];
    expect(own.map((q) => q.options)).toEqual([
      { exclusive: true, autoDelete: true, durable: false },
      { exclusive: true, autoDelete: true, durable: false }
    ]);
    await worker.publish('case.turn.progressed', 'frame');
    await tick();
    expect(heard.sort()).toEqual(['1:frame', '2:frame']);
  });

  it('reconnects after a lost connection and subscribes again; never throws out of the process', async () => {
    const broker = fakeAmqplib();
    const bus = busOn(broker);
    const heard: unknown[] = [];
    await bus.subscribe('case.turn.progressed', async (m) => void heard.push(m.payload), { broadcast: true });
    broker.drop();
    await tick();
    await tick();
    expect(broker.connects()).toBe(2);
    await bus.publish('case.turn.progressed', 'after the drop');
    await tick();
    expect(heard).toEqual(['after the drop']);
    await bus.close();
  });

  it('keeps trying to connect while it has subscribers', async () => {
    const broker = fakeAmqplib(2);
    const bus = busOn(broker);
    await bus.subscribe('case.turn.progressed', async () => undefined, { broadcast: true });
    expect(broker.connects()).toBe(3);
  });

  it('a publish that cannot connect fails with EVENT_BUS_UNAVAILABLE', async () => {
    const broker = fakeAmqplib(1000);
    const bus = createEventBus({ driver: 'rabbitmq', config: { url: 'amqp://localhost', amqplib: broker.amqplib, publishWaitMs: 20, sleep: () => new Promise((r) => setTimeout(r, 5)), logger: quiet } });
    await expect(bus.publish('a.b.c.d', {})).rejects.toMatchObject({ code: 'EVENT_BUS_UNAVAILABLE' });
    await bus.close();
  });
});
