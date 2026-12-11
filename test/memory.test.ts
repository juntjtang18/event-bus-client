import { describe, expect, it } from 'vitest';

import { createEventBus } from '../src';

const tick = () => new Promise((resolve) => setImmediate(resolve));

describe('memory driver', () => {
  it('broadcasts reach every subscriber; one consumer name takes turns; others are not heard', async () => {
    const bus = createEventBus({ driver: 'memory', logger: { info: () => undefined } });
    const heard: string[] = [];
    await bus.subscribe('case.turn.progressed', (m) => void heard.push(`page1:${m.payload}`), { broadcast: true });
    await bus.subscribe('case.turn.progressed', (m) => void heard.push(`page2:${m.payload}`), { broadcast: true });
    await bus.subscribe('case.job.run', (m) => void heard.push(`w1:${m.payload}`), { consumerName: 'worker' });
    await bus.subscribe('case.job.run', (m) => void heard.push(`w2:${m.payload}`), { consumerName: 'worker' });
    await bus.publish('case.turn.progressed', 'frame');
    await bus.publish('case.job.run', 'one');
    await bus.publish('case.job.run', 'two');
    await bus.publish('case.other.thing', 'nobody');
    await tick();
    expect(heard.sort()).toEqual(['page1:frame', 'page2:frame', 'w1:one', 'w2:two']);
  });

  it('matches RabbitMQ patterns, and an unsubscribed handler hears nothing', async () => {
    const bus = createEventBus({ driver: 'memory', logger: { info: () => undefined } });
    const heard: string[] = [];
    const all = await bus.subscribe('case.#', (m) => void heard.push(`#:${m.topic}`), { broadcast: true });
    await bus.subscribe('case.*.progressed', (m) => void heard.push(`*:${m.topic}`), { broadcast: true });
    await bus.publish('case.turn.progressed', 1);
    await tick();
    await all.unsubscribe();
    await bus.publish('case.turn.done', 2);
    await tick();
    expect(heard.sort()).toEqual(['#:case.turn.progressed', '*:case.turn.progressed']);
  });

  it('a handler that throws is logged, never thrown to the publisher', async () => {
    const warned: string[] = [];
    const bus = createEventBus({ driver: 'memory', logger: { info: () => undefined, warn: (m) => void warned.push(m) } });
    await bus.subscribe('a.b', () => {
      throw new Error('boom');
    }, { broadcast: true });
    await bus.publish('a.b', {});
    await tick();
    await tick();
    expect(warned).toHaveLength(1);
  });
});
