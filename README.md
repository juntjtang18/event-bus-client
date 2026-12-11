# @langgo/event-bus-client

Driver-based event bus client for Node.js. It exposes a small `publish` / `subscribe` API and loads the selected transport driver lazily.

## Install

Install the package plus only the SDK for the driver you use. Releases are git tags; pin one:

```bash
npm install github:juntjtang18/event-bus-client#v0.2.0
```

The package builds itself on install (`prepare`).

Google Pub/Sub:

```bash
npm install @google-cloud/pubsub
```

RabbitMQ:

```bash
npm install amqplib
```

Postgres:

```bash
npm install pg
```

## Usage

### Explicit API

```ts
import { createEventBus } from '@langgo/event-bus-client';

const eventBus = createEventBus({
  driver: 'google-pubsub',
  config: {
    projectId: process.env.GCP_PROJECT_ID!,
    topicPrefix: process.env.EVENT_BUS_TOPIC_PREFIX,
    subscriptionPrefix: process.env.EVENT_BUS_SUBSCRIPTION_PREFIX || 'event-bus-client',
  },
});
```

### Convenience API

```ts
import { createEventBusFromEnv } from '@langgo/event-bus-client';

const eventBus = createEventBusFromEnv();
```

`createEventBusFromEnv()` reads:

- `EVENT_BUS_DRIVER`
- `GCP_PROJECT_ID`
- `EVENT_BUS_TOPIC_PREFIX`
- `EVENT_BUS_SUBSCRIPTION_PREFIX`
- `EVENT_BUS_POSTGRES_URL`
- `EVENT_BUS_CHANNEL_PREFIX`
- `EVENT_BUS_RABBITMQ_URL`
- `EVENT_BUS_EXCHANGE`
- `EVENT_BUS_QUEUE_PREFIX`
- `EVENT_BUS_PREFETCH`

Env support covers `google-pubsub`, `postgres`, `rabbitmq` and `memory`.

Defaults:

- `EVENT_BUS_DRIVER=google-pubsub`
- `EVENT_BUS_SUBSCRIPTION_PREFIX=event-bus-client`
- `EVENT_BUS_CHANNEL_PREFIX=event_bus`

`GCP_PROJECT_ID` is required when using `google-pubsub`.
`EVENT_BUS_POSTGRES_URL` is required when using `postgres`.
`EVENT_BUS_RABBITMQ_URL` is required when using `rabbitmq`.

### Postgres Example

```ts
import { createEventBus } from '@langgo/event-bus-client';

const eventBus = createEventBus({
  driver: 'postgres',
  config: {
    connectionString: process.env.EVENT_BUS_POSTGRES_URL!,
    channelPrefix: process.env.EVENT_BUS_CHANNEL_PREFIX || 'event_bus',
  },
});
```

### Publish And Subscribe

```ts
import { createEventBusFromEnv } from '@langgo/event-bus-client';

const eventBus = createEventBusFromEnv();

await eventBus.publish('flashcard.added', {
  userId: 'u_123',
  flashcardId: 'f_456',
});

await eventBus.subscribe('flashcard.added', async (message) => {
  console.log(message.payload);
  await message.ack();
});
```

## Driver notes

### Google Pub/Sub

- Creates topics automatically by default.
- Creates one subscription per topic using `subscriptionPrefix`.
- Uses JSON payloads internally.

### RabbitMQ

- Uses a topic exchange (`exchange`, default `event-bus`).
- A subscription's queue is `<queuePrefix>.<consumerName>.<topic>` (either part left out when not set;
  `event-bus-client.<topic>` when neither is). Subscribers with the same queue take turns: shared work.
- `subscribe(topic, handler, { broadcast: true })`: this process's own queue (exclusive, removed with its connection),
  so every process hears every message. For telling open pages, not for work.
- `subscribe(..., { maxPriority })` and `publish(..., { priority })`: a priority queue.
- `publish(..., { after: ms })`: the topic hears the message after `ms`; it waits on the broker meanwhile.
- A lost connection never throws out of the process: the driver reconnects with backoff and subscribes again. A publish
  while the broker is down waits up to `publishWaitMs` (15 s), then fails with code `EVENT_BUS_UNAVAILABLE`.
- Manual acknowledgements are enabled; a handler that throws is nacked and redelivered.

### Memory

- One process's bus, for tests and runs with no broker: `createEventBus({ driver: 'memory' })`.
- Like RabbitMQ, a broadcast hears every message and one queue's subscribers take turns; `*` and `#` patterns work.
- `ack()` and `nack()` do nothing; a handler that throws is logged.

### Postgres

- Uses `LISTEN` / `NOTIFY`.
- `ack()` and `nack()` are no-ops because Postgres notifications do not support message acknowledgement.
- Payloads are limited by Postgres `NOTIFY` size constraints.

## GitHub Packages

Project publishing is configured for GitHub Packages via `publishConfig.registry`.

Important: GitHub Packages expects the package scope to match the owning GitHub user or organization namespace. If you want to publish `@langgo/event-bus-client`, the package should be published from a GitHub account or organization named `langgo`, or the package scope should be changed to match the actual owner namespace.

Create a local `.npmrc` before publishing:

```ini
@langgo:registry=https://npm.pkg.github.com
//npm.pkg.github.com/:_authToken=${GITHUB_TOKEN}
```

Then publish:

```bash
npm publish
```
