# @softwarity/nestjs-amqp

[![npm version](https://img.shields.io/npm/v/@softwarity/nestjs-amqp.svg)](https://www.npmjs.com/package/@softwarity/nestjs-amqp)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-yellow.svg)](https://www.apache.org/licenses/LICENSE-2.0)
[![Node](https://img.shields.io/node/v/@softwarity/nestjs-amqp.svg)](https://nodejs.org)
[![Unit tests](https://github.com/softwarity/nestjs-amqp/actions/workflows/unit-tests.yml/badge.svg)](https://github.com/softwarity/nestjs-amqp/actions/workflows/unit-tests.yml)
[![RabbitMQ](https://github.com/softwarity/nestjs-amqp/actions/workflows/integration-rabbitmq.yml/badge.svg)](https://github.com/softwarity/nestjs-amqp/actions/workflows/integration-rabbitmq.yml)
[![Artemis](https://github.com/softwarity/nestjs-amqp/actions/workflows/integration-artemis.yml/badge.svg)](https://github.com/softwarity/nestjs-amqp/actions/workflows/integration-artemis.yml)
[![Qpid](https://github.com/softwarity/nestjs-amqp/actions/workflows/integration-qpid.yml/badge.svg)](https://github.com/softwarity/nestjs-amqp/actions/workflows/integration-qpid.yml)
[![OpenTelemetry: natively instrumented](https://img.shields.io/badge/OpenTelemetry-natively%20instrumented-f5a800?logo=opentelemetry&logoColor=white)](https://opentelemetry.io/docs/concepts/instrumentation/libraries/)

**AMQP 1.0 integration for NestJS, powered by [rhea](https://github.com/amqp/rhea).** A thin, RxJS-friendly wrapper that exposes decorator-based publishers and consumers — designed for RabbitMQ 4.x (native AMQP 1.0), Apache Artemis, and Apache Qpid Broker-J — all three verified on every push ([support matrix](#broker-support)).

📚 **Full documentation:** [softwarity.github.io/nestjs-amqp](https://softwarity.github.io/nestjs-amqp/)

---

> ## Topology lives with the broker — by design
>
> The library opens senders and receivers on destinations declared **broker-side**; it does not create them from the application. That is a deliberate choice. Queues, streams, exchanges, dead-letter wiring and grants are infrastructure: kept next to the broker — a definitions file, a broker configuration, IaC — they are reviewed, versioned, and the same in every environment. Declared by each service at startup instead, the topology would be spread over every service, two versions of one service could disagree on a queue's arguments, and every service would need the broker rights to create and reconfigure destinations.
>
> In practice: declare each destination before the service starts. One that is missing is reported, not papered over — the broker refuses the link with `amqp:not-found`, the library logs it once as an `ERROR` and does not retry, `send()` fails at once, `emit()` returns `false` and `emitConfirmed()` errors with `unsent`. On Artemis and Kalahari, turn auto-creation off to get a mistyped address caught that way. `emitTopologyManifest: true` writes the snippets your service needs.
>
> Full examples for **RabbitMQ 4.x** (`definitions.json` + docker-compose), **Apache Artemis** (`broker.properties` / `broker.xml`), **Apache Qpid**, and **Kalahari** (`kalahari.toml`, or per service on Kubernetes with the Kalahari operator) live on the [doc site](https://softwarity.github.io/nestjs-amqp/#/broker-topology).

---

## Why?

`@nestjs/microservices` only covers AMQP 0.9.1 (via `amqplib`). When you want **AMQP 1.0** features — long-lived sessions, link credit, source filters, message annotations, stream consumers — `rhea` is the canonical Node.js client. This library wraps rhea so the rest of your codebase only sees `@AmqpQueue`, `@Consume`, and Observables.

## Features

- 🎯 **Decorator-based** publishers (`@AmqpQueue`, `@AmqpTopic`) and consumers (`@Consume`, `@Subscribe`)
- 🌐 **Multi-broker** — speak to several brokers from one service; one connection / reply stream / DLQ per broker
- 🔄 **Request/Reply** via per-process correlation prefix on a shared reply stream (opt-in)
- 📡 **Broadcast/PubSub** (`@Subscribe`) — RabbitMQ streams, Artemis multicast addresses, Qpid fanout exchanges; with [durable subscriptions and selectors](#external-subscribers--durable-subscriptions-selectors-filters-tls)
- 🔒 **TLS (`amqps://`) and SASL EXTERNAL** — client-certificate authentication, private CAs
- ✔️ **Confirmed publish** (`emitConfirmed`) — wait for the broker's delivery verdict instead of an optimistic boolean
- 🔭 **[OpenTelemetry built in](#observability--opentelemetry)** — traces **and** metrics, with no configuration and no dependency on the SDK. Nothing to enable: register an SDK in your app and the spans and instruments appear
- 🔁 **Built-in retry policy** (`maxDelivery`, `dlq`) on work-queue consumers (opt-in)
- 💀 **Optional DLQ browser** — paginate, replay, drop dead-lettered messages
- 🧬 **Pluggable wire codec** — JSON by default with `Date` round-trip + ObjectId auto-rehydration; bring your own per broker (msgpack, protobuf, …)
- 📄 **[Raw bodies](#raw-bodies--text-xml-bytes)** — send and receive text (XML, CSV…) or bytes as they are, per message, per destination or per consumer
- 🔍 **[Selectors and AMQP filters](#amqp-filters--subscribeaddress--filter-)** — JMS selectors, properties / application-properties / SQL filter expressions and no-local, applied by the broker, checked against what it says it applies
- 🔧 **`forRoot` / `forRootAsync`** configuration
- ⚛️ **RxJS-native** — no Promise wrapper, no axios-style imperative shapes

## Installation

```bash
npm install @softwarity/nestjs-amqp rhea
# peer deps you probably already have
npm install @nestjs/common @nestjs/core rxjs reflect-metadata
```

Works with NestJS 10, 11 and 12. NestJS 12 ships as ESM only; this library is CommonJS and loads it through Node's `require(esm)`, so with NestJS 12 you need Node.js ≥ 20.19 or ≥ 22.12 (ESM apps work too).

---

# Getting started — the 90% case

The simplest, most common setup: **one broker, fire-and-forget publish, basic consume — no DLQ, no request/reply**. Declare as many queues and topics as you need; the simplification here is the feature surface, not the quantity. Reply/DLQ are opt-in features documented further down.

### 1. Declare your queues and topics broker-side

Destinations are declared broker-side, not by the application — [a deliberate choice](#topology-lives-with-the-broker--by-design). Declare whatever your service needs (one queue, ten queues, mixed work-queues and broadcast streams — same exercise). With RabbitMQ 4.x via `definitions.json`:

```json
{
  "queues": [
    {
      "name": "orders.create",
      "vhost": "/",
      "durable": true,
      "auto_delete": false,
      "arguments": { "x-queue-type": "quorum" }
    },
    {
      "name": "orders.ship",
      "vhost": "/",
      "durable": true,
      "auto_delete": false,
      "arguments": { "x-queue-type": "quorum" }
    },
    {
      "name": "changes.bulletin",
      "vhost": "/",
      "durable": true,
      "auto_delete": false,
      "arguments": { "x-queue-type": "stream", "x-max-age": "1h" }
    }
  ]
}
```

Quorum queues for work-queue semantics (one consumer per message), stream queues for broadcast (every consumer sees every message). The library makes no assumption about how many you declare.

### 2. Register the module

```ts
import { Module } from '@nestjs/common';
import { AmqpModule } from '@softwarity/nestjs-amqp';

@Module({
  imports: [
    AmqpModule.forRoot({
      url: 'amqp://localhost:5672',
      username: 'guest',
      password: 'guest',
    }),
  ],
})
export class AppModule {}
```

A single broker (the name is implicit — internally `'default'`). Because only one broker is configured, the `brokerName` argument is optional on every decorator and on the locator — the library resolves the lone broker automatically. If you want a custom name (visible as the AMQP container ID on the broker management UI), wrap in an array even with one entry: `AmqpModule.forRoot([{ name: 'my-svc', url, ... }])`.

### 3. Publish — fire and forget

```ts
import { Injectable } from '@nestjs/common';
import { AmqpQueue, AmqpTopic } from '@softwarity/nestjs-amqp';

@Injectable()
export class OrdersService {
  @AmqpQueue('orders.create')
  private readonly create!: AmqpQueue<OrderBody>;

  @AmqpQueue('orders.ship')
  private readonly ship!: AmqpQueue<OrderShipped>;

  @AmqpTopic('changes.bulletin')
  private readonly changes!: AmqpTopic<BulletinChange>;

  newOrder(body: OrderBody): void {
    this.create.emit(body);                       // fire-and-forget
  }

  notifyShipped(body: OrderShipped): void {
    this.ship.emit(body);
    this.changes.emit({ type: 'shipped', orderId: body.id, when: new Date().toISOString() });
  }
}
```

`@AmqpQueue` for work-queues (point-to-point) and `@AmqpTopic` for broadcast. `emit()` returns synchronously a `boolean` — `true` if the message was handed off to the sender, `false` if the broker is disabled or not connected. The boolean lets the caller fall back (e.g. NestJS `EventEmitter2` for in-process delivery, a local outbox, …):

```ts
if (!this.orders.emit(body)) {
  this.bus.emit('orders.create', body);   // in-process fallback
}
```

Each handle is generic on the payload type — every call site is type-checked at compile time.

`true` means *handed to the sender*, not *the broker took it*. When you need the broker's word before you commit to something on your side, use [`emitConfirmed()`](#confirmed-publish--emitconfirmed).

### 4. Consume

```ts
import { Injectable } from '@nestjs/common';
import { Consume, Subscribe } from '@softwarity/nestjs-amqp';

@Injectable()
export class OrdersListener {
  // The single un-annotated argument is bound to the JSON-decoded body.
  // Equivalent to writing @AmqpBody() explicitly.
  @Consume('orders.create')
  onCreate(order: OrderBody): void {
    this.svc.handle(order);
  }

  @Consume('orders.ship')
  onShip(shipped: OrderShipped): void {
    this.svc.markShipped(shipped);
  }

  @Subscribe('changes.bulletin')
  onChange(change: BulletinChange): void {
    this.realtime.publish(change);
  }
}
```

Start the app — you'll see a boot log section like `broker 'default': 3 consumer(s)` followed by one line per binding (each tagged `@Consume` or `@Subscribe`). You're done.

### What's NOT in the 90% case

The bootstrap above intentionally skips three optional features. Add them à la carte:

| Feature | What you gain | What you have to do |
|---|---|---|
| [Request / reply (`send()`)](#request--reply--opt-in) | Wait for a reply Observable — RPC-style. | Declare a broadcast reply destination broker-side (stream, multicast address, fanout exchange), add `replyStreamAddress` to the broker config. |
| [Confirmed publish (`emitConfirmed()`)](#confirmed-publish--emitconfirmed) | Know whether the broker actually took the message. | Nothing — subscribe to the returned Observable instead of reading `emit()`'s boolean. |
| [Retry & DLQ](#retry--dlq--opt-in) | Auto-retry on handler error, then route the failed message to a DLQ. | Declare a DLX + DLQ broker-side, set `{ maxDelivery, dlq: true }` on the decorator. |
| [Multiple brokers](#multi-broker) | Speak to several brokers from one service. | Pass an array to `forRoot`, pass `brokerName` on each decorator. |
| [Durable subscriptions, selectors, TLS](#external-subscribers--durable-subscriptions-selectors-filters-tls) | Survive an absence, filter on the broker, authenticate with a certificate. | `durable` / `selector` on the decorator, `tls` / `saslMechanism` on the broker. |

---

# Request / reply — opt-in

`AmqpQueue.send()` returns an `Observable` that resolves with the peer's reply. It needs three things:

### 1. Declare a broadcast reply destination broker-side

Every instance of the service must see every reply — it keeps its own by correlation prefix. On RabbitMQ that is a stream queue:

```json
{
  "queues": [{
    "name": "my-service.replies",
    "vhost": "/",
    "durable": true,
    "auto_delete": false,
    "arguments": { "x-queue-type": "stream", "x-max-age": "5m" }
  }]
}
```

On Artemis, a **multicast** address (`addressConfigurations."my-service.replies".routingTypes=MULTICAST` in `broker.properties`); on Qpid Broker-J, a **fanout exchange**. A plain queue works with a single instance only: with several, they compete for replies and each swallows some of the others', which then time out.

### 2. Set `replyStreamAddress` on the broker options

```ts
AmqpModule.forRoot({
  url: 'amqp://localhost:5672',
  username: 'guest', password: 'guest',
  replyStreamAddress: 'my-service.replies',   // ← REQUIRED for send()
});
```

### 3. Call `send()` on the publisher side

```ts
createOrder(body: OrderBody): Observable<OrderConfirmation> {
  return this.orders.send<OrderConfirmation>(body, { timeoutMs: 5000 });
}
```

### 4. Return a value from the consumer to auto-reply

```ts
@Consume('orders.create')
onCreate(body: OrderBody): Observable<OrderConfirmation> {
  return this.svc.create(body);   // resolved value -> auto-shipped on reply_to
}
```

The library generates a per-process correlation prefix at boot and filters incoming replies on the shared reply stream — every instance sees every reply but only routes its own. Trade-off: N× bandwidth per reply (negligible for low-volume RPC on a LAN).

Without `replyStreamAddress` set on the broker, `send()` throws `AmqpConnectionError` at the call site. `emit()` and `@Consume` continue to work unchanged.

📚 Full details: [doc site → Request / reply](https://softwarity.github.io/nestjs-amqp/#/request-reply)

---

# Confirmed publish — `emitConfirmed()`

**`emit()` — I don't want to know. `emitConfirmed()` — tell me what the broker did with it.**

`emit()` returns as soon as the message is handed to the sender, so a message no queue is bound to leaves silently — the most common topology mistake there is. `emitConfirmed()` returns an Observable that completes only once the broker **accepted** the delivery, and errors with an `AmqpPublishError` otherwise:

```ts
import { AmqpPublishError } from '@softwarity/nestjs-amqp';

@AmqpQueue('tasks.trigger')
private readonly triggers!: AmqpQueue<TriggerBody>;

fire(trigger: TriggerBody): Observable<void> {
  return this.triggers.emitConfirmed(trigger);   // completes = the broker has it
}
```

```ts
this.triggers.emitConfirmed(trigger).subscribe({
  next: () => this.schedule.advanceDueDate(trigger.id),   // safe: the broker took it
  error: (err: AmqpPublishError) => this.logger.error(`${err.outcome}: ${err.message}`),
});
```

The Observable is cold, like `send()`: nothing is published until something subscribes, and each subscription publishes once. It emits a single `void` and completes, so `firstValueFrom(...)` resolves.

### Not the same thing as `send()`

| | Waits for | Resolves when |
|---|---|---|
| `emit()` | nothing — returns a `boolean` synchronously | the message was handed to the sender |
| `emitConfirmed()` | a **delivery verdict** from the broker | the broker took responsibility for the message |
| `send()` | an **application reply** from a consumer | your consumer returned a value |

`emitConfirmed()` needs no `replyStreamAddress` and no consumer: the verdict is an AMQP 1.0 disposition sent by the broker itself. It is available on `AmqpQueue<T>` **and** `AmqpTopic<T>`, from the decorators as well as from `AmqpDestinations`.

### What the broker's verdicts mean

| Outcome | Meaning (RabbitMQ) | Result |
|---|---|---|
| `accepted` | every target queue took the message — on a quorum queue, a majority of replicas wrote it to disk | completes |
| `released` | the message was routed to **no** queue: wrong address, missing binding | errors, `outcome: 'released'` |
| `rejected` | a target queue refused it: length limit reached, queue unavailable | errors, `outcome: 'rejected'`, AMQP `condition` carried |
| `modified` | the broker asked for the message to be changed before redelivery (RabbitMQ doesn't use it publisher-side today) | errors, `outcome: 'modified'` |

Three more failures never reach the broker at all and are reported the same way, so a caller can never mistake them for a success: `'unsent'` (broker disabled, connection not open, or the link failed), `'disconnected'` (the connection dropped before the verdict) and `'timeout'`.

**Portability.** Delivery outcomes are core AMQP 1.0, not a RabbitMQ extension: `emitConfirmed()` carries no broker-specific handling, and is verified against RabbitMQ 4.x, Artemis and Qpid Broker-J in the integration suite. What a broker *reports*, though, follows its own routing policy.

Which one you get for a **missing destination** depends on how the address resolves. On RabbitMQ 4.x and Qpid Broker-J a queue that doesn't exist fails the link attach, so it surfaces right away as `'unsent'` with `condition: 'amqp:not-found'` — verified in the integration suite. `'released'` is what you get when the address does resolve but nothing downstream takes the message, typically an exchange with no matching binding. Artemis in its image's default configuration (`auto-create-queues = true`) **creates** the missing address instead, so the publish comes back `accepted`; with auto-creation off — as in the integration suite — it fails the attach like the other two (verified). Kalahari does the same, with `auto_create_addresses` / `auto_create_queues` on by default (verified both ways). Turn auto-creation off if you want a typo in an address to be caught. In every case, a confirmation means *the broker took the message*, never *a consumer is listening*.

```ts
if (err instanceof AmqpPublishError && err.outcome === 'released') {
  // nothing is bound to this address — a topology bug, not a transient failure
}
```

`released` and `rejected` are also logged at `warn` level by the library, whichever method published the message.

### The guard delay

`emitConfirmed()` never waits forever. The delay covers the whole publish — getting credit on the link, then the broker's verdict:

```ts
AmqpModule.forRoot({
  url: 'amqp://localhost',
  confirmTimeoutMs: 5_000,        // default: defaultSendTimeoutMs (30s)
});

this.triggers.emitConfirmed(trigger, { timeoutMs: 2_000 });   // per call
```

A delivery verdict is a broker round-trip, not an application round-trip: set it well below the reply timeout when a publisher should give up quickly.

When the link has no credit yet — normal right after connecting, or under broker flow control — the message is held back rather than handed to rhea, so a failed confirm always means nothing was published. That wait is part of the same guard delay.

📚 Full details: [doc site → Confirmed publish](https://softwarity.github.io/nestjs-amqp/#/confirmed-publish)

---

# Observability — OpenTelemetry

[![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-natively%20instrumented-f5a800?logo=opentelemetry&logoColor=white)](https://opentelemetry.io/)

**Your trace does not stop at the broker, and the half of your system that no HTTP request ever touches stops being invisible.** This library is *natively instrumented* — traces and metrics: it emits its own spans and carries the W3C trace context in every message, so the work a consumer does belongs to the trace of the HTTP request that published it — across the wire, across services.

There is nothing to enable, nothing to configure, and no option to pass.

```ts
// Nothing here mentions telemetry. That's the point.
this.orders.emit(body);
```

```
GET /orders/42                                  ← your gateway
└─ send orders.create               PRODUCER    ← this library, publisher side
   └─ process orders.create         CONSUMER    ← this library, consumer side
      └─ pg.query                               ← your other instrumentation
```

## How it can be both built in and optional

The package depends on [`@opentelemetry/api`](https://www.npmjs.com/package/@opentelemetry/api) — and on nothing else, not the SDK, not an exporter. That package has **zero dependencies** and is inert on its own: with no SDK registered by your application, `trace.getTracer()` hands back a no-op tracer and the context injection writes **nothing**. The instrumentation code is therefore unconditional, with no flag and no `if` — and costs nothing when you don't do observability. A unit spec holds that claim to the wire: with no SDK, a published message gets **no** `application_properties` added.

The endpoint, the exporter, the sampler and the service name belong to your application's own telemetry bootstrap. This library never reads an environment variable and never forces a sampling decision.

## What it emits

Two spans per hop — the propagation alone would not do, because a span crossing a broker must show the hop, not hide it:

| Span | Kind | When it ends |
|---|---|---|
| `send <address>` | `PRODUCER` | `emit()`: the message is handed to the sender. `emitConfirmed()`: **the broker's verdict arrives** — so the span's duration is the confirm latency |
| `send <address>` | `CLIENT` | `send()`: the whole request/reply round trip, with the publish nested inside it |
| `process <address>` | `CONSUMER` | your handler returns, or its Observable completes or errors |

Attributes follow the messaging semantic conventions: `messaging.system` (from the detected broker brand), `messaging.destination.name`, `messaging.operation.name`, `messaging.operation.type`, `messaging.message.id`, `messaging.message.conversation_id`, and `error.type` on failure — carrying the AMQP outcome (`released`, `rejected`, `unsent`, `timeout`) for a confirmed publish that failed.

## Parent-child, and what that implies

A consumer's `process` span is a **child** of the publish, not a linked root. The semantic conventions make links their default and allow parent-child for message-by-message processing — which is this library's only mode.

The consequence is the point: a consumer that instruments nothing of its own still appears inside the trace that caused it, and **inherits that trace's sampling decision**. If a single gateway starts your traces with `parentbased_always_off` everywhere else, that invariant survives untouched. The cost is honest: a message that sits in a queue for a long time produces a long trace with a gap in it.

### A message from a system that sets no traceparent

Then there is nothing to inherit: the `process` span is a **root**, and your application's sampler decides. It has what it needs to decide well — a sampler receives the span name (`process orders.create`), the kind (`CONSUMER`) and the attributes, so a service that is an entry point for foreign messages can sample exactly those roots, per destination, without this library exposing a single option.

## Request / reply, and dead letters

- **`send()`** opens a `CLIENT` span for the round trip and attaches the reply as a **link**, not a child. On a shared reply stream the reply belongs to the consumer's trace; claiming it as a descendant of the request would be a fiction. Both sides carry `messaging.message.conversation_id` — the correlation id.
- **A message that already carries a trace context keeps it.** Its context is never overwritten; the publish gets a link to it instead. That is what makes a **dead letter** still correlate with the publication that produced it, and what makes a DLQ replay point back at the original trace rather than at the admin request that replayed it.

## Metrics

The traces above need a parent to be worth anything. A consumer draining a queue filled by a scheduler, a retry or a DLQ replay has **no HTTP request and — under a `parentbased_always_off` sampler — no trace either**. Metrics are what make that half of the system visible, and the library emits four, on the same terms as the spans: the API only, no configuration, no option.

| Instrument | Type | Recorded |
|---|---|---|
| `messaging.client.sent.messages` | counter | one per publish attempt, success or not |
| `messaging.client.operation.duration` | histogram, seconds | the publish — for `emitConfirmed()`, **up to the broker's verdict**, so it measures confirm latency |
| `messaging.client.consumed.messages` | counter | one per message handed to a handler |
| `messaging.process.duration` | histogram, seconds | how long the handler took, Observable handlers included |

Attributes are the conventional ones: `messaging.system`, `messaging.destination.name`, `messaging.operation.name`, and `error.type` when it failed — carrying the AMQP outcome, so `released`, `rejected`, `unsent` and `timeout` are what you alert on. Histogram buckets come from the conventions' own recommendation, passed as *advice* so your views can override them.

### The signal for work failing quietly

`messaging.client.operation.duration` also records the settlements that are not plain acceptances, with the AMQP outcome in `messaging.operation.name`:

| `messaging.operation.name` | What happened |
|---|---|
| `reject` | attempts exhausted, routed to the dead-letter queue |
| `accept` **with** `error.type` | attempts exhausted with **no DLQ configured** — the message was dropped, and nothing holds it now. The most insidious of the three |
| `modify` | handed back for another delivery: a retry |

A successful acceptance is never recorded here — `messaging.client.consumed.messages` already counts it. So any point on this instrument is, by construction, something going wrong.

### The library emits; collecting is your application's business

This is worth stating plainly, because metrics are **absent far more often than traces**. `NodeSDK` points `OTEL_METRICS_EXPORTER` at `otlp` by default, which fails loudly every minute when nothing is listening — so plenty of services pin it to `none` on purpose and never think about it again.

The consequence: a service can have working traces and **no meter at all**. In that case this library records into no-op instruments, costs nothing, and says nothing. Updating to this version does not make metrics appear; registering a `MeterProvider` in your application does.

## Caveat worth knowing

Messaging semantic conventions — metrics included — are still in *development* status upstream. Attribute names may move; the spec's own advice is not to chase versions until they stabilise, which is what this library does.

📚 Full details: [doc site → Tracing](https://softwarity.github.io/nestjs-amqp/#/tracing)

---

# Retry & DLQ — opt-in

Retry and DLQ are off by default (`maxDelivery: 1`, `dlq: false`) — handler errors silently drop the message.

> **The lib never publishes to a DLQ itself.** On terminal failure with `dlq: true`, it calls `delivery.reject()` and the **broker** routes the message via its own DLX configuration. If the queue has no DLX broker-side, `dlq: true` is silently ignored (the broker discards rejected messages).

### Setup with RabbitMQ 4.x

**1. Declare DLX + DLQ broker-side:**

```json
{
  "exchanges": [{
    "name": "my-service.dlx",
    "vhost": "/",
    "type": "direct",
    "durable": true,
    "auto_delete": false
  }],

  "queues": [
    {
      "name": "payments.process",
      "vhost": "/",
      "durable": true,
      "arguments": {
        "x-queue-type": "quorum",
        "x-dead-letter-exchange": "my-service.dlx",
        "x-dead-letter-routing-key": "payments.process"
      }
    },
    {
      "name": "my-service.dlq",
      "vhost": "/",
      "durable": true,
      "arguments": { "x-queue-type": "quorum" }
    }
  ],

  "bindings": [{
    "source": "my-service.dlx",
    "vhost": "/",
    "destination": "my-service.dlq",
    "destination_type": "queue",
    "routing_key": "payments.process",
    "arguments": {}
  }]
}
```

**2. Set `defaultDlqAddress` on the broker options** (used by the DLQ admin UI as a pre-fill):

```ts
AmqpModule.forRoot({
  url: 'amqp://localhost:5672',
  username: 'guest', password: 'guest',
  defaultDlqAddress: 'my-service.dlq',
});
```

**3. Enable the policy on the decorator:**

```ts
@Consume('payments.process', { maxDelivery: 5, dlq: true })
onPayment(body: Payment): Observable<Result> {
  return this.svc.process(body);
}
```

Run-time behaviour: handler throws → `modified(delivery_failed:true)` × 4 retries → on the 5th failure → `reject()` → broker routes to `my-service.dlx` with routing key `payments.process` → `my-service.dlq`.

### `retryPolicy` — delayed retries (in 0.3.x)

The decorator accepts a `retryPolicy` option that defines the timing between retries. **In 0.2.x only `'immediate'` is functional** — `fixed` / `exponential` shapes are accepted by the type system for forward-compatibility (runtime falls back to immediate with a boot warning). Client-side scheduled republish is planned for 0.3.x.

```ts
type RetryPolicy =
  | 'immediate'
  | { kind: 'fixed';       delayMs: number }
  | { kind: 'exponential'; initialMs: number; multiplier: number; maxMs: number };
```

📚 Full details: [doc site → Retry & DLQ](https://softwarity.github.io/nestjs-amqp/#/retry-and-dlq)

---

# Raw bodies — text, XML, bytes

JSON is the default: the [codec](#serialization--deserialization--per-broker) writes it, and parses it back. To put a string or bytes on the wire **as they are** — an XML document, a CSV line, an image — pick a body `format`:

| `format` | On the wire | The handler gets |
|---|---|---|
| `'json'` (default) | the codec's JSON, in an AMQP string | the decoded value |
| `'text'` | the string, as an AMQP string (`amqp-value`, a JMS `TextMessage`) | the string, untouched — from an AMQP string, or from `data` sections read as UTF-8 |
| `'binary'` | one `data` section (a JMS `BytesMessage`), from a `Buffer`, a `Uint8Array`, an `ArrayBuffer` or a string (UTF-8) | a `Buffer` — from `data` sections (joined), AMQP binary, or an AMQP string |

Text **in a `data` section** — what most non-JMS clients send, and what a broker reads as XML or JSON by its content type — is `'binary'` with a `contentType`.

### Sending — per message, or per destination

```ts
// Per message.
this.orders.emit(xml, { format: 'text', contentType: 'application/xml' });
this.images.emit(png, { format: 'binary', contentType: 'image/png' });

// Per destination: every publish through the handle — a call can still override.
@AmqpQueue('invoices', { format: 'text', contentType: 'application/xml' })
private readonly invoices!: AmqpQueue<string>;

this.amqp.topic<Buffer>('images', { format: 'binary' });   // AmqpDestinations
```

`contentType` is a shorthand for `properties.content_type` (which wins when both are set). `emit()`, `emitConfirmed()` and `send()` all take `format` and `contentType`. A payload that does not fit its format — an object sent as `'text'` — is a programming error: `emit()` throws, `emitConfirmed()` and `send()` error their Observable.

### Receiving — per consumer, or per parameter

```ts
@Consume('invoices', { format: 'text' })
onInvoice(xml: string, @AmqpProperty('content_type') contentType?: string): void { … }

@Subscribe('images')
onImage(@AmqpBody('binary') png: Buffer): void { … }   // overrides the consumer's format
```

A body that cannot be read the way the handler asked — `'text'` asked of an AMQP map — fails the message: the consumer's error policy settles it, as for a handler that throws.

The default JSON format also reads **JSON in `data` sections** — how Go, .NET or Python clients usually send it. Until 1.4 such a body reached the handler as rhea's section object.

# External subscribers — durable subscriptions, selectors, filters, TLS

What a service needs when it subscribes to a broker it does not own. Each item below runs in the integration suite against every broker that can do it — see the [support matrix](#broker-support).

### Durable subscription — `@Subscribe(address, { durable })`

```ts
@Subscribe('orders.events', { durable: 'billing.orders' })
onOrderEvent(event: OrderEvent): void { … }
```

The broker keeps the subscription — and keeps queueing for it — while the subscriber is away, and hands the backlog over when it comes back. Without `durable`, a subscription lives as long as its link.

- **Shared** between the instances of a service: each message is processed once per service, not once per instance. On the wire, the AMQP JMS mapping's shared durable subscription: link name = the subscription name, source `durable`, `expiry-policy: never`, capabilities `topic` + `shared`.
- **Identity** = the connection's container id (the broker `name`, `'default'` in the single-broker form) + the subscription name. Make the name unique per service.
- **Shutdown detaches**, it does not close: the subscription survives a restart. Removing it is a broker-side operation (delete its queue).
- **Brokers**: Artemis (multicast address) and Qpid Broker-J (fanout exchange). RabbitMQ streams do not track a subscriber's position over AMQP 1.0, so `durable` cannot hold anything there (the library warns at attach): give the subscriber a queue of its own, bound to an exchange, and consume it with `@Consume`.

### Selector — `@Subscribe(address, { selector })` / `@Consume(address, { selector })`

```ts
@Subscribe('orders.events', { selector: "region = 'eu' AND amount > 100" })
onEuOrder(event: OrderEvent): void { … }
```

The broker hands the receiver only the messages whose **application properties** match. Write the expression in the subset JMS selectors and AMQP SQL filter expressions share — comparisons, `AND` / `OR` / `NOT`, `IN`, `LIKE`, `IS NULL`. The library sends it in the form the peer understands: `apache.org:selector-filter:string` (JMS selector) to Artemis and Qpid, `amqp:sql-filter` to RabbitMQ.

A filter the broker does not apply would hand the handler **everything**, so the library checks: a broker that attaches the link without echoing the filter back gets the consumer stopped, with an error log. RabbitMQ filters on **stream queues only** — and echoes the filter on a quorum queue while ignoring it — so there, a selector is accepted on `@Subscribe` and refused on `@Consume`.

### AMQP filters — `@Subscribe(address, { filter })` / `@Consume(address, { filter })`

Besides a selector, a consumer can ask the broker for the AMQP **filter expressions** and for **no-local**:

```ts
@Subscribe('orders', {
  filter: {
    properties: { subject: '&p:order.' },              // amqp:properties-filter (0x173)
    applicationProperties: { region: 'emea' },        // amqp:application-properties-filter (0x174)
    sql: "p.subject LIKE 'order.%' AND amount > 100", // amqp:sql-filter (0x120)
    noLocal: true,                                    // apache.org:no-local-filter:list
  },
})
onOrder(order: Order): void { … }
```

| Option | Matches |
|---|---|
| `properties` | the standard properties, by their `MessageProperties` names (`subject`, `content_type`, `message_id`, `creation_time`…): equality, `&p:` prefix, `&s:` suffix on strings. Sent under their AMQP names (`content-type`…) with the field's type |
| `applicationProperties` | application properties: equality, `&p:` / `&s:` on strings |
| `sql` | the AMQP SQL dialect — `h.` the header (`h.priority`), `p.` the properties (`p.subject`), any other name an application property |
| `noLocal` | leaves out the messages published on the consumer's own connection — an instance does not hear its own broadcasts |

**Every filter on a link applies, with the selector (AND).** Typos are caught when the class is declared — an unknown property, a value of the wrong type, an empty map.

**The library checks what the broker applies.** The broker's attach echoes the filters it applies; one left out is one it ignores, and the consumer is stopped with an `AmqpFilterError` (`reason: 'not-applied'`, `filters` naming the missing ones) instead of receiving everything. A filter the broker refuses — `amqp:invalid-field`, a syntax error — stops it the same way (`reason: 'refused'`), with the broker's description:

```
ERROR [BrokerConnection:default] the broker refused the filter sql-filter on 'orders': amqp:invalid-field - invalid SQL filter: invalid selector at 8: expected a value
```

When it attaches, the consumer logs what the broker says it applies: `receiver 'orders' attached, filters applied by the broker: jms-selector, properties-filter`.

Body selectors work through `selector` where the broker has them — Kalahari reads JSON and XML bodies (`JSONPATH '$.items[?@.price > 100]'`, `XPATH '/order/item[@price > 100]'`); send XML as `'text'`, or as `'binary'` with an XML `contentType`.

Who implements what: [support matrix](#broker-support).

### TLS — `tls`

```ts
AmqpModule.forRoot({
  url: 'amqps://broker.example.com',          // amqps:// → TLS, port 5671 by default
  username: 'svc', password: process.env.AMQP_PASSWORD,
  tls: { ca: readFileSync('/etc/amqp/ca.crt') },
});
```

| Option | |
|---|---|
| `tls.ca` | CA certificate(s) the broker's certificate must chain to. Omitted: Node's root CAs. |
| `tls.cert` / `tls.key` / `tls.passphrase` | Client certificate (PEM), presented when the broker asks for one. |
| `tls.servername` | Name checked against the broker certificate, when it differs from the URL host. |
| `tls.rejectUnauthorized` | Default `true`. `false` accepts any certificate — local experiments only. |

Handed as-is to Node's `tls.connect()`. Setting `tls` on an `amqp://` URL throws at boot: it would be ignored.

### Client-certificate authentication — `saslMechanism: 'EXTERNAL'`

```ts
AmqpModule.forRoot({
  url: 'amqps://broker.example.com',
  saslMechanism: 'EXTERNAL',
  tls: { ca, cert: readFileSync('svc.crt'), key: readFileSync('svc.key') },
});
```

The certificate is the credential; the broker maps its subject to a user. Requires `amqps://`, `tls.cert` + `tls.key`, and **no** username / password (option or URL) — each refused at boot otherwise, so the identity can only ever be the certificate's. Default mechanism: `'PLAIN'` when a username is given, none otherwise.

### Large messages

Nothing to configure: a multi-megabyte body is split into frames on the way out and reassembled on the way in (a 4 MiB round-trip runs on every broker in the suite). The broker's own limits apply — RabbitMQ's `max_message_size` (16 MiB by default), Artemis stores anything above `amqpMinLargeMessageSize` (100 KiB) as a large message on disk.

📚 Full details: [doc site → Broker topology](https://softwarity.github.io/nestjs-amqp/#/broker-topology) · [Consumers](https://softwarity.github.io/nestjs-amqp/#/consumers) · [Configuration](https://softwarity.github.io/nestjs-amqp/#/configuration)

---

# Multi-broker

Pass an array to `forRoot` and pass the broker name on each decorator. Each broker is independent — its own connection, reply stream, DLQ, body codec, enabled flag.

```ts
AmqpModule.forRoot([
  {
    name: 'primary',
    url: 'amqp://broker-a:5672',
    username: 'svc', password: '...',
    replyStreamAddress: 'my-svc.replies',
    defaultDlqAddress: 'my-svc.dlq',
  },
  {
    name: 'analytics',
    url: 'amqp://broker-b:5672',
    username: 'svc', password: '...',
    enabled: false,                       // per-broker kill switch
    // No reply stream / DLQ — analytics is emit-only.
  },
]);

@Injectable()
export class MixedService {
  @AmqpQueue('orders.create', 'primary')        private orders!: AmqpQueue<OrderBody>;
  @AmqpTopic('metrics.collected', 'analytics')  private metrics!: AmqpTopic<Metric>;
}

@Injectable()
export class MixedListener {
  @Consume('orders.create', 'primary', { dlq: true })
  onOrder(o: OrderBody): void { ... }

  @Subscribe('events.tick', 'analytics')
  onTick(e: TickEvent): void { ... }
}
```

The 2nd argument on `@Consume` / `@Subscribe` is detected at runtime — string = broker name, object = options. The forms `(addr)`, `(addr, options)`, `(addr, brokerName)`, `(addr, brokerName, options)` are all valid.

Forgetting the broker name in a multi-broker setup throws clearly at boot.

📚 Full details: [doc site → Multi-broker](https://softwarity.github.io/nestjs-amqp/#/multi-broker)

---

## Quick reference

### Decorators

```ts
@AmqpQueue(address, brokerName?, options?)   // Property → AmqpQueue<T> (emit + emitConfirmed + send)
@AmqpTopic(address, brokerName?, options?)   // Property → AmqpTopic<T> (emit + emitConfirmed)
                                             //   options: { format, contentType } — body defaults

@Consume(address, brokerName?, options?)     // Method, work-queue consumer
                                             //   { maxDelivery, dlq, retryPolicy, maxWindow, selector, filter, format }
@Subscribe(address, brokerName?, options?)   // Method, broadcast subscriber
                                             //   { maxWindow, selector, filter, format, durable }
```

`brokerName` is optional when a single broker is configured. With several brokers, omitting it throws at boot.

### Parameter decorators

```ts
@AmqpBody(format?)         // T — decoded body (also: a single un-annotated param is implicit @AmqpBody());
                           //   'text' → string, 'binary' → Buffer, as they arrived
@AmqpAddress()             // string — the @Subscribe address
@AmqpDeliveryCount()       // number — 1-based attempt count
@AmqpHeader()              // MessageHeader — durable, priority, ttl, delivery_count
@AmqpProperties()          // MessageProperties — full standard properties
@AmqpProperty(name)        // one field of message.properties
@AmqpAppProperties()       // Record<string, unknown> — full application_properties
@AmqpAppProperty(name)     // one field of application_properties
@AmqpSettler()             // AmqpSettler — manual accept/release/reject
@AmqpContext()             // AmqpContext — full envelope + settle helpers
```

### Runtime resolution — `AmqpDestinations`

Inject `AmqpDestinations` to resolve a publish handle dynamically (tenant-scoped queues, dispatchers):

```ts
@Injectable()
export class DynamicPublisher {
  constructor(private readonly amqp: AmqpDestinations) {}

  publish(tenantId: string, body: OrderBody): void {
    this.amqp.queue<OrderBody>(`orders.${tenantId}`).emit(body);
  }
}
```

### DLQ browser — `DlqAdminModule` (opt-in)

```ts
@Module({
  imports: [
    AmqpModule.forRoot({ url: '...', /* ... */ }),
    DlqAdminModule,   // adds /admin/dlq/... routes
  ],
})
export class AppModule {}
```

Routes (single-broker shortcut):

```
POST /admin/dlq/sessions                            { dlqAddress, pageSize? }
GET  /admin/dlq/sessions/:token
POST /admin/dlq/sessions/:token/next-page
POST /admin/dlq/sessions/:token/messages/:idx/replay
POST /admin/dlq/sessions/:token/messages/:idx/drop
POST /admin/dlq/sessions/:token/close
```

Multi-broker variant: `POST /admin/dlq/:broker/sessions { ... }` to scope the open-session to a specific broker. Other routes work off the session token (the session knows its broker).

**⚠️ Auth not included.** The controller is unguarded — wrap with your own `Guard`, or sub-class and redeclare with your decorators. `openedBy` is read from `req.user.username ?? req.user.id ?? 'anonymous'`.

### Serialization / Deserialization — per broker

```ts
AmqpModule.forRoot([
  { name: 'primary',   url: '...', /* default JSON codec */ },
  { name: 'analytics', url: '...', bodyCodec: new MsgpackCodec() },
]);
```

Default `JsonBodyCodec`:
- UTF-8 JSON
- Round-trips `Date` via `{ "$date": "<ISO>" }`
- Encodes ObjectId-like values as `{ "$oid": "<hex>" }`; **decode auto-detects mongoose / bson and returns a real ObjectId instance** if installed, else the marker object

### Errors

| Class | Where it surfaces |
|---|---|
| `AmqpConnectionError` | Connection-level issues, `send()` when AMQP is disabled, when no reply stream is configured, or when the broker refused the configured reply stream (missing queue, permission denied) |
| `AmqpFilterError` | A consumer stopped because the broker does not apply its `selector` / `filter`: `reason` `'not-applied'` (left out of the attach), `'refused'` (`amqp:invalid-field`, with `condition` / `description`) or `'unsupported'` (a filter on a RabbitMQ queue that is not a stream). Extends `AmqpConnectionError`. Logged at error level; the consumer receives nothing |
| `AmqpTimeoutError` | `send()` Observable when no reply arrives in time. Carries `address`, `correlationId`, `timeoutMs` |
| `AmqpPublishError` | `emitConfirmed()` Observable when the broker didn't take the message. Carries `address`, `outcome` (`released` / `rejected` / `modified` / `unsent` / `disconnected` / `timeout`), `reason`, and the AMQP `condition` / `description` when the broker reported one |
| `AmqpHandlerError` | Reserved for future use |
| `AmqpError` | Abstract base — `if (err instanceof AmqpError) …` |

# Broker support

Every broker below runs in the integration suite — the matrix says what is **verified**, not what ought to work. ✅ verified · ⚠️ works with a caveat · ❌ not usable · — not verified.

RabbitMQ, Artemis and Qpid run on each push. Kalahari runs in Kalahari's own CI, against this repository's `main`: the 21 Artemis scenarios (`artemis.spec.ts`, its URLs pointed at Kalahari, with `AMQP_ARTEMIS_APPLIES_FILTERS=1`) plus the 10 of `kalahari.spec.ts`. Locally, both run as soon as a Kalahari image is supplied (see `integration/README.md`).

| | RabbitMQ 4.x | Apache Artemis | Qpid Broker-J | Kalahari |
|---|---|---|---|---|
| **Integration suite** | 21 / 21 scenarios | 21 / 21 | 21 / 21 | 31 / 31 (the Artemis 21 + its own 10) |
| `emit()` + `@Consume` | ✅ | ✅ | ✅ | ✅ |
| [`emitConfirmed()`](#confirmed-publish--emitconfirmed) | ✅ | ✅ | ✅ | ✅ |
| [`send()` request / reply](#request--reply--opt-in) | ✅ stream reply queue | ✅ multicast reply address | ✅ fanout reply exchange | ✅ multicast reply address |
| `@Subscribe` fan-out | ✅ stream queue, offset `next` | ✅ multicast address | ✅ fanout exchange | ✅ multicast address |
| [Durable subscription](#durable-subscription--subscribeaddress--durable-) | ⚠️ a queue per subscriber + `@Consume` | ✅ multicast address | ✅ fanout exchange | ✅ multicast address |
| [Selector](#selector--subscribeaddress--selector---consumeaddress--selector-) | ⚠️ `@Subscribe` only (stream, SQL filter) | ✅ JMS selector | ✅ JMS selector | ✅ JMS selector, with `JSONPATH` / `XPATH` on the body |
| [Raw bodies](#raw-bodies--text-xml-bytes) (XML as text, in a data section, bytes) | ✅ | ✅ | ✅ | ✅ |
| [AMQP filters](#amqp-filters--subscribeaddress--filter-): properties, application properties, SQL | ⚠️ stream only; not an SQL filter and property filters on one link | ❌ not applied → consumer stopped | ❌ not applied → consumer stopped | ✅ all, with a selector |
| [No-local](#amqp-filters--subscribeaddress--filter-) | ❌ not applied → consumer stopped | ⚠️ "local" = same container id | ✅ | ✅ |
| Refused filter (`amqp:invalid-field`) surfaced | — | — | — | ✅ |
| [Large message (4 MiB)](#large-messages) | ✅ | ✅ | ✅ |✅ |
| [TLS (`amqps://`)](#tls--tls) | ✅ | ✅ | ✅ |✅ |
| [SASL EXTERNAL](#client-certificate-authentication--saslmechanism-external) | ✅ | ✅ | ✅ |✅ |
| [Retry (`maxDelivery`)](#retry--dlq--opt-in) | ✅ | ✅ | ✅ |✅ |
| [DLQ (`dlq: true`)](#retry--dlq--opt-in) | ✅ via DLX | ✅ via `dead-letter-address` | ⚠️ needs `maximumDeliveryAttempts` | ✅ via `dead_letter_address` |
| Missing destination | link attach fails → `unsent` | link attach fails → `unsent` (auto-creation off) | link attach fails → `unsent` | link attach fails → `unsent` (auto-creation off) |
| Address scheme | `/queues/<name>` added automatically | bare names | bare names | bare names |
| [Topology manifest](https://softwarity.github.io/nestjs-amqp/#/broker-topology) | `definitions.json` | `broker.xml`, `broker.properties` | `config.json` | `kalahari.toml` |
| [Kubernetes operator — broker / cluster](https://softwarity.github.io/nestjs-amqp/#/broker-topology) | Cluster Operator: `RabbitmqCluster` | ArtemisCloud: `ActiveMQArtemis` (`BrokerCluster` on its main branch) | no operator | Kalahari operator: `KalahariCluster`, one node or a Raft cluster |
| [Kubernetes operator — topology](https://softwarity.github.io/nestjs-amqp/#/broker-topology) | Messaging Topology Operator: `Queue`, `Exchange`, `Binding` per service, in the manifest | the manifest's `broker.properties` lines in the broker resource's `spec.brokerProperties`, broker-wide | no operator | Kalahari operator: `KalahariAddress`, `KalahariUser`, `KalahariPermission` per service, in the manifest |

Scenario count per broker: the 10 core ones, retry exhausted at exactly `maxDelivery` (4b), the external-subscriber set — `send()` across two instances, durable subscription, selector, large message, TLS, SASL EXTERNAL and an untrusted certificate refused — then raw bodies (17), the AMQP filters (18, RabbitMQ and Kalahari), no-local (19, Artemis, Qpid and Kalahari) and a filter the broker does not apply or refuses (20). Kalahari runs all of the Artemis ones — test 20 then checks that the filter *is* applied — and its own spec adds the AMQP filters (18), body selectors (`JSONPATH`, `XPATH`) and a refused filter.

### Reading the caveats

- **Broadcast destinations.** `send()` and `@Subscribe` assume a destination where every instance sees every message and keeps its own: a RabbitMQ stream, an Artemis **multicast** address, a Qpid **fanout exchange** (a receiver attaching to an exchange gets a queue of its own). Declare the reply address that way too. On a plain queue, messages are competing-consumed: a second instance can swallow a reply meant for the first — which then times out — and only one subscriber gets each broadcast.
- **Durable subscriptions on RabbitMQ.** A stream does not track a subscriber's position over AMQP 1.0, so `durable` cannot hold what was published while the subscriber was away (the library warns at attach). The RabbitMQ way is a queue per subscriber bound to an exchange, consumed with `@Consume` — that is what the RabbitMQ scenario verifies.
- **Selectors and filters on RabbitMQ.** RabbitMQ filters on stream queues only, with the AMQP filter expressions (a selector goes as its SQL filter). On a quorum queue it echoes a filter back and then ignores it, so the library refuses a selector or a content filter on `@Consume` there rather than hand the handler every message. On one link it does not take an SQL filter — or a selector — beside property filters: it leaves the SQL one out of its attach, and the library stops the consumer. Artemis and Qpid apply JMS selectors on any receiver, and do not implement the AMQP filter expressions.
- **No-local on Artemis** leaves out the messages of every connection with the consumer's **container id** — the broker `name`, which all the instances of a service share — not only those of its own connection. Kalahari goes by the connection.
- **DLQ on Qpid.** Qpid answers a `rejected` outcome by redelivering the message, not by routing it to the alternate binding. Set the queue's `maximumDeliveryAttempts` to the consumer's `maxDelivery`: the library rejects on the last attempt and Qpid's own limit, reached on that same delivery, dead-letters it.
- **Missing destination on Artemis** is a policy choice. The image's default configuration has `auto-create-queues = true`: a publish to an address that doesn't exist *creates* it and comes back `accepted`. With auto-creation off — as in the integration suite — the attach fails with `amqp:not-found`, like RabbitMQ and Qpid. Kalahari behaves the same way: `auto_create_addresses` and `auto_create_queues` default to `true`, and an `[[address_settings]]` block with `match = "#"` turns them off ([topology](https://softwarity.github.io/nestjs-amqp/#/broker-topology)). In every case, a confirmation means *the broker took the message*, never *a consumer is listening*.
- **Artemis' and Kalahari's own attempt limit.** Keep `max-delivery-attempts` (Kalahari: `max_delivery_attempts`) above the consumer's `maxDelivery`, so that the library's retry policy decides and `dlq: true` is what dead-letters.

Each broker runs its own configuration in `integration/` — `definitions.json` for RabbitMQ, `broker.properties` for Artemis (applied on top of the image's generated `broker.xml`), `config.json` + `default.json` for Qpid — all readable as working examples.

---

## Known limitations

- **In-flight `send()` across reconnects** — if a reconnect happens between sending and receiving the reply, the reply is lost (we re-subscribe with `streamOffset: 'next'`). The pending call times out.
- **`topic.send()` (scatter-gather RPC)** — not supported. Build aggregation in user code on top of `emit()` if needed.
- **`@Subscribe` replay** — hardcoded to `streamOffset: 'next'`. PR welcome for a dedicated `@SubscribeStream` exposing the option.
- **Delayed retry (`retryPolicy`)** — only `'immediate'` is functional in 0.2.x. `fixed` / `exponential` shapes accepted by the type system; runtime falls back to immediate with a boot warning.
- **Per-broker gaps** — `send()` / `@Subscribe` need a broadcast destination to work across several instances, durable subscriptions need a broker that tracks them (not RabbitMQ streams), and Qpid dead-letters through its own `maximumDeliveryAttempts`. See the [broker support matrix](#broker-support).

## License

Apache-2.0 © François ACHACHE

## Contributing

PRs welcome. Run `npm test && npm run lint && npm run build` before submitting.
