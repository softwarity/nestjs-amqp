import { Test, type TestingModule } from '@nestjs/testing';
import { firstValueFrom } from 'rxjs';
import { AmqpDestinations, AmqpModule, AmqpPublishError } from '../../src';
import { TestHandlersModule } from '../fixtures/test-handlers';
import { config, counters, received, resetTestState } from '../fixtures/test-state';
import { waitForAllBrokersReady } from '../fixtures/wait-ready';
import { enableTracing } from '../fixtures/otel-probe';
import { collectNext } from '../fixtures/collect';
import { RabbitDurableQueueModule, TlsHandlersModule } from '../fixtures/external-handlers';
import {
  durableSubscriptionSurvivesAbsence,
  largeMessageRoundTrip,
  requestReplyAcrossInstances,
  roundTripOver,
  selectorFiltersOnApplicationProperties,
  untrustedCertificateIsRefused,
} from '../fixtures/external-scenarios';
import { testPki } from '../fixtures/tls';
import {
  amqpFiltersSelectMessages,
  filterNotAppliedStopsConsumer,
  filterSubscribersModule,
  RawHandlersModule,
  rawBodiesRoundTrip,
} from '../fixtures/raw-and-filters';

const RABBIT_URL = process.env.AMQP_RABBITMQ_URL ?? 'amqp://guest:guest@localhost:5674';
/** One TLS listener for both: PLAIN without a client certificate, EXTERNAL with one. */
const RABBIT_TLS_URL = process.env.AMQP_RABBITMQ_TLS_URL ?? 'amqps://guest:guest@localhost:5684';
const RABBIT_EXTERNAL_URL = process.env.AMQP_RABBITMQ_EXTERNAL_URL ?? 'amqps://localhost:5684';
/** The filter subscribers RabbitMQ can serve: it has no JMS selector, so no
 *  JSONPATH / XPATH — Kalahari's spec covers those — and it does not take an
 *  SQL filter and property filters on one link (scenario 20). */
const RABBIT_FILTERS = ['properties', 'applicationProperties', 'sql'];

describe('RabbitMQ — single broker scenarios', () => {
  let mod: TestingModule;
  let amqp: AmqpDestinations;

  beforeAll(async () => {
    mod = await Test.createTestingModule({
      imports: [
        AmqpModule.forRoot({
          url: RABBIT_URL,
          replyStreamAddress: 'integ.replies',
          defaultDlqAddress: 'integ.dlq-holding',
        }),
        TestHandlersModule,
        RawHandlersModule,
        filterSubscribersModule('integ.filters', RABBIT_FILTERS),
      ],
    }).compile();
    await mod.init();
    await waitForAllBrokersReady(mod);
    amqp = mod.get(AmqpDestinations);
  });

  afterAll(async () => {
    await mod?.close();
  });

  beforeEach(() => {
    resetTestState();
  });

  it('1. emit + @Consume round-trip', async () => {
    const next = firstValueFrom(received.simple);
    expect(amqp.queue('integ.simple').emit({ hello: 'world' })).toBe(true);
    expect(await next).toEqual({ hello: 'world' });
  });

  it('2. send + return value (request/reply)', async () => {
    const queue = amqp.queue<{ value: number }>('integ.request-reply');
    const reply = await firstValueFrom(queue.send<{ doubled: number }>({ value: 21 }));
    expect(reply).toEqual({ doubled: 42 });
  });

  it('3. @Subscribe fan-out — every subscriber gets every message (stream queue)', async () => {
    // Two subscribers on one stream: each reads the log on its own, so both
    // get the message.
    const a = firstValueFrom(received.topic);
    const b = firstValueFrom(received.topicB);
    expect(amqp.topic('integ.broadcast').emit({ tick: 1 })).toBe(true);
    expect(await a).toEqual({ tick: 1 });
    expect(await b).toEqual({ tick: 1 });
  });

  it('4. retry on throw — handler is invoked again until it succeeds', async () => {
    // The handler throws on its first 2 invocations and accepts on the 3rd.
    // We assert on the BEHAVIOUR (3 invocations carrying the right body) rather
    // than on the broker's `delivery_count` field, which isn't uniformly
    // incremented on `modified(delivery_failed:true)` across brokers.
    const attempts = collectNext(received.retry, 3, 20_000);
    amqp.queue('integ.retry').emit({ flow: 'retry' });
    const seen = await attempts;
    expect(seen).toHaveLength(3);
    expect(seen.every((s) => (s.body as { flow: string }).flow === 'retry')).toBe(true);
    // The invocation counter we own (vs the broker-tracked delivery_count)
    // gives us a stable, monotonic [1, 2, 3] across all brokers.
    expect(seen.map((s) => s.attempt)).toEqual([1, 2, 3]);
  });

  it('4b. retry exhausted — maxDelivery stops redelivery at exactly N attempts', async () => {
    // The handler never succeeds. With maxDelivery 10 and no DLQ, the library
    // must accept (drop) the message on the 10th attempt — counted from the
    // broker's delivery-count — well before the broker's own limit (x-delivery-limit 20, or forever on a broker without one).
    config.retrySucceedsAt = Number.POSITIVE_INFINITY;
    const attempts = collectNext(received.retry, 10, 20_000);
    amqp.queue('integ.retry').emit({ flow: 'exhausted' });
    expect((await attempts).map((s) => s.attempt)).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    await new Promise((r) => setTimeout(r, 1_500));
    expect(counters.retry).toBe(10);
  });

  it('5. DLQ on permanent failure — message lands in the broker DLQ', async () => {
    // Handler throws on every invocation; the lib's retry policy eventually
    // calls reject() and RabbitMQ routes via integ.dlx → integ.dlq-holding,
    // which the DlqHoldingObserver consumes. We assert the BODY identifies
    // this scenario's message so a leaked message from a previous test
    // wouldn't pass silently.
    const seen = collectNext(received.dlqHolding, 1, 30_000);
    amqp.queue('integ.dlq-test').emit({ doomed: true });
    const [body] = await seen;
    expect(body).toEqual({ doomed: true });
    // Exactly maxDelivery attempts: the library's reject() on the 3rd routed
    // it, not the queue's x-delivery-limit (20) running out.
    expect(counters.dlq).toBe(3);
  });

  it('6. body codec — Date round-trip', async () => {
    const sent = { when: new Date('2026-05-28T12:34:56.000Z'), label: 'now' };
    const next = firstValueFrom(received.codec);
    amqp.queue('integ.codec').emit(sent);
    const got = (await next) as typeof sent;
    expect(got.when).toBeInstanceOf(Date);
    expect(got.when.toISOString()).toBe(sent.when.toISOString());
    expect(got.label).toBe('now');
  });

  it('7. AmqpDestinations runtime lookup', async () => {
    const next = firstValueFrom(received.locator);
    expect(amqp.queue('integ.simple-locator').emit({ via: 'locator' })).toBe(true);
    expect(await next).toEqual({ via: 'locator' });
  });

  it('8. emitConfirmed — the broker accepts and the consumer gets the message', async () => {
    const next = firstValueFrom(received.simple);
    await expect(firstValueFrom(amqp.queue('integ.simple').emitConfirmed({ confirmed: true }))).resolves.toBeUndefined();
    expect(await next).toEqual({ confirmed: true });
  });

  it('9. trace context crosses the broker — publisher span to consumer span', async () => {
    // The library is natively instrumented: with an SDK registered, the W3C
    // context rides in application_properties, so the consumer's work belongs
    // to the trace that published it. Without an SDK, nothing is added at all
    // (covered by the unit specs).
    const probe = enableTracing();
    try {
      const next = firstValueFrom(received.trace);
      probe.run(() => amqp.queue('integ.trace').emit({ traced: true }));
      const got = await next;

      expect(got.body).toEqual({ traced: true });
      expect(String(got.applicationProperties.traceparent)).toContain(probe.traceId);
      expect(probe.spanNames()).toContain('send integ.trace');

      // The same round trip, seen as metrics: both sides counted, and
      // messaging.system derived from the peer that actually answered.
      const points = await probe.metricPoints();
      const sent = points.find((p) => p.metric === 'messaging.client.sent.messages');
      const consumed = points.find((p) => p.metric === 'messaging.client.consumed.messages');
      expect(sent?.attributes).toMatchObject({
        'messaging.system': 'rabbitmq',
        'messaging.destination.name': 'integ.trace',
        'messaging.operation.name': 'send',
      });
      expect(consumed?.attributes).toMatchObject({
        'messaging.system': 'rabbitmq',
        'messaging.destination.name': 'integ.trace',
        'messaging.operation.name': 'process',
      });
    } finally {
      probe.disable();
    }
  });

  it('11. send() across two instances — every reply reaches the instance that asked (stream reply queue)', async () => {
    await requestReplyAcrossInstances(amqp, { url: RABBIT_URL, replyStreamAddress: 'integ.replies' });
  });

  it('12. durable subscription, the RabbitMQ way — a queue of its own, bound to a fanout exchange', async () => {
    // A stream does not track a subscriber's position over AMQP 1.0, so the
    // `durable` option has nothing to hold on to here (the library warns).
    // What does hold what was published while the subscriber was away is a
    // queue: integ.durable-topic.billing, bound to the integ.durable-topic
    // exchange, consumed with @Consume.
    await durableSubscriptionSurvivesAbsence({ url: RABBIT_URL }, RabbitDurableQueueModule, (body) =>
      amqp.topic('/exchanges/integ.durable-topic').emitConfirmed(body),
    );
  });

  it('13. selector — the subscriber only gets the messages its application properties match (SQL filter on a stream)', async () => {
    await selectorFiltersOnApplicationProperties(amqp);
  });

  it('14. large message — 4 MiB round-trip, intact', async () => {
    await largeMessageRoundTrip(amqp);
  });

  it('15. TLS — amqps:// with the test CA, SASL PLAIN', async () => {
    await roundTripOver({ url: RABBIT_TLS_URL, tls: { ca: testPki().ca } }, [TlsHandlersModule]);
  });

  it('16. SASL EXTERNAL — the client certificate is the identity', async () => {
    const { ca, cert, key } = testPki();
    await roundTripOver({ url: RABBIT_EXTERNAL_URL, saslMechanism: 'EXTERNAL', tls: { ca, cert, key } }, [
      TlsHandlersModule,
    ]);
  });

  it('16b. SASL EXTERNAL — a certificate the test CA did not sign gets no connection', async () => {
    const { ca, rogueCert, rogueKey } = testPki();
    await untrustedCertificateIsRefused({
      url: RABBIT_EXTERNAL_URL,
      saslMechanism: 'EXTERNAL',
      tls: { ca, cert: rogueCert, key: rogueKey },
    });
  });

  it('17. raw bodies — XML as an AMQP string and in a data section, bytes, JSON in a data section', async () => {
    await rawBodiesRoundTrip(amqp);
  });

  it('18. AMQP filters on a stream — properties, application properties, SQL, a selector with filters', async () => {
    // RabbitMQ 4.x evaluates the AMQP filter expressions on stream queues,
    // and has no JMS selector (so no JSONPATH / XPATH): Kalahari's spec
    // covers those. A filter outside a stream is refused by the library.
    await amqpFiltersSelectMessages(amqp, 'integ.filters', RABBIT_FILTERS);
  });

  it('20. a filter the broker does not apply stops the consumer — an SQL filter beside property filters, no-local', async () => {
    // Measured on 4.x: RabbitMQ attaches the link with the property filters
    // and without the SQL one (the selector, sent as amqp:sql-filter). The
    // echo check is what keeps such a consumer from getting more than it
    // asked for.
    await filterNotAppliedStopsConsumer(
      { url: RABBIT_URL },
      'integ.filters',
      { creditWindow: 1, streamOffset: 'next', selector: "region = 'emea'", filter: { applicationProperties: { kind: 'order' } } },
      { reason: 'not-applied', filters: ['sql-filter'] },
    );
    // No no-local on RabbitMQ: left out of the attach the same way.
    await filterNotAppliedStopsConsumer(
      { url: RABBIT_URL },
      'integ.filters',
      { creditWindow: 1, streamOffset: 'next', filter: { noLocal: true } },
      { reason: 'not-applied', filters: ['no-local'] },
    );
  });

  // Kept last, and it must stay last — after 11 to 16 too: RabbitMQ answers a
  // bad attach by failing the whole session, which takes the consumer
  // receivers on it down with the sender. Anything after this test would see
  // no deliveries.
  // (That collateral damage is a library robustness issue, tracked separately.)
  it('10. emitConfirmed — an address nothing is bound to surfaces an error', async () => {
    const err: unknown = await firstValueFrom(
      amqp.queue('integ.nowhere-at-all').emitConfirmed({ lost: true }, { timeoutMs: 10_000 }),
    ).catch((e: unknown) => e);

    expect(err).toBeInstanceOf(AmqpPublishError);
    // RabbitMQ 4.x refuses the link attach on an unknown queue ('unsent');
    // a broker that accepts the attach and drops the message answers
    // 'released'. Either way the caller is told, which is the whole point.
    expect(['unsent', 'released']).toContain((err as AmqpPublishError).outcome);
    // And once the broker has refused the link, emit() stops pretending: it
    // returns false rather than opening a fresh session — a channel — for
    // every publish to an address that will keep being refused.
    expect(amqp.queue('integ.nowhere-at-all').emit({ lost: true })).toBe(false);
  });
});
