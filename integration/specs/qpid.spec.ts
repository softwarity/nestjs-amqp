import { Test, type TestingModule } from '@nestjs/testing';
import { firstValueFrom } from 'rxjs';
import { AmqpDestinations, AmqpModule, AmqpPublishError } from '../../src';
import { TestHandlersModule } from '../fixtures/test-handlers';
import { config, counters, received, resetTestState } from '../fixtures/test-state';
import { waitForAllBrokersReady } from '../fixtures/wait-ready';
import { enableTracing } from '../fixtures/otel-probe';
import { collectNext } from '../fixtures/collect';
import { DurableSubscriberModule, TlsHandlersModule } from '../fixtures/external-handlers';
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
  filterNotAppliedStopsConsumer,
  noLocalLeavesOutOwnMessages,
  RawHandlersModule,
  rawBodiesRoundTrip,
} from '../fixtures/raw-and-filters';

const QPID_URL = process.env.AMQP_QPID_URL ?? 'amqp://admin:admin@localhost:5676';
/** TLS port, SASL PLAIN. */
const QPID_TLS_URL = process.env.AMQP_QPID_TLS_URL ?? 'amqps://admin:admin@localhost:5686';
/** TLS port demanding a client certificate, External authentication provider. */
const QPID_EXTERNAL_URL = process.env.AMQP_QPID_EXTERNAL_URL ?? 'amqps://localhost:5696';

/**
 * Qpid Broker-J runs with the topology declared up front in
 * `integration/qpid/default.json` — it auto-creates nothing. Broadcast
 * destinations (integ.broadcast, integ.replies, integ.filtered,
 * integ.durable-topic) are fanout exchanges: a receiver attaching to an
 * exchange gets a queue of its own, which is what fan-out, multi-instance
 * replies and durable subscriptions need.
 *
 * Every scenario runs. One relies on a broker setting worth knowing about:
 *   - #5 DLQ: Qpid answers a `rejected` outcome by redelivering the message,
 *     not by routing it to the queue's alternate binding. What dead-letters
 *     is the queue's own `maximumDeliveryAttempts`, set to the consumer's
 *     `maxDelivery`. See the broker support table in the README.
 */

describe('Qpid Broker-J — single broker scenarios', () => {
  let mod: TestingModule;
  let amqp: AmqpDestinations;

  beforeAll(async () => {
    mod = await Test.createTestingModule({
      imports: [
        AmqpModule.forRoot({
          url: QPID_URL,
          replyStreamAddress: 'integ.replies',
          defaultDlqAddress: 'integ.dlq-holding',
        }),
        TestHandlersModule,
        RawHandlersModule,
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

  it('3. @Subscribe fan-out — every subscriber gets every message (fanout exchange)', async () => {
    // Qpid has no stream queue, but integ.broadcast is a fanout exchange: a
    // receiver attaching to an exchange gets a queue of its own bound to it,
    // so both subscribers get the message.
    const a = firstValueFrom(received.topic);
    const b = firstValueFrom(received.topicB);
    expect(amqp.topic('integ.broadcast').emit({ tick: 1 })).toBe(true);
    expect(await a).toEqual({ tick: 1 });
    expect(await b).toEqual({ tick: 1 });
  });

  it('4. retry on throw — handler is invoked again until it succeeds', async () => {
    const attempts = collectNext(received.retry, 3, 20_000);
    amqp.queue('integ.retry').emit({ flow: 'retry' });
    const seen = await attempts;
    expect(seen).toHaveLength(3);
    expect(seen.map((s) => s.attempt)).toEqual([1, 2, 3]);
  });

  it('4b. retry exhausted — maxDelivery stops redelivery at exactly N attempts', async () => {
    // The handler never succeeds. With maxDelivery 10 and no DLQ, the library
    // must accept (drop) the message on the 10th attempt — counted from the
    // broker's delivery-count — well before the broker's own limit (none here: Qpid would redeliver forever).
    config.retrySucceedsAt = Number.POSITIVE_INFINITY;
    const attempts = collectNext(received.retry, 10, 20_000);
    amqp.queue('integ.retry').emit({ flow: 'exhausted' });
    expect((await attempts).map((s) => s.attempt)).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    await new Promise((r) => setTimeout(r, 1_500));
    expect(counters.retry).toBe(10);
  });

  it('5. DLQ on permanent failure — message lands on the alternate binding (maximumDeliveryAttempts)', async () => {
    // integ.dlq-test carries an `alternateBinding` to integ.dlq-holding —
    // Qpid's equivalent of a DLX — and `maximumDeliveryAttempts: 3`, equal to
    // the consumer's maxDelivery. Qpid counts delivery-count right, so the
    // library rejects on the 3rd attempt; but Qpid redelivers a rejected
    // message (measured) — it is its own attempt limit, reached on that same
    // 3rd delivery, that routes it to the alternate binding.
    const seen = collectNext(received.dlqHolding, 1, 30_000);
    amqp.queue('integ.dlq-test').emit({ doomed: true });
    const [body] = await seen;
    expect(body).toEqual({ doomed: true });
    expect(counters.dlq).toBe(3);
  });

  it('6. body codec — Date round-trip', async () => {
    const sent = { when: new Date('2026-05-28T12:34:56.000Z'), label: 'now' };
    const next = firstValueFrom(received.codec);
    amqp.queue('integ.codec').emit(sent);
    const got = (await next) as typeof sent;
    expect(got.when).toBeInstanceOf(Date);
    expect(got.when.toISOString()).toBe(sent.when.toISOString());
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
    } finally {
      probe.disable();
    }
  });

  it('10. emitConfirmed — an address that does not exist surfaces an error', async () => {
    const err: unknown = await firstValueFrom(
      amqp.queue('integ.nowhere-at-all').emitConfirmed({ lost: true }, { timeoutMs: 10_000 }),
    ).catch((e: unknown) => e);

    expect(err).toBeInstanceOf(AmqpPublishError);
    // Qpid declares nothing on its own, so the link attach fails — same
    // answer as RabbitMQ 4.x, and the opposite of Artemis with auto-create on.
    expect((err as AmqpPublishError).outcome).toBe('unsent');
    expect((err as AmqpPublishError).condition).toBe('amqp:not-found');
  });

  it('11. send() across two instances — every reply reaches the instance that asked (fanout reply exchange)', async () => {
    await requestReplyAcrossInstances(amqp, { url: QPID_URL, replyStreamAddress: 'integ.replies' });
  });

  it('12. durable subscription — what is published while the subscriber is away is delivered when it returns', async () => {
    await durableSubscriptionSurvivesAbsence({ url: QPID_URL }, DurableSubscriberModule, (body) =>
      amqp.topic('integ.durable-topic').emitConfirmed(body),
    );
  });

  it('13. selector — the subscriber only gets the messages its application properties match', async () => {
    await selectorFiltersOnApplicationProperties(amqp);
  });

  it('14. large message — 4 MiB round-trip, intact', async () => {
    await largeMessageRoundTrip(amqp);
  });

  it('15. TLS — amqps:// with the test CA, SASL PLAIN', async () => {
    await roundTripOver({ url: QPID_TLS_URL, tls: { ca: testPki().ca } }, [TlsHandlersModule]);
  });

  it('16. SASL EXTERNAL — the client certificate is the identity', async () => {
    const { ca, cert, key } = testPki();
    await roundTripOver({ url: QPID_EXTERNAL_URL, saslMechanism: 'EXTERNAL', tls: { ca, cert, key } }, [
      TlsHandlersModule,
    ]);
  });

  it('16b. SASL EXTERNAL — a certificate the test CA did not sign gets no connection', async () => {
    const { ca, rogueCert, rogueKey } = testPki();
    await untrustedCertificateIsRefused({
      url: QPID_EXTERNAL_URL,
      saslMechanism: 'EXTERNAL',
      tls: { ca, cert: rogueCert, key: rogueKey },
    });
  });

  it('17. raw bodies — XML as an AMQP string and in a data section, bytes, JSON in a data section', async () => {
    await rawBodiesRoundTrip(amqp);
  });

  it('19. no-local — an instance does not hear its own broadcasts', async () => {
    await noLocalLeavesOutOwnMessages(amqp, { url: QPID_URL });
  });

  it('20. a filter the broker does not apply stops the consumer — never fed unfiltered messages', async () => {
    // No AMQP filter expressions here: the broker attaches without echoing
    // them, which is how the library tells.
    await filterNotAppliedStopsConsumer(
      { url: QPID_URL },
      'integ.filters',
      { creditWindow: 1, filter: { applicationProperties: { region: 'emea' } } },
      { reason: 'not-applied', filters: ['application-properties-filter'] },
    );
  });
});
