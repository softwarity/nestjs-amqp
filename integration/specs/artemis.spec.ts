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
  appliedFilterFeedsOnlyMatches,
  filterNotAppliedStopsConsumer,
  noLocalLeavesOutOwnMessages,
  RawHandlersModule,
  rawBodiesRoundTrip,
} from '../fixtures/raw-and-filters';

const ARTEMIS_URL = process.env.AMQP_ARTEMIS_URL ?? 'amqp://artemis:artemis@localhost:5675';
/** TLS acceptor, SASL PLAIN. */
const ARTEMIS_TLS_URL = process.env.AMQP_ARTEMIS_TLS_URL ?? 'amqps://artemis:artemis@localhost:5685';
/** TLS acceptor demanding a client certificate, SASL EXTERNAL only. */
const ARTEMIS_EXTERNAL_URL = process.env.AMQP_ARTEMIS_EXTERNAL_URL ?? 'amqps://localhost:5695';
/** Set when these scenarios run against a broker that applies AMQP filter
 *  expressions (Kalahari): test 20 then checks the filter is applied rather
 *  than refused. Artemis itself leaves it unset. */
const TARGET_APPLIES_FILTERS = process.env.AMQP_ARTEMIS_APPLIES_FILTERS === '1';

/**
 * Artemis runs with the topology declared in `integration/artemis/
 * broker.properties`, applied on top of the image's generated broker.xml:
 * anycast queues for work queues, multicast addresses for broadcast and for
 * replies, a dead-letter address on the DLQ scenario's queue, auto-creation
 * off, and two TLS acceptors (PLAIN, and client certificate + EXTERNAL).
 *
 * Every scenario runs; none is skipped.
 */
describe('Apache Artemis — single broker scenarios', () => {
  let mod: TestingModule;
  let amqp: AmqpDestinations;

  beforeAll(async () => {
    mod = await Test.createTestingModule({
      imports: [
        AmqpModule.forRoot({
          url: ARTEMIS_URL,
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

  it('3. @Subscribe fan-out — every subscriber gets every message (multicast address)', async () => {
    // Two subscribers on one multicast address: Artemis gives each attached
    // receiver its own subscription queue, so both get the message.
    const a = firstValueFrom(received.topic);
    const b = firstValueFrom(received.topicB);
    expect(amqp.topic('integ.broadcast').emit({ tick: 1 })).toBe(true);
    expect(await a).toEqual({ tick: 1 });
    expect(await b).toEqual({ tick: 1 });
  });

  it('4. retry on throw — handler is invoked again until it succeeds', async () => {
    // See rabbitmq.spec.ts for the rationale on counting invocations
    // ourselves instead of trusting the broker's delivery_count.
    const attempts = collectNext(received.retry, 3, 20_000);
    amqp.queue('integ.retry').emit({ flow: 'retry' });
    const seen = await attempts;
    expect(seen).toHaveLength(3);
    expect(seen.every((s) => (s.body as { flow: string }).flow === 'retry')).toBe(true);
    expect(seen.map((s) => s.attempt)).toEqual([1, 2, 3]);
  });

  it('4b. retry exhausted — maxDelivery stops redelivery at exactly N attempts', async () => {
    // The handler never succeeds. With maxDelivery 10 and no DLQ, the library
    // must accept (drop) the message on the 10th attempt — counted from the
    // broker's delivery-count — well before the broker's own limit (max-delivery-attempts 20, or forever on a broker without one).
    config.retrySucceedsAt = Number.POSITIVE_INFINITY;
    const attempts = collectNext(received.retry, 10, 20_000);
    amqp.queue('integ.retry').emit({ flow: 'exhausted' });
    expect((await attempts).map((s) => s.attempt)).toEqual([1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    await new Promise((r) => setTimeout(r, 1_500));
    expect(counters.retry).toBe(10);
  });

  it('5. DLQ on permanent failure — message lands on the dead-letter address', async () => {
    // integ.dlq-test carries dead-letter-address = integ.dlq-holding, and a
    // max-delivery-attempts (5) ABOVE the consumer's maxDelivery (3).
    const seen = collectNext(received.dlqHolding, 1, 30_000);
    amqp.queue('integ.dlq-test').emit({ doomed: true });
    const [body] = await seen;
    expect(body).toEqual({ doomed: true });
    // Exactly maxDelivery attempts: it is the library's reject() on the 3rd
    // that dead-lettered the message — Artemis counts delivery-count right —
    // not the broker giving up on its own after 5.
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

  it('8. emitConfirmed — Artemis accepts the delivery and the consumer gets the message', async () => {
    // Delivery outcomes are core AMQP 1.0, not a RabbitMQ extension: the same
    // disposition correlation works here with no broker-specific handling.
    const next = firstValueFrom(received.simple);
    await expect(firstValueFrom(amqp.queue('integ.simple').emitConfirmed({ confirmed: true }))).resolves.toBeUndefined();
    expect(await next).toEqual({ confirmed: true });
  });

  it('9. emitConfirmed — an address that does not exist surfaces an error', async () => {
    // auto-create-queues and auto-create-addresses are off in this topology,
    // so a typo in an address fails the link attach — the same answer as
    // RabbitMQ 4.x and Qpid, instead of a queue silently created for nobody.
    const err: unknown = await firstValueFrom(
      amqp.queue('integ.nowhere-at-all').emitConfirmed({ lost: true }, { timeoutMs: 10_000 }),
    ).catch((e: unknown) => e);

    expect(err).toBeInstanceOf(AmqpPublishError);
    expect((err as AmqpPublishError).outcome).toBe('unsent');
    expect((err as AmqpPublishError).condition).toBe('amqp:not-found');
  });

  it('10. trace context crosses the broker — publisher span to consumer span', async () => {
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

  it('11. send() across two instances — every reply reaches the instance that asked (multicast reply address)', async () => {
    await requestReplyAcrossInstances(amqp, { url: ARTEMIS_URL, replyStreamAddress: 'integ.replies' });
  });

  it('12. durable subscription — what is published while the subscriber is away is delivered when it returns', async () => {
    await durableSubscriptionSurvivesAbsence({ url: ARTEMIS_URL }, DurableSubscriberModule, (body) =>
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
    await roundTripOver({ url: ARTEMIS_TLS_URL, tls: { ca: testPki().ca } }, [TlsHandlersModule]);
  });

  it('16. SASL EXTERNAL — the client certificate is the identity', async () => {
    const { ca, cert, key } = testPki();
    await roundTripOver({ url: ARTEMIS_EXTERNAL_URL, saslMechanism: 'EXTERNAL', tls: { ca, cert, key } }, [
      TlsHandlersModule,
    ]);
  });

  it('16b. SASL EXTERNAL — a certificate the test CA did not sign gets no connection', async () => {
    const { ca, rogueCert, rogueKey } = testPki();
    await untrustedCertificateIsRefused({
      url: ARTEMIS_EXTERNAL_URL,
      saslMechanism: 'EXTERNAL',
      tls: { ca, cert: rogueCert, key: rogueKey },
    });
  });

  it('17. raw bodies — XML as an AMQP string and in a data section, bytes, JSON in a data section', async () => {
    await rawBodiesRoundTrip(amqp);
  });

  it('19. no-local — an instance does not hear its own broadcasts', async () => {
    await noLocalLeavesOutOwnMessages(amqp, { url: ARTEMIS_URL });
  });

  it('20. a filter the broker does not apply stops the consumer — never fed unfiltered messages', async () => {
    if (TARGET_APPLIES_FILTERS) {
      // The scenarios run against a broker that applies the filter (Kalahari):
      // it is echoed, and only the matching message comes through.
      await appliedFilterFeedsOnlyMatches({ url: ARTEMIS_URL }, 'integ.filters', { region: 'emea' });
      return;
    }
    // No AMQP filter expressions here: the broker attaches without echoing
    // them, which is how the library tells.
    await filterNotAppliedStopsConsumer(
      { url: ARTEMIS_URL },
      'integ.filters',
      { creditWindow: 1, filter: { applicationProperties: { region: 'emea' } } },
      { reason: 'not-applied', filters: ['application-properties-filter'] },
    );
  });
});
