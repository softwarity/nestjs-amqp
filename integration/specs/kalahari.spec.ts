import { Test, type TestingModule } from '@nestjs/testing';
import { firstValueFrom } from 'rxjs';
import { AmqpDestinations, AmqpModule, type SingleBrokerOptions } from '../../src';
import { TestHandlersModule } from '../fixtures/test-handlers';
import { received, resetTestState } from '../fixtures/test-state';
import { waitForAllBrokersReady } from '../fixtures/wait-ready';
import { requestReplyAcrossInstances, selectorFiltersOnApplicationProperties } from '../fixtures/external-scenarios';
import {
  amqpFiltersSelectMessages,
  FILTER_SUBSCRIBERS,
  filterNotAppliedStopsConsumer,
  filterSubscribersModule,
  noLocalLeavesOutOwnMessages,
  RawHandlersModule,
  rawBodiesRoundTrip,
} from '../fixtures/raw-and-filters';

/**
 * Kalahari (softwarity/kalahari) — an AMQP 1.0 broker that implements every
 * filter the library sends: JMS selectors (with JSONPATH and XPATH on the
 * body), the AMQP filter expressions and no-local.
 *
 * Its image is not public: the spec runs when `AMQP_KALAHARI_URL` is set, and
 * is skipped otherwise. To run it, build the image from the Kalahari
 * repository (`docker build -t kalahari .`), then:
 *
 *   KALAHARI_IMAGE=kalahari docker compose -f integration/docker-compose.yml --profile kalahari up -d --wait kalahari
 *   AMQP_KALAHARI_URL=amqp://app:app@localhost:5677 SKIP_BROKER_SETUP=1 \
 *     npm run test:integration -- integration/specs/kalahari.spec.ts
 *
 * Topology: `integration/kalahari/kalahari.toml` — anycast addresses for the
 * work queues, multicast ones for broadcast, replies and the filter scenarios.
 */
const KALAHARI_URL = process.env.AMQP_KALAHARI_URL;
const describeKalahari = KALAHARI_URL ? describe : describe.skip;

describeKalahari('Kalahari — single broker scenarios', () => {
  const options: SingleBrokerOptions = { url: KALAHARI_URL ?? '', replyStreamAddress: 'integ.replies' };
  let mod: TestingModule;
  let amqp: AmqpDestinations;

  beforeAll(async () => {
    mod = await Test.createTestingModule({
      imports: [
        AmqpModule.forRoot(options),
        TestHandlersModule,
        RawHandlersModule,
        filterSubscribersModule('integ.filters', Object.keys(FILTER_SUBSCRIBERS)),
      ],
    }).compile();
    await mod.init();
    await waitForAllBrokersReady(mod, 600);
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

  it('2. send + return value (request/reply, multicast reply address)', async () => {
    const reply = await firstValueFrom(amqp.queue<{ value: number }>('integ.request-reply').send<{ doubled: number }>({ value: 21 }));
    expect(reply).toEqual({ doubled: 42 });
  });

  it('3. @Subscribe fan-out — every subscriber gets every message', async () => {
    const a = firstValueFrom(received.topic);
    const b = firstValueFrom(received.topicB);
    amqp.topic('integ.broadcast').emit({ tick: 1 });
    expect(await a).toEqual({ tick: 1 });
    expect(await b).toEqual({ tick: 1 });
  });

  it('6. body codec — Date round-trip', async () => {
    const next = firstValueFrom(received.codec);
    amqp.queue('integ.codec').emit({ when: new Date('2026-05-28T12:34:56.000Z') });
    expect(((await next) as { when: Date }).when.toISOString()).toBe('2026-05-28T12:34:56.000Z');
  });

  it('11. send() across two instances', async () => {
    await requestReplyAcrossInstances(amqp, options);
  });

  it('13. selector — application properties', async () => {
    await selectorFiltersOnApplicationProperties(amqp);
  });

  it('17. raw bodies — XML as an AMQP string and in a data section, bytes, JSON in a data section', async () => {
    await rawBodiesRoundTrip(amqp);
  });

  it('18. AMQP filters — properties, application properties, SQL, a selector with filters, JSONPATH and XPATH', async () => {
    await amqpFiltersSelectMessages(amqp, 'integ.filters', Object.keys(FILTER_SUBSCRIBERS));
  });

  it('19. no-local — an instance does not hear its own broadcasts', async () => {
    await noLocalLeavesOutOwnMessages(amqp, options);
  });

  it('20. a filter the broker refuses (amqp:invalid-field) stops the consumer with its description', async () => {
    const err = await filterNotAppliedStopsConsumer(
      options,
      'integ.filters',
      { creditWindow: 1, filter: { sql: 'amount >' } },
      { reason: 'refused', condition: 'amqp:invalid-field' },
    );
    expect(err.description).toMatch(/SQL/i);
  });
});
