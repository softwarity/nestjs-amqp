import { randomBytes, randomUUID } from 'node:crypto';
import type { Type } from '@nestjs/common';
import { Test, type TestingModule } from '@nestjs/testing';
import { firstValueFrom, filter, type Observable } from 'rxjs';
import { AmqpDestinations, AmqpModule, type BrokerOptions, BrokerRegistry, type SingleBrokerOptions } from '../../src';
import { collectNext } from './collect';
import { received } from './test-state';
import { waitForAllBrokersReady } from './wait-ready';

/**
 * Scenarios written once and run against every broker that can do them. Each
 * spec passes what differs — URLs, ports, the topology that plays a part —
 * and asserts the same thing everywhere: these are the behaviours an external
 * subscriber relies on, so they must not quietly mean something else on one
 * broker.
 */

/** Boot a separate application instance on one broker, with `handlers`.
 *  The multi-broker form names the broker — and so the connection's
 *  container id. */
export async function bootInstance(options: SingleBrokerOptions | BrokerOptions[], handlers: Type[] = []): Promise<TestingModule> {
  const mod = await Test.createTestingModule({ imports: [AmqpModule.forRoot(options), ...handlers] }).compile();
  await mod.init();
  await waitForAllBrokersReady(mod);
  return mod;
}

/** Messages tagged with this run only — a broker kept up between runs
 *  (KEEP_BROKERS=1) may still hold the previous run's. */
function ofRun<T extends { run?: string }>(stream: Observable<unknown>, run: string): Observable<T> {
  return stream.pipe(filter((b): b is T => (b as T | undefined)?.run === run));
}

/**
 * Request / reply with two instances of the requester. Both send at once;
 * every reply must reach the instance that asked. That only holds if the
 * reply address hands each instance every reply (a RabbitMQ stream, an
 * Artemis multicast address, a Qpid fanout exchange): on a plain queue the
 * instances compete for replies, and each one swallows about half of the
 * other's, which then time out.
 */
export async function requestReplyAcrossInstances(
  main: AmqpDestinations,
  options: SingleBrokerOptions,
  perInstance = 10,
): Promise<void> {
  const second = await bootInstance(options);
  try {
    const other = second.get(AmqpDestinations);
    const ask = (amqp: AmqpDestinations, base: number): Promise<{ doubled: number }>[] =>
      Array.from({ length: perInstance }, (_, i) =>
        firstValueFrom(amqp.queue<{ value: number }>('integ.request-reply').send<{ doubled: number }>({ value: base + i }, { timeoutMs: 8_000 })),
      );
    const [fromMain, fromOther] = await Promise.all([Promise.all(ask(main, 0)), Promise.all(ask(other, 1000))]);
    expect(fromMain.map((r) => r.doubled)).toEqual(Array.from({ length: perInstance }, (_, i) => 2 * i));
    expect(fromOther.map((r) => r.doubled)).toEqual(Array.from({ length: perInstance }, (_, i) => 2 * (1000 + i)));
  } finally {
    await second.close();
  }
}

/**
 * A durable subscription survives its subscriber going away: what is
 * published meanwhile is held for it and delivered when it comes back.
 *
 * `subscriber` is the module that plays the subscriber — the `durable`
 * `@Subscribe` where the broker supports it, a queue of its own on RabbitMQ.
 * `publish` sends one message where that subscriber listens, and waits for
 * the broker to confirm it took it, so nothing below races the broker.
 */
export async function durableSubscriptionSurvivesAbsence(
  options: SingleBrokerOptions,
  subscriber: Type,
  publish: (body: { run: string; n: string }) => Observable<void>,
): Promise<void> {
  const run = randomUUID();
  const durable$ = ofRun<{ run: string; n: string }>(received.durable, run);

  // First attach: creates the subscription, and proves it is live.
  let instance = await bootInstance(options, [subscriber]);
  const live = firstValueFrom(durable$);
  await firstValueFrom(publish({ run, n: 'live' }));
  expect((await live).n).toBe('live');
  await instance.close();

  // Nobody listening now. A non-durable subscription would be gone with its
  // link, and these two would be lost for it.
  await firstValueFrom(publish({ run, n: 'while-away-1' }));
  await firstValueFrom(publish({ run, n: 'while-away-2' }));

  const backlog = collectNext(durable$, 2, 20_000);
  instance = await bootInstance(options, [subscriber]);
  try {
    expect((await backlog).map((b) => b.n)).toEqual(['while-away-1', 'while-away-2']);
  } finally {
    await instance.close();
  }
}

/**
 * A selector on the receiver: the broker hands the subscriber only the
 * messages whose application properties match. Two non-matching messages go
 * first — were the broker not filtering, one of them would arrive first.
 */
export async function selectorFiltersOnApplicationProperties(amqp: AmqpDestinations): Promise<void> {
  const run = randomUUID();
  const first = firstValueFrom(ofRun<{ run: string; color: string }>(received.filtered, run));
  const topic = amqp.topic('integ.filtered');
  for (const color of ['blue', 'green', 'red']) {
    await firstValueFrom(topic.emitConfirmed({ run, color }, { applicationProperties: { color } }));
  }
  expect((await first).color).toBe('red');
}

/**
 * A multi-megabyte message crosses the broker intact: split into frames on
 * the way in, stored (as a large message on Artemis), reassembled on the way
 * out. Random content, so a truncation or a mix-up cannot pass by luck.
 */
export async function largeMessageRoundTrip(amqp: AmqpDestinations, bytes = 4 * 1024 * 1024): Promise<void> {
  const blob = randomBytes(Math.ceil((bytes * 3) / 4)).toString('base64').slice(0, bytes);
  const run = randomUUID();
  const next = firstValueFrom(ofRun<{ run: string; blob: string }>(received.large, run));
  await firstValueFrom(amqp.queue('integ.large').emitConfirmed({ run, blob }, { timeoutMs: 30_000 }));
  const got = await next;
  expect(got.blob.length).toBe(bytes);
  expect(got.blob === blob).toBe(true);
}

/**
 * Publish and consume over a TLS connection — the instance boots with
 * `options` (an amqps:// URL and its TLS settings) and its own consumer.
 */
export async function roundTripOver(options: SingleBrokerOptions, handlers: Type[]): Promise<void> {
  const instance = await bootInstance(options, handlers);
  try {
    const run = randomUUID();
    const next = firstValueFrom(ofRun<{ run: string }>(received.tls, run));
    await firstValueFrom(instance.get(AmqpDestinations).queue('integ.tls').emitConfirmed({ run }));
    expect(await next).toEqual({ run });
  } finally {
    await instance.close();
  }
}

/**
 * The negative half of the certificate scenarios: a client certificate the
 * broker's CA did not sign never gets a connection, however long it tries.
 * Without it, a broker that ignored certificates would pass the positive test.
 */
export async function untrustedCertificateIsRefused(options: SingleBrokerOptions): Promise<void> {
  const mod = await Test.createTestingModule({
    imports: [AmqpModule.forRoot({ ...options, reconnectLimit: 2, initialReconnectDelayMs: 200 })],
  }).compile();
  await mod.init();
  try {
    const broker = mod.get(BrokerRegistry).getConnection('default');
    const opened: boolean[] = [];
    const sub = broker.connected$.subscribe((c) => opened.push(c));
    await new Promise((r) => setTimeout(r, 3_000));
    sub.unsubscribe();
    expect(opened).not.toContain(true);
  } finally {
    await mod.close();
  }
}
