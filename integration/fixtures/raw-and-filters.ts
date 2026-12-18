import { randomBytes, randomUUID } from 'node:crypto';
import { Injectable, Module, type Type } from '@nestjs/common';
import { firstValueFrom, filter, type Observable, Subject } from 'rxjs';
import {
  AmqpAppProperty,
  AmqpBody,
  AmqpDestinations,
  AmqpFilterError,
  AmqpProperty,
  BrokerRegistry,
  Consume,
  type SingleBrokerOptions,
  type SubscribeOptions,
  Subscribe,
} from '../../src';
import { collectNext } from './collect';
import { bootInstance } from './external-scenarios';

/**
 * Raw bodies and AMQP filters, written once and run on every broker that
 * supports them — Kalahari for all of it, RabbitMQ, Artemis and Qpid
 * Broker-J for the parts they implement.
 */

// ---------------------------------------------------------------------------
// Raw bodies
// ---------------------------------------------------------------------------

/** What the raw consumers saw: the body as the handler got it, and the
 *  content type that came with it. */
export interface RawReceipt {
  readonly run?: string;
  readonly body: unknown;
  readonly contentType?: string;
}

export const rawReceived = {
  text: new Subject<RawReceipt>(),
  binary: new Subject<RawReceipt>(),
  /** The default (JSON) consumer of the same text queue, for the data-section case. */
  json: new Subject<RawReceipt>(),
};

@Injectable()
export class RawTextConsumer {
  /** The body as a string, untouched — XML stays XML, JSON text stays text. */
  @Consume('integ.raw-text', { format: 'text' })
  onText(@AmqpBody() body: string, @AmqpProperty('content_type') contentType?: string, @AmqpAppProperty('run') run?: string): void {
    rawReceived.text.next({ run, body, contentType });
  }
}

@Injectable()
export class RawBinaryConsumer {
  /** The bytes, as a Buffer — and, from the same delivery, the JSON reading. */
  @Consume('integ.raw-binary', { format: 'binary' })
  onBinary(
    @AmqpBody() body: Buffer,
    @AmqpBody('json') json: unknown,
    @AmqpProperty('content_type') contentType?: string,
    @AmqpAppProperty('run') run?: string,
  ): void {
    rawReceived.binary.next({ run, body, contentType });
    rawReceived.json.next({ run, body: json, contentType });
  }
}

@Module({ providers: [RawTextConsumer, RawBinaryConsumer] })
export class RawHandlersModule {}

function ofRun<T extends { run?: string }>(stream: Observable<T>, run: string): Observable<T> {
  return stream.pipe(filter((r) => r.run === run));
}

/**
 * Text and bytes cross the broker as they were sent:
 *   - an XML document as an AMQP string (`format: 'text'`), with its content type;
 *   - the same document in a data section (`format: 'binary'` + a content
 *     type), read back as text;
 *   - bytes 0–255 in a data section, read back byte for byte;
 *   - JSON in a data section — as clients outside JMS send it — read by the
 *     default JSON format.
 */
export async function rawBodiesRoundTrip(amqp: AmqpDestinations): Promise<void> {
  const run = randomUUID();
  const xml = `<order id="X1" run="${run}"><item sku="tv" price="450"/><note>é &amp; ü</note></order>`;
  const app = { applicationProperties: { run } };

  // 1. XML as an AMQP string, received as text.
  const asString = firstValueFrom(ofRun(rawReceived.text, run));
  await firstValueFrom(amqp.queue<string>('integ.raw-text').emitConfirmed(xml, { format: 'text', contentType: 'application/xml', ...app }));
  expect(await asString).toEqual({ run, body: xml, contentType: 'application/xml' });

  // 2. The same document in a data section, received as text — through a
  //    destination whose defaults say how to send it.
  const xmlQueue = amqp.queue<string>('integ.raw-text', { format: 'binary', contentType: 'application/xml' });
  const fromData = firstValueFrom(ofRun(rawReceived.text, run));
  await firstValueFrom(xmlQueue.emitConfirmed(xml, app));
  expect(await fromData).toEqual({ run, body: xml, contentType: 'application/xml' });

  // 3. Every byte value, received as a Buffer, intact.
  const bytes = Buffer.concat([Buffer.from(Array.from({ length: 256 }, (_, i) => i)), randomBytes(4096)]);
  const asBytes = firstValueFrom(ofRun(rawReceived.binary, run));
  await firstValueFrom(amqp.queue('integ.raw-binary').emitConfirmed(bytes, { format: 'binary', contentType: 'application/octet-stream', ...app }));
  const got = await asBytes;
  expect(Buffer.isBuffer(got.body)).toBe(true);
  expect((got.body as Buffer).equals(bytes)).toBe(true);
  expect(got.contentType).toBe('application/octet-stream');

  // 4. JSON in a data section: the default format parses it.
  const json = firstValueFrom(ofRun(rawReceived.json, run));
  await firstValueFrom(
    amqp.queue('integ.raw-binary').emitConfirmed(JSON.stringify({ id: 'A1', when: { $date: '2026-01-02T03:04:05.000Z' } }), {
      format: 'binary',
      contentType: 'application/json',
      ...app,
    }),
  );
  const parsed = (await json).body as { id: string; when: Date };
  expect(parsed.id).toBe('A1');
  expect(parsed.when).toBeInstanceOf(Date);
}

// ---------------------------------------------------------------------------
// AMQP filters
// ---------------------------------------------------------------------------

/** One message a filtering subscriber received: which subscriber, which message. */
interface FilterReceipt {
  readonly who: string;
  readonly id: string;
  readonly run: string;
  readonly body: unknown;
}

const filterReceived = new Subject<FilterReceipt>();

/**
 * The subscribers of the filter scenario, by name: what each asks the broker
 * for. `xpath` reads its body as text, the XML it matched.
 */
export const FILTER_SUBSCRIBERS: Record<string, SubscribeOptions> = {
  properties: { filter: { properties: { subject: '&p:order.' } } },
  applicationProperties: { filter: { applicationProperties: { region: 'emea' } } },
  sql: { filter: { sql: "p.subject LIKE 'order.%' AND amount > 100" } },
  combined: { selector: "region = 'emea'", filter: { properties: { content_type: 'application/xml' }, applicationProperties: { kind: 'order' } } },
  jsonpath: { selector: "region = 'emea' AND JSONPATH '$.items[?@.price > 100]'" },
  xpath: { selector: "XPATH '/order/item[@price > 100]'", format: 'text' },
};

/** The messages the scenario publishes, and who must get each. */
const FILTER_MESSAGES = [
  { id: 'm1', subject: 'order.created', region: 'emea', amount: 450, body: { items: [{ sku: 'tv', price: 450 }] } },
  { id: 'm2', subject: 'order.created', region: 'apac', amount: 9, body: { items: [{ sku: 'cable', price: 9 }] } },
  { id: 'm3', subject: 'invoice.sent', region: 'emea', amount: 9, body: { items: [{ sku: 'cable', price: 9 }] } },
  { id: 'x1', subject: 'order.created', region: 'emea', amount: 450, xml: '<order id="x1"><item sku="tv" price="450"/></order>' },
  { id: 'x2', subject: 'order.cancelled', region: 'emea', amount: 9, xml: '<order id="x2"><item sku="cable" price="9"/></order>' },
] as const;

const EXPECTED: Record<string, string[]> = {
  properties: ['m1', 'm2', 'x1', 'x2'],
  applicationProperties: ['m1', 'm3', 'x1', 'x2'],
  sql: ['m1', 'x1'],
  combined: ['x1', 'x2'],
  jsonpath: ['m1'],
  xpath: ['x1'],
};

/**
 * A module with one subscriber per name in `who`, all on `address`. Built per
 * broker: RabbitMQ gets the ones it implements, Kalahari all of them.
 */
export function filterSubscribersModule(address: string, who: ReadonlyArray<keyof typeof FILTER_SUBSCRIBERS>): Type {
  const providers = who.map((name) => {
    @Injectable()
    class FilterSubscriber {
      @Subscribe(address, FILTER_SUBSCRIBERS[name])
      onMessage(@AmqpBody() body: unknown, @AmqpAppProperty('id') id: string, @AmqpAppProperty('run') run: string): void {
        filterReceived.next({ who: name, id, run, body });
      }
    }
    Object.defineProperty(FilterSubscriber, 'name', { value: `FilterSubscriber_${name}` });
    return FilterSubscriber;
  });
  @Module({ providers })
  class FilterSubscribersModule {}
  return FilterSubscribersModule;
}

/**
 * Publish the five messages, then check that each subscriber got exactly the
 * ones its filters match — no more (the broker filters), no fewer (every
 * filter on a link applies, none is dropped).
 */
export async function amqpFiltersSelectMessages(
  amqp: AmqpDestinations,
  address: string,
  who: ReadonlyArray<keyof typeof FILTER_SUBSCRIBERS>,
): Promise<void> {
  const run = randomUUID();
  const expectedCount = who.reduce((n, name) => n + EXPECTED[name]!.length, 0);
  const all = collectNext(filterReceived.pipe(filter((r) => r.run === run)), expectedCount, 15_000);
  const topic = amqp.topic(address);
  for (const m of FILTER_MESSAGES) {
    const options = {
      properties: { subject: m.subject },
      applicationProperties: { id: m.id, run, region: m.region, amount: m.amount, kind: 'order' },
    };
    if ('xml' in m) await firstValueFrom(topic.emitConfirmed(m.xml, { ...options, format: 'text', contentType: 'application/xml' }));
    else await firstValueFrom(topic.emitConfirmed(m.body, options));
  }
  const receipts = await all;
  // Nothing more than expected: a filter that let something through shows
  // up as a late extra.
  const extra: FilterReceipt[] = [];
  const sub = filterReceived.pipe(filter((r) => r.run === run)).subscribe((r) => extra.push(r));
  await new Promise((r) => setTimeout(r, 1_000));
  sub.unsubscribe();
  expect(extra).toEqual([]);

  for (const name of who) {
    const ids = receipts.filter((r) => r.who === name).map((r) => r.id).sort();
    expect({ [name]: ids }).toEqual({ [name]: [...EXPECTED[name]!].sort() });
  }
  if (who.includes('xpath')) {
    expect(receipts.find((r) => r.who === 'xpath')!.body).toBe(FILTER_MESSAGES[3].xml);
  }
}

/** Subscriber with `noLocal`: messages published on its own connection must
 *  not reach it. */
const noLocalReceived = new Subject<{ run: string; from: string }>();

@Injectable()
export class NoLocalSubscriber {
  @Subscribe('integ.filters', { filter: { noLocal: true } })
  onMessage(@AmqpAppProperty('run') run: string, @AmqpAppProperty('from') from: string): void {
    noLocalReceived.next({ run, from });
  }
}

@Module({ providers: [NoLocalSubscriber] })
export class NoLocalModule {}

/**
 * `noLocal`: an instance does not hear its own broadcasts. Its own message
 * goes first; were the broker not filtering, it would arrive first.
 *
 * The subscribing instance gets a broker name of its own: Artemis decides
 * what is "local" by the connection's container id — the broker name, which
 * every instance of a service shares — where Kalahari goes by the connection.
 */
export async function noLocalLeavesOutOwnMessages(amqp: AmqpDestinations, options: SingleBrokerOptions): Promise<void> {
  const instance = await bootInstance([{ ...options, name: 'integ-no-local' }], [NoLocalModule]);
  try {
    const run = randomUUID();
    const first = firstValueFrom(noLocalReceived.pipe(filter((r) => r.run === run)));
    await firstValueFrom(instance.get(AmqpDestinations).topic('integ.filters').emitConfirmed({}, { applicationProperties: { run, from: 'self' } }));
    await firstValueFrom(amqp.topic('integ.filters').emitConfirmed({}, { applicationProperties: { run, from: 'other' } }));
    expect((await first).from).toBe('other');
  } finally {
    await instance.close();
  }
}

/**
 * A filter the broker does not apply — refused (`amqp:invalid-field`) or
 * left out of its attach — stops the consumer with an `AmqpFilterError`.
 * Probed on an instance of its own: on some brokers a refused attach takes
 * the whole session down.
 */
export async function filterNotAppliedStopsConsumer(
  options: SingleBrokerOptions,
  address: string,
  request: Parameters<ReturnType<BrokerRegistry['getConnection']>['messages$']>[1],
  expected: Partial<Pick<AmqpFilterError, 'reason' | 'condition'>> & { filters?: string[] },
): Promise<AmqpFilterError> {
  const instance = await bootInstance(options);
  try {
    const broker = instance.get(BrokerRegistry).getConnection('default');
    const err: unknown = await firstValueFrom(broker.messages$(address, request)).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(AmqpFilterError);
    expect(err).toMatchObject(expected);
    return err as AmqpFilterError;
  } finally {
    await instance.close();
  }
}

/**
 * The other side of {@link filterNotAppliedStopsConsumer}, for a broker that
 * applies application-properties filters: the filter is echoed (or the
 * consumer would stop), and of a matching and a non-matching message only
 * the matching one arrives.
 *
 * The link attaches in the background and a topic keeps nothing for a link
 * not yet there, so rounds are published until one matching message comes
 * back; one more round then checks the attached link, and no non-matching
 * message may have arrived in any round.
 */
export async function appliedFilterFeedsOnlyMatches(
  options: SingleBrokerOptions,
  address: string,
  applicationProperties: Record<string, string>,
): Promise<void> {
  const instance = await bootInstance(options);
  try {
    const broker = instance.get(BrokerRegistry).getConnection('default');
    const topic = instance.get(AmqpDestinations).topic(address);
    const run = randomUUID();
    const other = Object.fromEntries(Object.entries(applicationProperties).map(([k, v]) => [k, `not-${v}`]));
    const seen: Array<Record<string, unknown>> = [];
    let failure: unknown;
    const sub = broker.messages$(address, { creditWindow: 1, filter: { applicationProperties } }).subscribe({
      next: ({ message, delivery }) => {
        delivery.accept();
        const props = (message.application_properties ?? {}) as Record<string, unknown>;
        if (props['run'] === run) seen.push(props);
      },
      error: (e: unknown) => (failure = e),
    });
    const publishRound = async (round: number): Promise<void> => {
      await firstValueFrom(topic.emitConfirmed({}, { applicationProperties: { run, round, ...other } }));
      await firstValueFrom(topic.emitConfirmed({}, { applicationProperties: { run, round, ...applicationProperties } }));
    };
    const pause = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));
    try {
      const deadline = Date.now() + 15_000;
      let round = 0;
      while (seen.length === 0) {
        if (failure !== undefined) throw failure;
        if (Date.now() > deadline) throw new Error(`no message matching ${JSON.stringify(applicationProperties)} came back from '${address}'`);
        await publishRound(round++);
        await pause(200);
      }
      const last = round;
      await publishRound(last);
      await pause(1_000);
      if (failure !== undefined) throw failure;
      expect(seen.filter((p) => Object.entries(applicationProperties).some(([k, v]) => p[k] !== v))).toEqual([]);
      expect(seen.filter((p) => p['round'] === last)).toHaveLength(1);
    } finally {
      sub.unsubscribe();
    }
  } finally {
    await instance.close();
  }
}
