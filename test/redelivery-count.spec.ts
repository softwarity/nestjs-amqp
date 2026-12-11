import { Logger } from '@nestjs/common';
import type { Delivery, Message } from 'rhea';
import { resolveAmqpOptions } from '../src/amqp.options';
import { AmqpConsumerExplorer } from '../src/amqp.consumer-explorer';
import type { AmqpParamMeta, ConsumerMetadata, IncomingMessage } from '../src/amqp.types';
import { BrokerConnection } from '../src/broker-connection';
import { FakeConnection } from './fake-rhea';

jest.mock('rhea', () => ({ connect: jest.fn(), types: jest.requireActual('rhea').types }));
// eslint-disable-next-line @typescript-eslint/no-require-imports
const rhea = require('rhea') as { connect: jest.Mock };

/**
 * Retry and DLQ hinge on the broker's redelivery counter. rhea decodes it
 * FLAT — `message.delivery_count`, never `message.header.delivery_count` — and
 * the library used to read only the nested form, so every delivery looked
 * like the first: `maxDelivery` never tripped and `dlq: true` never rejected,
 * on every broker. The other specs built their messages with a nested header,
 * the one shape rhea never produces, which is how it went unnoticed.
 *
 * Here the message goes in exactly as rhea hands it over, through the real
 * receiver path, then into the real dispatch.
 */
describe('Redelivery count — as rhea delivers it', () => {
  beforeAll(() => {
    for (const level of ['log', 'warn', 'error', 'debug', 'verbose'] as const) {
      jest.spyOn(Logger.prototype, level).mockImplementation(() => undefined);
    }
  });

  afterAll(() => jest.restoreAllMocks());

  /** One message through BrokerConnection.messages$, as rhea would fire it. */
  function receive(rheaMessage: Record<string, unknown>): IncomingMessage {
    const resolved = resolveAmqpOptions({ url: 'amqp://localhost' });
    const broker = new BrokerConnection(resolved.brokers.get('default')!);
    const conn = new FakeConnection();
    rhea.connect.mockReturnValue(conn);
    broker.start();
    conn.fire('connection_open');
    const seen: IncomingMessage[] = [];
    broker.messages$('orders', { creditWindow: 10 }).subscribe((m) => seen.push(m));
    conn.receivers[0]!.fire('message', { message: rheaMessage as Message, delivery: {} as Delivery });
    return seen[0]!;
  }

  function dispatch(
    incoming: IncomingMessage,
    options: Partial<ConsumerMetadata['options']>,
    params: AmqpParamMeta[] = [{ kind: 'BODY' }],
    handler: (...args: unknown[]) => unknown = () => {
      throw new Error('permanent');
    },
  ): string[] {
    const settled: string[] = [];
    const withSpy: IncomingMessage = {
      ...incoming,
      delivery: {
        accept: () => settled.push('accept'),
        release: () => settled.push('release'),
        reject: () => settled.push('reject'),
        modified: () => settled.push('modified'),
      } as unknown as Delivery,
    };
    const meta: ConsumerMetadata = {
      address: 'orders',
      kind: 'consume',
      options: { maxDelivery: 1, retryPolicy: 'immediate', dlq: false, maxWindow: 100, ...options },
    };
    const brokerStub = { brand: 'artemis', decodeBody: (b: unknown) => b, publish: () => true } as never;
    const explorer = new AmqpConsumerExplorer(undefined as never, undefined as never, undefined as never);
    // eslint-disable-next-line @typescript-eslint/no-explicit-any
    (explorer as any).dispatch(brokerStub, {}, handler, params, meta, withSpy);
    return settled;
  }

  it('exposes the flat delivery_count as header.delivery_count', () => {
    expect(receive({ body: 'x', delivery_count: 2 }).message.header).toEqual({ delivery_count: 2 });
  });

  it('dead-letters on the last allowed attempt (3rd delivery, maxDelivery 3, dlq)', () => {
    // delivery_count counts the FAILED prior deliveries: 2 means third attempt.
    expect(dispatch(receive({ body: 'x', delivery_count: 2 }), { maxDelivery: 3, dlq: true })).toEqual(['reject']);
  });

  it('hands the message back for another attempt before that', () => {
    expect(dispatch(receive({ body: 'x', delivery_count: 1 }), { maxDelivery: 3, dlq: true })).toEqual(['modified']);
    expect(dispatch(receive({ body: 'x' }), { maxDelivery: 3, dlq: true })).toEqual(['modified']);
  });

  it('drops on the last attempt when there is no DLQ', () => {
    expect(dispatch(receive({ body: 'x', delivery_count: 2 }), { maxDelivery: 3 })).toEqual(['accept']);
  });

  it('@AmqpDeliveryCount() reports the 1-based attempt', () => {
    let attempt: unknown;
    dispatch(receive({ body: 'x', delivery_count: 4 }), {}, [{ kind: 'DELIVERY_COUNT' }], (n) => {
      attempt = n;
    });
    expect(attempt).toBe(5);
  });
});
