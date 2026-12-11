import { Logger } from '@nestjs/common';
import type { Subscription } from 'rxjs';
import { resolveAmqpOptions } from '../src/amqp.options';
import { BrokerConnection, type ReceiverRequest } from '../src/broker-connection';
import { FakeConnection, type FakeReceiver } from './fake-rhea';

// The real encoder for described types: what goes in a filter set must be one,
// and asserting on the actual rhea object is what catches a plain-object
// filter again (the bug the stream-offset filter carried).
jest.mock('rhea', () => ({ connect: jest.fn(), types: jest.requireActual('rhea').types }));
// eslint-disable-next-line @typescript-eslint/no-require-imports
const rhea = require('rhea') as { connect: jest.Mock };

/** rhea's described value: a symbol or ulong descriptor around the value. */
interface Described {
  descriptor: { value: unknown };
  value: unknown;
}

/**
 * The receiver side of the features external subscribers rely on: a selector
 * the broker must actually apply, and a durable subscription that must
 * survive the subscriber going away. Driven against a hand-made connection, so
 * each broker answer — echoing a filter or not — is played on purpose.
 */
describe('Receiver links — selector and durable subscriptions', () => {
  let errorLog: jest.SpyInstance;
  let warnLog: jest.SpyInstance;

  beforeAll(() => {
    for (const level of ['log', 'debug', 'verbose'] as const) {
      jest.spyOn(Logger.prototype, level).mockImplementation(() => undefined);
    }
  });

  beforeEach(() => {
    rhea.connect.mockReset();
    errorLog = jest.spyOn(Logger.prototype, 'error').mockImplementation(() => undefined);
    warnLog = jest.spyOn(Logger.prototype, 'warn').mockImplementation(() => undefined);
  });

  afterEach(() => {
    errorLog.mockRestore();
    warnLog.mockRestore();
  });

  afterAll(() => jest.restoreAllMocks());

  function connect(product: string): { broker: BrokerConnection; conn: FakeConnection } {
    const resolved = resolveAmqpOptions([{ name: 'svc', url: 'amqp://localhost' }]);
    const broker = new BrokerConnection(resolved.brokers.get('svc')!);
    const conn = new FakeConnection();
    Object.assign(conn, { remote: { open: { properties: { product } } } });
    rhea.connect.mockReturnValue(conn);
    broker.start();
    conn.fire('connection_open');
    return { broker, conn };
  }

  function consume(broker: BrokerConnection, conn: FakeConnection, address: string, request: Omit<ReceiverRequest, 'creditWindow'>): { receiver: FakeReceiver; sub: Subscription; errors: unknown[] } {
    const errors: unknown[] = [];
    const sub = broker.messages$(address, { creditWindow: 10, ...request }).subscribe({ error: (e) => errors.push(e) });
    const receiver = conn.receivers[conn.receivers.length - 1]!;
    return { receiver, sub, errors };
  }

  function source(receiver: FakeReceiver): Record<string, unknown> {
    return receiver.options.source as Record<string, unknown>;
  }

  function filterOf(receiver: FakeReceiver): Record<string, Described> {
    return source(receiver).filter as Record<string, Described>;
  }

  /** The broker's attach comes back, echoing `echoed` as its filter set. */
  function attach(receiver: FakeReceiver, echoed: Record<string, unknown> | null): void {
    receiver.remote = { attach: { source: { filter: echoed } } };
    receiver.fire('receiver_open');
  }

  describe('selector', () => {
    it('Artemis / Qpid: sent as the JMS selector of the AMQP JMS mapping', () => {
      const { broker, conn } = connect('apache-activemq-artemis');
      const { receiver } = consume(broker, conn, 'orders', { selector: "region = 'eu'" });

      const f = filterOf(receiver)['jms-selector']!;
      expect(f.value).toBe("region = 'eu'");
      // apache.org:selector-filter:string, by its numeric code.
      expect(Number(f.descriptor.value)).toBe(0x468c00000004);
    });

    it('RabbitMQ stream: sent as the AMQP SQL filter expression, its only form', () => {
      const { broker, conn } = connect('RabbitMQ');
      const { receiver } = consume(broker, conn, 'changes', { streamOffset: 'next', selector: "region = 'eu'" });

      const f = filterOf(receiver)['sql-filter']!;
      expect(f.descriptor.value).toBe('amqp:sql-filter');
      expect(f.value).toBe("region = 'eu'");
      expect(source(receiver).address).toBe('/queues/changes');
    });

    it('RabbitMQ: refuses a selector outside a stream — it echoes the filter on a quorum queue, then ignores it', () => {
      const { broker, conn } = connect('RabbitMQ');
      const before = conn.receivers.length;
      const errors: unknown[] = [];
      broker.messages$('orders', { creditWindow: 10, selector: "region = 'eu'" }).subscribe({ error: (e) => errors.push(e) });

      expect(conn.receivers).toHaveLength(before);
      expect(String((errors[0] as Error).message)).toMatch(/applies filters on stream queues only/);
      expect(errorLog).toHaveBeenCalledTimes(1);
    });

    it('keeps consuming when the broker echoes the filter back', () => {
      const { broker, conn } = connect('apache-activemq-artemis');
      const { receiver, errors } = consume(broker, conn, 'orders', { selector: "region = 'eu'" });

      attach(receiver, { 'jms-selector': "region = 'eu'" });

      expect(receiver.is_open()).toBe(true);
      expect(errors).toEqual([]);
      expect(errorLog).not.toHaveBeenCalled();
    });

    it('stops the consumer — never feeds it unfiltered traffic — when the broker drops the filter', () => {
      const { broker, conn } = connect('apache-activemq-artemis');
      const { receiver, errors } = consume(broker, conn, 'orders', { selector: "region = 'eu'" });

      attach(receiver, {});

      expect(receiver.is_open()).toBe(false);
      expect(errors).toHaveLength(1);
      expect(String((errors[0] as Error).message)).toMatch(/without the selector "region = 'eu'"/);
      expect(errorLog).toHaveBeenCalledTimes(1);
    });

    it('treats a missing filter set in the attach as a dropped filter', () => {
      const { broker, conn } = connect('Apache Qpid Broker-J Core');
      const { receiver, errors } = consume(broker, conn, 'orders', { selector: 'priority > 3' });

      attach(receiver, null);

      expect(receiver.is_open()).toBe(false);
      expect(errors).toHaveLength(1);
    });

    it('does not check the echo when no selector was asked for', () => {
      const { broker, conn } = connect('apache-activemq-artemis');
      const { receiver, errors } = consume(broker, conn, 'orders', {});

      attach(receiver, null);

      expect(receiver.is_open()).toBe(true);
      expect(errors).toEqual([]);
      expect(source(receiver)).not.toHaveProperty('filter');
    });

    it('RabbitMQ stream: carries the offset and the selector side by side, both as described types', () => {
      const { broker, conn } = connect('RabbitMQ');
      const { receiver } = consume(broker, conn, 'changes', { streamOffset: 'next', selector: 'priority > 3' });

      const filters = filterOf(receiver);
      expect(Object.keys(filters).sort()).toEqual(['rabbitmq:stream-offset-spec', 'sql-filter']);
      expect(filters['rabbitmq:stream-offset-spec']!.descriptor.value).toBe('rabbitmq:stream-offset-spec');
    });
  });

  describe('stream offset', () => {
    it('is a described type, which RabbitMQ applies — a plain { descriptor, value } map it drops', () => {
      const { broker, conn } = connect('RabbitMQ');
      const { receiver } = consume(broker, conn, 'changes', { streamOffset: 'next' });

      const offset = filterOf(receiver)['rabbitmq:stream-offset-spec']!;
      expect(offset.descriptor.value).toBe('rabbitmq:stream-offset-spec');
      expect(offset.value).toBe('next');
    });

    it('is not sent to other brokers, which have no stream to position on', () => {
      const { broker, conn } = connect('apache-activemq-artemis');
      const { receiver } = consume(broker, conn, 'changes', { streamOffset: 'next' });
      expect(source(receiver)).not.toHaveProperty('filter');
    });
  });

  describe('durable subscription', () => {
    it('attaches as a shared durable subscription: link name, durable source, never expires', () => {
      const { broker, conn } = connect('apache-activemq-artemis');
      const { receiver } = consume(broker, conn, 'orders.events', { durable: 'billing.orders' });

      expect(receiver.options.name).toBe('billing.orders');
      expect(source(receiver)).toMatchObject({
        address: 'orders.events',
        durable: 2,
        expiry_policy: 'never',
        capabilities: ['topic', 'shared'],
      });
    });

    it('detaches on unsubscribe — a close would delete the subscription broker-side', () => {
      const { broker, conn } = connect('apache-activemq-artemis');
      const { receiver, sub } = consume(broker, conn, 'orders.events', { durable: 'billing.orders' });

      sub.unsubscribe();

      expect(receiver.ended).toBe('detach');
    });

    it('an ordinary subscription still closes its link', () => {
      const { broker, conn } = connect('apache-activemq-artemis');
      const { receiver, sub } = consume(broker, conn, 'orders.events', {});

      sub.unsubscribe();

      expect(receiver.ended).toBe('close');
      expect(receiver.options).not.toHaveProperty('name');
      expect(source(receiver)).not.toHaveProperty('durable');
    });

    it('warns on RabbitMQ, where a stream does not replay what a subscriber missed', () => {
      const { broker, conn } = connect('RabbitMQ');
      consume(broker, conn, 'orders.events', { durable: 'billing.orders' });

      expect(warnLog).toHaveBeenCalledWith(expect.stringMatching(/will NOT be replayed/));
    });

    it('does not warn elsewhere', () => {
      const { broker, conn } = connect('apache-activemq-artemis');
      consume(broker, conn, 'orders.events', { durable: 'billing.orders' });

      expect(warnLog).not.toHaveBeenCalled();
    });
  });
});
