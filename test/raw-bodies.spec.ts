import { Logger } from '@nestjs/common';
import type { Delivery } from 'rhea';
import { firstValueFrom } from 'rxjs';
import { AmqpConsumerExplorer } from '../src/amqp.consumer-explorer';
import { resolveAmqpOptions } from '../src/amqp.options';
import { AmqpBody } from '../src/amqp.param-decorators';
import { AmqpQueue, bindQueue, bindTopic } from '../src/amqp.queue';
import type { AmqpParamMeta, ConsumerMetadata, IncomingMessage } from '../src/amqp.types';
import { BrokerConnection } from '../src/broker-connection';
import { BrokerPublisher } from '../src/broker-publisher';
import { AMQP_CONSUMER_METADATA, Consume, Subscribe } from '../src/consumers.decorator';
import { FakeConnection } from './fake-rhea';

// The real body encoder: a `data` section is a rhea Section, and asserting on
// it is what tells a data section from an amqp-value on the wire.
jest.mock('rhea', () => ({ connect: jest.fn(), types: jest.requireActual('rhea').types, message: jest.requireActual('rhea').message }));
// eslint-disable-next-line @typescript-eslint/no-require-imports
const rhea = require('rhea') as { connect: jest.Mock };

const XML = '<order id="X1"><item sku="tv" price="450"/></order>';

/** A data section as rhea builds it (and hands it over on receive). */
interface Section {
  typecode: number;
  content: Buffer;
}

describe('Raw bodies — text and binary, per message, per destination, per consumer', () => {
  beforeAll(() => {
    for (const level of ['log', 'warn', 'error', 'debug', 'verbose'] as const) {
      jest.spyOn(Logger.prototype, level).mockImplementation(() => undefined);
    }
  });

  afterAll(() => jest.restoreAllMocks());

  function start(): { broker: BrokerConnection; publisher: BrokerPublisher; conn: FakeConnection } {
    const resolved = resolveAmqpOptions({ url: 'amqp://localhost', replyStreamAddress: 'replies' });
    const broker = new BrokerConnection(resolved.brokers.get('default')!);
    const conn = new FakeConnection();
    rhea.connect.mockReturnValue(conn);
    broker.start();
    conn.fire('connection_open');
    return { broker, publisher: new BrokerPublisher(broker), conn };
  }

  /** The last message sent on `address`, in rhea's flat layout. */
  function lastSent(conn: FakeConnection, address: string): Record<string, unknown> {
    const sent = conn.senders.get(address)!.sent;
    return sent[sent.length - 1] as unknown as Record<string, unknown>;
  }

  describe('publishing', () => {
    it('JSON stays the default — no format, no content type added', () => {
      const { publisher, conn } = start();
      publisher.emit('orders', { id: 'A1' });
      expect(lastSent(conn, 'orders').body).toBe('{"id":"A1"}');
      expect(lastSent(conn, 'orders')).not.toHaveProperty('content_type');
    });

    it("format 'text' + contentType: the XML document as an AMQP string, with its content type", () => {
      const { publisher, conn } = start();
      publisher.emit('orders', XML, { format: 'text', contentType: 'application/xml' });
      expect(lastSent(conn, 'orders')).toMatchObject({ body: XML, content_type: 'application/xml' });
    });

    it("format 'binary': one data section", () => {
      const { publisher, conn } = start();
      publisher.emit('images', Buffer.from([1, 2, 3]), { format: 'binary', contentType: 'image/png' });
      const body = lastSent(conn, 'images').body as Section;
      expect(body.typecode).toBe(0x75);
      expect(body.content).toEqual(Buffer.from([1, 2, 3]));
      expect(lastSent(conn, 'images').content_type).toBe('image/png');
    });

    it('an explicit properties.content_type wins over the contentType shorthand', () => {
      const { publisher, conn } = start();
      publisher.emit('orders', XML, { format: 'text', contentType: 'application/xml', properties: { content_type: 'text/xml', subject: 's' } });
      expect(lastSent(conn, 'orders')).toMatchObject({ content_type: 'text/xml', subject: 's' });
    });

    it('emitConfirmed applies the format too', async () => {
      const { publisher, conn } = start();
      const done = firstValueFrom(publisher.emitConfirmed('orders', XML, { format: 'binary', contentType: 'application/xml' }));
      conn.senders.get('orders')!.outcome('accepted', 0);
      await done;
      expect((lastSent(conn, 'orders').body as Section).content.toString()).toBe(XML);
    });

    it('send() applies it to the request, and a payload that does not fit errors before anything is registered', async () => {
      const { publisher, conn } = start();
      conn.receivers[0]!.fire('receiver_open'); // the reply stream attaches
      publisher.start();
      const pending = firstValueFrom(publisher.send('rpc', 'ping', { format: 'text' }));
      expect(lastSent(conn, 'rpc').body).toBe('ping');
      const correlationId = lastSent(conn, 'rpc').correlation_id as string;
      conn.receivers[0]!.fire('message', {
        message: { body: '"pong"', correlation_id: correlationId } as never,
        delivery: { accept: () => undefined } as never,
      });
      await expect(pending).resolves.toBe('pong');

      await expect(firstValueFrom(publisher.send('rpc', { not: 'text' }, { format: 'text' }))).rejects.toThrow(TypeError);
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      expect((publisher as any).pendingReplies.size).toBe(0);
    });

    it('emit() throws at the call site on a payload that does not fit — a programming error', () => {
      const { publisher } = start();
      expect(() => publisher.emit('orders', { a: 1 }, { format: 'text' })).toThrow(/'text' sends a string as it is/);
    });

    it('a destination carries body defaults; a call overrides them', () => {
      const { publisher, conn } = start();
      const invoices = bindQueue<string>(publisher, 'invoices', { format: 'text', contentType: 'application/xml' });
      invoices.emit(XML);
      expect(lastSent(conn, 'invoices')).toMatchObject({ body: XML, content_type: 'application/xml' });

      invoices.emit(XML, { format: 'binary' });
      expect((lastSent(conn, 'invoices').body as Section).typecode).toBe(0x75);
      expect(lastSent(conn, 'invoices').content_type).toBe('application/xml');

      invoices.emit('{"a":1}', { contentType: 'application/json' });
      expect(lastSent(conn, 'invoices')).toMatchObject({ body: '{"a":1}', content_type: 'application/json' });

      const topic = bindTopic<Buffer>(publisher, 'images', { format: 'binary' });
      topic.emit(Buffer.from('x'));
      expect((lastSent(conn, 'images').body as Section).typecode).toBe(0x75);
    });

    it('@AmqpQueue refuses an unknown format when the class is declared', () => {
      expect(() => AmqpQueue('orders', { format: 'xml' as never })).toThrow(/@AmqpQueue\('orders'\): unknown body format 'xml'/);
      expect(() => AmqpQueue('orders', 'primary', { contentType: '' })).toThrow(/contentType must be a non-empty string/);
    });
  });

  describe('consuming', () => {
    /** Run one message through the explorer's dispatch; report what the
     *  handler got and how the delivery was settled. */
    function dispatch(body: unknown, options: Partial<ConsumerMetadata['options']>, params: AmqpParamMeta[] = [{ kind: 'BODY' }]): { got: unknown[]; settled: string[] } {
      const { broker } = start();
      const got: unknown[] = [];
      const settled: string[] = [];
      const incoming: IncomingMessage = {
        address: 'orders',
        message: { body, properties: {}, header: {} },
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
        options: { maxDelivery: 2, retryPolicy: 'immediate', dlq: true, maxWindow: 100, ...options },
      };
      const explorer = new AmqpConsumerExplorer(undefined as never, undefined as never, undefined as never);
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      (explorer as any).dispatch(broker, {}, (...args: unknown[]) => got.push(...args), params, meta, incoming);
      return { got, settled };
    }

    const dataSection = (text: string): unknown => (jest.requireActual('rhea') as { message: { data_section(b: Buffer): unknown } }).message.data_section(Buffer.from(text));

    it("format 'text' hands the XML string over untouched", () => {
      expect(dispatch(XML, { format: 'text' }).got).toEqual([XML]);
      expect(dispatch('{"a":1}', { format: 'text' }).got).toEqual(['{"a":1}']);
    });

    it("format 'text' reads a data section as UTF-8", () => {
      expect(dispatch(dataSection(XML), { format: 'text' }).got).toEqual([XML]);
    });

    it("format 'binary' hands a Buffer over", () => {
      expect(dispatch(dataSection('abc'), { format: 'binary' }).got).toEqual([Buffer.from('abc')]);
    });

    it('JSON stays the default, and now reads a JSON data section', () => {
      expect(dispatch('{"a":1}', {}).got).toEqual([{ a: 1 }]);
      expect(dispatch(dataSection('{"a":1}'), {}).got).toEqual([{ a: 1 }]);
    });

    it('@AmqpBody(format) overrides the consumer for its parameter', () => {
      const { got } = dispatch('{"a":1}', {}, [{ kind: 'BODY' }, { kind: 'BODY', format: 'text' }, { kind: 'BODY', format: 'binary' }]);
      expect(got).toEqual([{ a: 1 }, '{"a":1}', Buffer.from('{"a":1}')]);
    });

    it('a body that cannot be read as asked goes through the error policy, never thrown at rhea', () => {
      expect(() => dispatch({ a: 1 }, { format: 'text' })).not.toThrow();
      expect(dispatch({ a: 1 }, { format: 'text' }, [{ kind: 'BODY' }]).settled).toEqual(['modified']);
    });
  });

  describe('decorators', () => {
    it('refuse an unknown format when the class is declared', () => {
      expect(() => Consume('invoices', { format: 'xml' as never })).toThrow(/@Consume\('invoices'\): unknown body format 'xml'/);
      expect(() => Subscribe('orders', { format: 'yaml' as never })).toThrow(/@Subscribe\('orders'\): unknown body format 'yaml'/);
      expect(() => AmqpBody('xml' as never)).toThrow(/@AmqpBody\('xml'\): unknown body format/);
    });

    it('@Subscribe keeps format and filter in its metadata', () => {
      class Handlers {
        onOrder(): void {}
      }
      Subscribe('orders', { format: 'binary', filter: { noLocal: true } })(Handlers.prototype, 'onOrder', {} as never);
      const meta = Reflect.getMetadata(AMQP_CONSUMER_METADATA, Handlers.prototype, 'onOrder') as ConsumerMetadata;
      expect(meta.options).toMatchObject({ format: 'binary', filter: { noLocal: true } });
      expect(() => Subscribe('orders', { filter: { sql: '' } })).toThrow(/filter.sql must be a non-empty string/);
    });
  });
});
