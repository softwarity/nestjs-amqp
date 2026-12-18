import rhea from 'rhea';
import { decodeBody, encodeBody } from '../src/body-format';
import { JsonBodyCodec } from '../src/body-codec';

/**
 * Raw bodies: `'text'` and `'binary'` put a string or bytes on the wire as
 * they are, and hand them to a handler as they arrived. Checked through
 * rhea's real encoder and decoder, so what is asserted is the AMQP section
 * that crosses the wire — an `amqp-value` string or a `data` section — not
 * our own idea of it.
 */
describe('Body formats', () => {
  const codec = new JsonBodyCodec();
  const xml = '<order id="X1"><item sku="tv" price="450"/></order>';

  /** rhea's message codec — real, not the ambient typing's subset. */
  const codecOf = rhea.message as unknown as {
    encode(m: unknown): Buffer;
    decode(b: Buffer): { body: unknown };
    data_sections(d: Buffer[]): unknown;
  };

  /** Encode a message with `body` and decode it back, the way a peer reads it. */
  function wire(body: unknown): { body: unknown } {
    return codecOf.decode(codecOf.encode({ body }));
  }

  /** The kind of body section a decoded message came in. */
  function sectionOf(decoded: { body: unknown }): 'data' | 'amqp-value' {
    const b = decoded.body as { typecode?: number } | undefined;
    return b && typeof b === 'object' && b.typecode === 0x75 ? 'data' : 'amqp-value';
  }

  describe('on the way out', () => {
    it("'json' (the default) is the codec's JSON in an AMQP string — unchanged behaviour", () => {
      expect(encodeBody(codec, { a: 1 })).toBe('{"a":1}');
      expect(encodeBody(codec, { a: 1 }, 'json')).toBe('{"a":1}');
      expect(encodeBody(codec, xml)).toBe(JSON.stringify(xml));
    });

    it("'text' sends the string as it is, as an AMQP string", () => {
      const decoded = wire(encodeBody(codec, xml, 'text'));
      expect(sectionOf(decoded)).toBe('amqp-value');
      expect(decoded.body).toBe(xml);
    });

    it("'binary' sends bytes in one data section — Buffer, Uint8Array, ArrayBuffer or a string as UTF-8", () => {
      const bytes = Buffer.from([0, 1, 2, 0xfe, 0xff]);
      for (const value of [bytes, new Uint8Array(bytes), bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.length)]) {
        const decoded = wire(encodeBody(codec, value, 'binary'));
        expect(sectionOf(decoded)).toBe('data');
        expect(decodeBody(codec, decoded.body, 'binary')).toEqual(bytes);
      }
      const text = wire(encodeBody(codec, 'héllo <x/>', 'binary'));
      expect(sectionOf(text)).toBe('data');
      expect(decodeBody(codec, text.body, 'binary')).toEqual(Buffer.from('héllo <x/>', 'utf-8'));
    });

    it('a Uint8Array view over a larger buffer sends only its own bytes', () => {
      const backing = Buffer.from('xxABCxx');
      const view = new Uint8Array(backing.buffer, backing.byteOffset + 2, 3);
      expect(decodeBody(codec, wire(encodeBody(codec, view, 'binary')).body, 'text')).toBe('ABC');
    });

    it('refuses a value that does not fit the format, saying what it got', () => {
      expect(() => encodeBody(codec, { a: 1 }, 'text')).toThrow(/'text' sends a string as it is; got an object/);
      expect(() => encodeBody(codec, 42, 'binary')).toThrow(/'binary' sends a Buffer.*got a number/);
      expect(() => encodeBody(codec, 'x', 'xml' as never)).toThrow(/unknown body format 'xml'/);
    });
  });

  describe('on the way in', () => {
    it("'text' hands an AMQP string over untouched — JSON text is not parsed", () => {
      expect(decodeBody(codec, wire('{"a":1}').body, 'text')).toBe('{"a":1}');
      expect(decodeBody(codec, wire(xml).body, 'text')).toBe(xml);
    });

    it("'text' reads data sections as UTF-8, several joined", () => {
      expect(decodeBody(codec, wire(rhea.message.data_section(Buffer.from(xml))).body, 'text')).toBe(xml);
      const joined = wire(codecOf.data_sections([Buffer.from('<a>'), Buffer.from('é</a>')]));
      expect(decodeBody(codec, joined.body, 'text')).toBe('<a>é</a>');
    });

    it("'binary' hands bytes over as a Buffer — from data sections, AMQP binary or an AMQP string", () => {
      const bytes = Buffer.from([1, 2, 3]);
      expect(decodeBody(codec, wire(rhea.message.data_section(bytes)).body, 'binary')).toEqual(bytes);
      expect(decodeBody(codec, wire(bytes).body, 'binary')).toEqual(bytes); // amqp-value binary
      expect(decodeBody(codec, wire('abc').body, 'binary')).toEqual(Buffer.from('abc'));
    });

    it('refuses a body that is neither text nor bytes — the error policy then settles the message', () => {
      expect(() => decodeBody(codec, wire({ a: 1 }).body, 'text')).toThrow(/'text' reads an AMQP string or data sections; the message holds an object/);
      expect(() => decodeBody(codec, wire(42).body, 'binary')).toThrow(/the message holds a number/);
    });

    it("'json' reads JSON in data sections — how Go, .NET or Python clients send it", () => {
      const decoded = wire(rhea.message.data_section(Buffer.from('{"when":{"$date":"2026-01-02T03:04:05.000Z"},"n":1}')));
      const body = decodeBody(codec, decoded.body) as { when: Date; n: number };
      expect(body.n).toBe(1);
      expect(body.when).toBeInstanceOf(Date);
    });

    it("'json' hands non-JSON text in a data section over as a string, like an AMQP string", () => {
      expect(decodeBody(codec, wire(rhea.message.data_section(Buffer.from(xml))).body)).toBe(xml);
    });
  });
});
