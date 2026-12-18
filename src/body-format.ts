import rhea from 'rhea';
import type { AmqpBodyFormat } from './amqp.types';
import type { AmqpBodyCodec } from './body-codec';

/**
 * The body formats besides the codec's JSON: a string or bytes, put on the
 * wire and handed to a handler as they are (see {@link AmqpBodyFormat}).
 *
 * rhea writes a plain JS value as an `amqp-value` section — a string as an
 * AMQP string, a `Buffer` as AMQP binary — and needs a `Section` for a `data`
 * section. On the way in it hands an `amqp-value` over as the decoded value,
 * and `data` / `amqp-sequence` sections as a `Section` object: `{ typecode,
 * content, multiple }`. These helpers bridge both ways.
 */

export const AMQP_BODY_FORMATS: ReadonlyArray<AmqpBodyFormat> = ['json', 'text', 'binary'];

/** Section type code of an AMQP `data` section. */
const DATA_SECTION = 0x75;

/** rhea's representation of `data` and `amqp-sequence` body sections. */
interface RheaBodySection {
  readonly typecode: number;
  readonly content: unknown;
  readonly multiple?: boolean;
}

function isBodySection(body: unknown): body is RheaBodySection {
  return typeof body === 'object' && body !== null && typeof (body as { typecode?: unknown }).typecode === 'number' && 'content' in body;
}

/**
 * The bytes of a body made of `data` sections — joined when there are
 * several, the way JMS and most brokers read them. `undefined` for any other
 * body (an `amqp-value`, an `amqp-sequence`).
 */
export function dataSectionBytes(body: unknown): Buffer | undefined {
  if (!isBodySection(body) || body.typecode !== DATA_SECTION) return undefined;
  const parts = body.multiple ? (body.content as unknown[]) : [body.content];
  return Buffer.concat(parts.map((part) => toBuffer(part) ?? Buffer.alloc(0)));
}

/** A `Buffer` view of binary content, or `undefined` when it is not binary. */
function toBuffer(value: unknown): Buffer | undefined {
  if (Buffer.isBuffer(value)) return value;
  if (value instanceof Uint8Array) return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  if (value instanceof ArrayBuffer) return Buffer.from(value);
  return undefined;
}

/** What a value is, for an error message that says what was received. */
function describeType(value: unknown): string {
  if (value === null) return 'null';
  if (Array.isArray(value)) return 'an array';
  if (isBodySection(value)) return value.typecode === DATA_SECTION ? 'data sections' : 'an amqp-sequence';
  if (typeof value === 'object') return `an object (${value.constructor?.name ?? 'Object'})`;
  return `a ${typeof value}`;
}

/**
 * The outgoing `message.body` for `value` in `format`. `'json'` delegates to
 * the codec — the behaviour of every release before formats existed.
 * Throws a `TypeError` when the value does not fit the format: a programming
 * error, reported where the publish was made.
 */
export function encodeBody(codec: AmqpBodyCodec, value: unknown, format: AmqpBodyFormat = 'json'): unknown {
  switch (format) {
    case 'json':
      return codec.encode(value);
    case 'text':
      if (typeof value !== 'string') {
        throw new TypeError(`body format 'text' sends a string as it is; got ${describeType(value)}`);
      }
      return value;
    case 'binary': {
      const bytes = typeof value === 'string' ? Buffer.from(value, 'utf-8') : toBuffer(value);
      if (!bytes) {
        throw new TypeError(`body format 'binary' sends a Buffer, a Uint8Array, an ArrayBuffer or a string (UTF-8); got ${describeType(value)}`);
      }
      return rhea.message.data_section(bytes);
    }
    default:
      throw new TypeError(`unknown body format '${String(format)}' (expected ${AMQP_BODY_FORMATS.join(', ')})`);
  }
}

/**
 * The incoming `message.body` as a handler asked for it. `'json'` delegates
 * to the codec. Throws when the body cannot be read that way — an
 * `amqp-value` map asked as `'text'`, say — and the consumer's error policy
 * then applies to the message, as for a handler that throws.
 */
export function decodeBody(codec: AmqpBodyCodec, body: unknown, format: AmqpBodyFormat = 'json'): unknown {
  switch (format) {
    case 'json':
      return codec.decode(body);
    case 'text': {
      if (typeof body === 'string') return body;
      const bytes = dataSectionBytes(body) ?? toBuffer(body);
      if (bytes) return bytes.toString('utf-8');
      throw new TypeError(`body format 'text' reads an AMQP string or data sections; the message holds ${describeType(body)}`);
    }
    case 'binary': {
      if (typeof body === 'string') return Buffer.from(body, 'utf-8');
      const bytes = dataSectionBytes(body) ?? toBuffer(body);
      if (bytes) return bytes;
      throw new TypeError(`body format 'binary' reads data sections, AMQP binary or an AMQP string; the message holds ${describeType(body)}`);
    }
    default:
      throw new TypeError(`unknown body format '${String(format)}' (expected ${AMQP_BODY_FORMATS.join(', ')})`);
  }
}

/** True for a format this library knows — checked when decorators are read. */
export function isBodyFormat(value: unknown): value is AmqpBodyFormat {
  return typeof value === 'string' && (AMQP_BODY_FORMATS as ReadonlyArray<string>).includes(value);
}
