import { buildFilterSet, describeFilters, validateFilters } from '../src/link-filters';
import type { AmqpFilters } from '../src/amqp.types';

/** rhea's typed value: a type name, a value, and a descriptor for a described one. */
interface Typed {
  type: { name: string };
  value: unknown;
  descriptor?: Typed;
}

/** `[key type, key, value type, value]` for each entry of a typed map. */
function entriesOf(map: Typed): Array<[string, unknown, string, unknown]> {
  const items = map.value as Typed[];
  const out: Array<[string, unknown, string, unknown]> = [];
  for (let i = 0; i < items.length; i += 2) {
    out.push([items[i]!.type.name, items[i]!.value, items[i + 1]!.type.name, items[i + 1]!.value]);
  }
  return out;
}

const WHERE = "@Subscribe('orders')";

describe('Link filters', () => {
  describe('on the wire', () => {
    it('amqp:properties-filter: AMQP field names as symbols, each value with its field type', () => {
      const created = new Date('2026-01-02T03:04:05.000Z');
      const set = buildFilterSet({
        properties: {
          subject: '&p:order.',
          content_type: 'application/xml',
          message_id: 42,
          creation_time: created,
          group_sequence: 7,
          user_id: null,
        },
      });
      const f = set['properties-filter'] as Typed;
      expect(f.descriptor!.value).toBe('amqp:properties-filter');
      expect(entriesOf(f)).toEqual([
        ['Sym8', 'subject', 'Str8', '&p:order.'],
        ['Sym8', 'content-type', 'Sym8', 'application/xml'],
        ['Sym8', 'message-id', 'SmallUlong', 42],
        ['Sym8', 'creation-time', 'Timestamp', created.getTime()],
        ['Sym8', 'group-sequence', 'SmallUint', 7],
        ['Sym8', 'user-id', 'Null', null],
      ]);
    });

    it('accepts the AMQP spelling of a property name too', () => {
      const f = buildFilterSet({ properties: { 'reply-to': 'x' } as never })['properties-filter'] as Typed;
      expect(entriesOf(f)[0]!.slice(0, 2)).toEqual(['Sym8', 'reply-to']);
    });

    it('amqp:application-properties-filter: string keys, values typed as rhea types them', () => {
      const set = buildFilterSet({ applicationProperties: { region: 'emea', amount: 120, express: true, ratio: 0.5 } });
      const f = set['application-properties-filter'] as Typed;
      expect(f.descriptor!.value).toBe('amqp:application-properties-filter');
      expect(entriesOf(f).map(([kt, k, , v]) => [kt, k, v])).toEqual([
        ['Str8', 'region', 'emea'],
        ['Str8', 'amount', 120],
        ['Str8', 'express', true],
        ['Str8', 'ratio', 0.5],
      ]);
    });

    it('amqp:sql-filter: the expression as a string', () => {
      const f = buildFilterSet({ sql: "h.priority > 4 AND p.subject LIKE 'order.%'" })['sql-filter'] as Typed;
      expect(f.descriptor!.value).toBe('amqp:sql-filter');
      expect(f.value).toBe("h.priority > 4 AND p.subject LIKE 'order.%'");
    });

    it('apache.org:no-local-filter:list: by its numeric code, as Qpid JMS sends it', () => {
      const f = buildFilterSet({ noLocal: true })['no-local'] as Typed;
      expect(Number(f.descriptor!.value)).toBe(0x468c00000003);
      expect(buildFilterSet({ noLocal: false })).toEqual({});
    });

    it('several filters go side by side, each under its own key', () => {
      const filter: AmqpFilters = { properties: { subject: 'a' }, applicationProperties: { b: 1 }, sql: 'c = 1', noLocal: true };
      expect(Object.keys(buildFilterSet(filter))).toEqual(['properties-filter', 'application-properties-filter', 'sql-filter', 'no-local']);
      expect(describeFilters(filter)).toEqual(['properties-filter', 'application-properties-filter', 'sql-filter', 'no-local']);
    });
  });

  describe('checked when the decorator is read', () => {
    it.each<[string, unknown, RegExp]>([
      ['an unknown option', { appProperties: { a: 1 } }, /unknown filter option\(s\) 'appProperties'/],
      ['an empty properties map', { properties: {} }, /filter.properties must be a non-empty map/],
      ['an unknown property', { properties: { subjet: 'x' } }, /'subjet' is not a standard property/],
      ['a number for a string property', { properties: { subject: 1 } }, /filter.properties.subject must be a string/],
      ['a string for group_sequence', { properties: { group_sequence: '1' } }, /must be an unsigned 32-bit integer/],
      ['a negative message_id', { properties: { message_id: -1 } }, /must be a string, a non-negative integer or a Buffer/],
      ['an empty application-properties map', { applicationProperties: {} }, /must be a non-empty map/],
      ['an object as application-property value', { applicationProperties: { a: { b: 1 } } }, /filter.applicationProperties.a must be/],
      ['NaN as application-property value', { applicationProperties: { a: Number.NaN } }, /filter.applicationProperties.a must be/],
      ['an empty SQL expression', { sql: '  ' }, /filter.sql must be a non-empty string/],
      ['a non-boolean noLocal', { noLocal: 'yes' }, /filter.noLocal must be a boolean/],
      ['a filter that is not an object', 'region = 1', /filter must be an object/],
    ])('refuses %s', (_, filter, message) => {
      expect(() => validateFilters(WHERE, filter as AmqpFilters)).toThrow(message);
    });

    it('accepts every filter written as documented', () => {
      expect(() =>
        validateFilters(WHERE, {
          properties: { subject: '&p:order.', content_type: 'application/xml', creation_time: new Date(), message_id: 'm1', user_id: Buffer.from('u') },
          applicationProperties: { region: 'emea', amount: 120, express: true, missing: null, when: new Date(), raw: Buffer.from('x') },
          sql: 'h.priority > 4',
          noLocal: true,
        }),
      ).not.toThrow();
      expect(() => validateFilters(WHERE, undefined)).not.toThrow();
    });
  });
});
