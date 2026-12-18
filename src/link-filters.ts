import rhea from 'rhea';
import type { AmqpFilters, AmqpFilterValue } from './amqp.types';

/**
 * The AMQP filters a consumer can put on its link besides a selector — the
 * OASIS AMQP Filter Expressions (`amqp:properties-filter`,
 * `amqp:application-properties-filter`, `amqp:sql-filter`) and the no-local
 * filter of the AMQP JMS mapping — checked when the decorator is read, and
 * encoded as the described types a filter set holds.
 *
 * Each goes in the source's filter set under its own key. The broker echoes
 * back, under the same keys, the filters it applies; one missing from its
 * attach is one it ignores (see `BrokerConnection.messages$`).
 */

/** Filter-set keys. The selector keeps its own (`jms-selector`, or
 *  `sql-filter` on RabbitMQ, which takes it as an SQL filter). */
export const FILTER_KEYS = {
  properties: 'properties-filter',
  applicationProperties: 'application-properties-filter',
  sql: 'sql-filter',
  noLocal: 'no-local',
} as const;

/** `apache.org:no-local-filter:list`, by its numeric code (0x0000468C:00000003),
 *  as Qpid JMS sends it. */
const NO_LOCAL_DESCRIPTOR = 0x468c00000003;
/** Qpid JMS's value for it — brokers read the descriptor only. */
const NO_LOCAL_VALUE = 'NoLocalFilter{}';

type PropertyType = 'message-id' | 'string' | 'symbol' | 'timestamp' | 'uint' | 'user-id';

/** The standard properties a properties filter can name: our (rhea's) name,
 *  its AMQP name on the wire, and its AMQP type. */
const PROPERTY_FIELDS: Record<string, { amqp: string; type: PropertyType }> = {
  message_id: { amqp: 'message-id', type: 'message-id' },
  user_id: { amqp: 'user-id', type: 'user-id' },
  to: { amqp: 'to', type: 'string' },
  subject: { amqp: 'subject', type: 'string' },
  reply_to: { amqp: 'reply-to', type: 'string' },
  correlation_id: { amqp: 'correlation-id', type: 'message-id' },
  content_type: { amqp: 'content-type', type: 'symbol' },
  content_encoding: { amqp: 'content-encoding', type: 'symbol' },
  absolute_expiry_time: { amqp: 'absolute-expiry-time', type: 'timestamp' },
  creation_time: { amqp: 'creation-time', type: 'timestamp' },
  group_id: { amqp: 'group-id', type: 'string' },
  group_sequence: { amqp: 'group-sequence', type: 'uint' },
  reply_to_group_id: { amqp: 'reply-to-group-id', type: 'string' },
};

const FILTER_OPTIONS = ['properties', 'applicationProperties', 'sql', 'noLocal'] as const;

/** `message_id`, or its AMQP spelling `message-id` — both name one field. */
function propertyField(key: string): { amqp: string; type: PropertyType } | undefined {
  return PROPERTY_FIELDS[key.replace(/-/g, '_')];
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && !(value instanceof Date) && !Buffer.isBuffer(value);
}

/** Why `value` cannot be compared with a property of type `type`, if it cannot. */
function propertyMismatch(type: PropertyType, value: unknown): string | undefined {
  if (value === null) return undefined;
  switch (type) {
    case 'string':
    case 'symbol':
      return typeof value === 'string' ? undefined : 'a string';
    case 'message-id':
      if (typeof value === 'string' || Buffer.isBuffer(value)) return undefined;
      return Number.isSafeInteger(value) && (value as number) >= 0 ? undefined : 'a string, a non-negative integer or a Buffer';
    case 'user-id':
      return typeof value === 'string' || Buffer.isBuffer(value) ? undefined : 'a string or a Buffer';
    case 'timestamp':
      return value instanceof Date || Number.isSafeInteger(value) ? undefined : 'a Date or milliseconds since the epoch';
    case 'uint':
      return Number.isInteger(value) && (value as number) >= 0 && (value as number) <= 0xffffffff ? undefined : 'an unsigned 32-bit integer';
  }
}

function isFilterValue(value: unknown): value is AmqpFilterValue {
  return value === null || typeof value === 'string' || typeof value === 'boolean' || (typeof value === 'number' && Number.isFinite(value)) || value instanceof Date || Buffer.isBuffer(value);
}

/**
 * Refuse, when the decorator is read, a filter that would mean something else
 * than written on the wire: an unknown option or property (a typo would
 * otherwise filter on nothing), a value of the wrong type, an empty map or
 * expression (no filter at all).
 */
export function validateFilters(where: string, filter: AmqpFilters | undefined): void {
  if (filter === undefined) return;
  if (!isPlainObject(filter)) throw new Error(`${where}: filter must be an object.`);
  const unknown = Object.keys(filter).filter((k) => !(FILTER_OPTIONS as ReadonlyArray<string>).includes(k));
  if (unknown.length > 0) {
    throw new Error(`${where}: unknown filter option(s) ${unknown.map((k) => `'${k}'`).join(', ')} (expected ${FILTER_OPTIONS.join(', ')}).`);
  }
  const { properties, applicationProperties, sql, noLocal } = filter;
  if (properties !== undefined) {
    if (!isPlainObject(properties) || Object.keys(properties).length === 0) {
      throw new Error(`${where}: filter.properties must be a non-empty map of standard properties.`);
    }
    for (const [key, value] of Object.entries(properties)) {
      const field = propertyField(key);
      if (!field) {
        throw new Error(`${where}: filter.properties: '${key}' is not a standard property (expected one of ${Object.keys(PROPERTY_FIELDS).join(', ')}).`);
      }
      const expected = propertyMismatch(field.type, value);
      if (expected) throw new Error(`${where}: filter.properties.${key} must be ${expected} or null.`);
    }
  }
  if (applicationProperties !== undefined) {
    if (!isPlainObject(applicationProperties) || Object.keys(applicationProperties).length === 0) {
      throw new Error(`${where}: filter.applicationProperties must be a non-empty map.`);
    }
    for (const [key, value] of Object.entries(applicationProperties)) {
      if (!isFilterValue(value)) {
        throw new Error(`${where}: filter.applicationProperties.${key} must be a string, a finite number, a boolean, a Date, a Buffer or null.`);
      }
    }
  }
  if (sql !== undefined && (typeof sql !== 'string' || sql.trim().length === 0)) {
    throw new Error(`${where}: filter.sql must be a non-empty string when set.`);
  }
  if (noLocal !== undefined && typeof noLocal !== 'boolean') {
    throw new Error(`${where}: filter.noLocal must be a boolean.`);
  }
}

/** True when `filter` asks the broker for anything. */
export function hasFilters(filter: AmqpFilters | undefined): boolean {
  return describeFilters(filter).length > 0;
}

/** True when `filter` holds a filter on the message content — everything but
 *  no-local, which is about who published it. */
export function hasContentFilters(filter: AmqpFilters | undefined): boolean {
  return filter?.properties !== undefined || filter?.applicationProperties !== undefined || filter?.sql !== undefined;
}

/** The names of the filters asked for — for logs. */
export function describeFilters(filter: AmqpFilters | undefined): string[] {
  if (!filter) return [];
  const keys: string[] = [];
  if (filter.properties !== undefined) keys.push(FILTER_KEYS.properties);
  if (filter.applicationProperties !== undefined) keys.push(FILTER_KEYS.applicationProperties);
  if (filter.sql !== undefined) keys.push(FILTER_KEYS.sql);
  if (filter.noLocal === true) keys.push(FILTER_KEYS.noLocal);
  return keys;
}

/** The filter-set entries for `filter`, keyed as the broker will echo them. */
export function buildFilterSet(filter: AmqpFilters | undefined): Record<string, unknown> {
  return Object.fromEntries(filterEntries(filter));
}

function filterEntries(filter: AmqpFilters | undefined): Array<[string, unknown]> {
  if (!filter) return [];
  const t = rhea.types;
  const entries: Array<[string, unknown]> = [];
  if (filter.properties !== undefined) {
    const items: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(filter.properties)) {
      const field = propertyField(key);
      if (field) items[field.amqp] = wrapPropertyValue(field.type, value as AmqpFilterValue);
    }
    // Keys are symbols: the field names of the properties section.
    entries.push([FILTER_KEYS.properties, t.wrap_described(t.wrap_map(items, t.wrap_symbol), 'amqp:properties-filter')]);
  }
  if (filter.applicationProperties !== undefined) {
    const items: Record<string, unknown> = {};
    for (const [key, value] of Object.entries(filter.applicationProperties)) items[key] = wrapValue(value);
    // Keys are strings, like the keys of the application-properties section.
    entries.push([FILTER_KEYS.applicationProperties, t.wrap_described(t.wrap_map(items, t.wrap_string), 'amqp:application-properties-filter')]);
  }
  if (filter.sql !== undefined) {
    entries.push([FILTER_KEYS.sql, t.wrap_described(filter.sql, 'amqp:sql-filter')]);
  }
  if (filter.noLocal === true) {
    entries.push([FILTER_KEYS.noLocal, t.wrap_described(NO_LOCAL_VALUE, NO_LOCAL_DESCRIPTOR)]);
  }
  return entries;
}

/** A filter value with the AMQP type of the property it is compared with. */
function wrapPropertyValue(type: PropertyType, value: AmqpFilterValue): unknown {
  const t = rhea.types;
  if (value === null) return t.wrap(null);
  switch (type) {
    case 'symbol':
      return t.wrap_symbol(value as string);
    case 'timestamp':
      return t.wrap_timestamp(value instanceof Date ? value.getTime() : (value as number));
    case 'uint':
      return t.wrap_uint(value as number);
    case 'message-id':
      // A Buffer is binary here: rhea's own message-id wrapper would make it a UUID.
      if (typeof value === 'number') return t.wrap_ulong(value);
      return wrapValue(value);
    default:
      return wrapValue(value);
  }
}

/** A filter value as rhea types it by default — strings as strings, Buffers
 *  as binary, Dates as timestamps, integers as the smallest int / long that
 *  holds them, other numbers as doubles. */
function wrapValue(value: AmqpFilterValue): unknown {
  return rhea.types.wrap(value);
}
