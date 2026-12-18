import type { Delivery, Message, MessageProperties } from 'rhea';

/** Internal: where on a stream queue a consumer should start reading.
 *  Currently always `'next'` (set by `@Subscribe`); kept as a type for
 *  possible future expansion via a dedicated `@SubscribeStream` decorator. */
export type StreamOffset = 'first' | 'last' | 'next' | number | Date;

/**
 * Retry timing policy applied on handler error before `maxDelivery` is
 * reached. **In 0.2.x only `'immediate'` is functional** — the other
 * variants are accepted by the type system but throw at boot with a clear
 * "not yet implemented" message. They are exposed now so consumer call
 * sites can be written against the final API today and start working
 * automatically in 0.3.x when client-side scheduled republish lands.
 *
 *   - `'immediate'` — the framework calls
 *     `delivery.modified({ delivery_failed: true })`. Re-delivery timing
 *     depends entirely on the broker: Artemis honours its `redelivery-delay`
 *     setting, RabbitMQ / Qpid redeliver as soon as they can.
 *   - `{ kind: 'fixed', delayMs }` — fixed delay between attempts. Will be
 *     implemented in 0.3.x via broker-specific scheduled republish.
 *   - `{ kind: 'exponential', initialMs, multiplier, maxMs }` — exponential
 *     backoff. Will be implemented in 0.3.x.
 */
export type RetryPolicy =
  | 'immediate'
  | { readonly kind: 'fixed'; readonly delayMs: number }
  | { readonly kind: 'exponential'; readonly initialMs: number; readonly multiplier: number; readonly maxMs: number };

/**
 * How a message body goes on the wire, and how a handler receives it.
 *
 *   - `'json'` (the default) — the broker's body codec: an AMQP string holding
 *     JSON on the way out ({@link JsonBodyCodec} unless `bodyCodec` replaces
 *     it), the decoded value on the way in.
 *   - `'text'` — a string, as it is. Sent as an AMQP string (`amqp-value`, a
 *     JMS `TextMessage`); received from an AMQP string, or from `data`
 *     sections read as UTF-8. Nothing is parsed or escaped: an XML document,
 *     CSV, a JSON text you want untouched.
 *   - `'binary'` — bytes, as they are. Sent as one `data` section (a JMS
 *     `BytesMessage`) from a `Buffer`, a `Uint8Array`, an `ArrayBuffer` or a
 *     string (UTF-8); received as a `Buffer`, from `data` sections (joined) or
 *     from an AMQP string or binary value.
 *
 * Text in a `data` section — what most non-JMS clients send, and what a broker
 * reads as XML or JSON by its content type — is `'binary'` with a
 * `contentType`: `{ format: 'binary', contentType: 'application/xml' }`.
 */
export type AmqpBodyFormat = 'json' | 'text' | 'binary';

/** Body options of a publish — per call (`emit`, `emitConfirmed`, `send`) or
 *  as the defaults of a destination (`@AmqpQueue`, `@AmqpTopic`,
 *  `AmqpDestinations`). A per-call value overrides the destination's. */
export interface AmqpBodyOptions {
  /** How the payload is written on the wire. Default `'json'`. See
   *  {@link AmqpBodyFormat}. */
  readonly format?: AmqpBodyFormat;
  /** Shorthand for `properties.content_type` — `'application/xml'`,
   *  `'text/plain; charset=utf-8'`, … An explicit `properties.content_type`
   *  wins over it. */
  readonly contentType?: string;
}

/** Options of `@AmqpQueue` / `@AmqpTopic` / `AmqpDestinations.queue|topic`:
 *  the body defaults of every publish through that handle. */
export type AmqpDestinationOptions = AmqpBodyOptions;

/**
 * Value a property filter compares with. A string may carry the `&p:` (prefix)
 * or `&s:` (suffix) modifier of the AMQP filter expressions:
 * `{ subject: '&p:orders.' }` matches every subject starting with `orders.`.
 * `null` matches a property whatever its value.
 */
export type AmqpFilterValue = string | number | boolean | Date | Buffer | null;

/**
 * Standard properties an `amqp:properties-filter` matches on, by their names
 * in `MessageProperties` (`message_id`, `content_type`, …). They go on the
 * wire under their AMQP names (`message-id`, `content-type`, …) and with the
 * type the field has: `content_type` / `content_encoding` as symbols,
 * `creation_time` / `absolute_expiry_time` as timestamps, `group_sequence` as
 * an unsigned int, `user_id` as binary.
 */
export type AmqpPropertiesFilter = {
  readonly [K in keyof MessageProperties]?: AmqpFilterValue;
};

/**
 * AMQP filters on a consumer's link, besides `selector`: the broker evaluates
 * them and delivers only the messages that pass **every** filter given (AND),
 * the selector included. Kalahari implements all four; see the broker matrix
 * in the README for the others.
 *
 * ```ts
 * @Subscribe('orders', {
 *   filter: {
 *     properties: { subject: '&p:order.' },                  // amqp:properties-filter
 *     applicationProperties: { region: 'emea' },            // amqp:application-properties-filter
 *     sql: "h.priority > 4 AND p.content_type = 'application/xml'", // amqp:sql-filter
 *     noLocal: true,                                        // apache.org:no-local-filter:list
 *   },
 * })
 * ```
 *
 * Like a selector, every filter must come back in the broker's attach: one it
 * leaves out is one it does not apply, and the consumer is stopped with an
 * `AmqpFilterError` rather than fed unfiltered messages. A filter the broker
 * refuses (`amqp:invalid-field`: a syntax error, a wrong type) stops it the
 * same way, with the broker's description.
 */
export interface AmqpFilters {
  /** `amqp:properties-filter` (`0x173`): equality on the standard properties,
   *  with `&p:` prefix and `&s:` suffix matching on strings. */
  readonly properties?: AmqpPropertiesFilter;
  /** `amqp:application-properties-filter` (`0x174`): equality on application
   *  properties, `&p:` / `&s:` on strings. */
  readonly applicationProperties?: Readonly<Record<string, AmqpFilterValue>>;
  /** `amqp:sql-filter` (`0x120`): the AMQP SQL dialect — `h.` names the
   *  header (`h.priority`), `p.` the properties (`p.subject`), anything else
   *  an application property. */
  readonly sql?: string;
  /** `apache.org:no-local-filter:list`: leave out the messages published on
   *  this consumer's own connection — an instance does not hear its own
   *  broadcasts. */
  readonly noLocal?: boolean;
}

/** Options for `@Consume(address, brokerName?, opts?)` — work-queue semantics
 *  (competing consumers, one message processed by exactly one consumer). */
export interface ConsumeOptions {
  /** Total delivery attempts before giving up. Must be ≥ 1. Default 1 (no
   *  retry). On error, the framework `delivery.modified({delivery_failed:true})`
   *  the message until `deliveryCount >= maxDelivery`, then applies `dlq`. */
  readonly maxDelivery?: number;
  /** Timing between retries. Default `'immediate'`. See {@link RetryPolicy}. */
  readonly retryPolicy?: RetryPolicy;
  /** On final failure (deliveryCount === maxDelivery), call `delivery.reject()`
   *  so the broker routes the message via its own DLX configuration (`true`),
   *  or `delivery.accept()` to drop silently (`false`). Default `false`.
   *  When `true`, ensure the queue's DLX is configured broker-side; otherwise
   *  the message is still dropped — the lib never publishes to a DLQ itself. */
  readonly dlq?: boolean;
  /** Per-receiver credit window — max in-flight unsettled messages.
   *  Default 100. */
  readonly maxWindow?: number;
  /**
   * Consumer-side filter: the broker hands this receiver only the messages
   * the expression matches. SQL-92 style over the message's application
   * properties — `region = 'eu' AND amount > 100`, `kind IN ('a', 'b')`,
   * `tag LIKE 'x%'`, `IS NULL` — the subset JMS selectors and AMQP SQL filter
   * expressions share. Sent as a filter on the receiver link, in the form the
   * peer understands (see the broker support matrix in the README).
   *
   * If the broker attaches the link without echoing the filter back — it
   * does not support it there — the library refuses to consume rather than
   * hand the handler unfiltered traffic: the receiver is closed and the cause
   * logged as an error. RabbitMQ filters on stream queues only, and echoes a
   * filter it then ignores elsewhere: there, a selector is accepted on
   * `@Subscribe` (a stream) and refused on `@Consume`.
   */
  readonly selector?: string;
  /**
   * How the handler receives the body. Default `'json'` (the broker's codec);
   * `'text'` hands it the body as a string, untouched, `'binary'` as a
   * `Buffer`. See {@link AmqpBodyFormat}. `@AmqpBody(format)` overrides it
   * for one parameter.
   */
  readonly format?: AmqpBodyFormat;
  /**
   * AMQP filters on the link, applied together with `selector` (AND): on the
   * standard properties, on application properties, an SQL expression, and
   * no-local. See {@link AmqpFilters}.
   */
  readonly filter?: AmqpFilters;
}

/** Options for `@Subscribe(address, brokerName?, opts?)` — topic / broadcast
 *  semantics via stream queues. `maxDelivery`, `retryPolicy` and `dlq` are
 *  omitted intentionally: streams don't redeliver via
 *  `modified(delivery_failed: true)` the way classic/quorum queues do, and
 *  they're append-only logs (no DLX semantics). Stream offset is hardcoded
 *  to `'next'` — only messages produced AFTER the subscriber connects are
 *  delivered, JMS-topic-like. */
export interface SubscribeOptions {
  /** Per-receiver credit window — max in-flight unsettled messages.
   *  Default 100. */
  readonly maxWindow?: number;
  /**
   * Consumer-side filter: the broker hands this receiver only the messages
   * the expression matches. SQL-92 style over the message's application
   * properties — `region = 'eu' AND amount > 100`, `kind IN ('a', 'b')`,
   * `tag LIKE 'x%'`, `IS NULL` — the subset JMS selectors and AMQP SQL filter
   * expressions share. Sent as a filter on the receiver link, in the form the
   * peer understands (see the broker support matrix in the README).
   *
   * If the broker attaches the link without echoing the filter back — it
   * does not support it there — the library refuses to consume rather than
   * hand the handler unfiltered traffic: the receiver is closed and the cause
   * logged as an error. RabbitMQ filters on stream queues only, and echoes a
   * filter it then ignores elsewhere: there, a selector is accepted on
   * `@Subscribe` (a stream) and refused on `@Consume`.
   */
  readonly selector?: string;
  /**
   * How the handler receives the body. Default `'json'` (the broker's codec);
   * `'text'` hands it the body as a string, untouched, `'binary'` as a
   * `Buffer`. See {@link AmqpBodyFormat}. `@AmqpBody(format)` overrides it
   * for one parameter.
   */
  readonly format?: AmqpBodyFormat;
  /**
   * AMQP filters on the link, applied together with `selector` (AND): on the
   * standard properties, on application properties, an SQL expression, and
   * no-local. See {@link AmqpFilters}.
   */
  readonly filter?: AmqpFilters;
  /**
   * Make the subscription **durable**, under this name: the broker keeps it —
   * and keeps queueing for it — while the subscriber is away, and hands the
   * backlog over when it comes back. Without it, a subscription lives as long
   * as its link, and what is published meanwhile is lost for it.
   *
   * The subscription is shared: every instance of the service attaches to the
   * same one and the broker load-balances it, so each message is processed
   * once per service rather than once per instance. On the wire it is the
   * AMQP JMS mapping of a shared durable subscription: link name = this name,
   * source `durable`, `expiry-policy: never`, capabilities `topic` + `shared`.
   *
   * The broker identifies it by the connection's container id (the broker
   * `name` — `'default'` in the single-broker form) and this name: make the
   * name unique per service, e.g. `'billing.orders'`. Shutting down detaches
   * the link and keeps the subscription; removing it is a broker-side
   * operation (delete its queue).
   *
   * Needs a broker that implements it on a broadcast address — Artemis
   * (multicast address), Qpid Broker-J (exchange). RabbitMQ streams do not
   * track a subscriber's position over AMQP 1.0: there, give each subscriber
   * its own queue bound to an exchange and consume it with `@Consume`.
   */
  readonly durable?: string;
}

/** Resolved options after defaults are applied by `@Consume` / `@Subscribe`.
 *  For topic subscriptions (`@Subscribe`), `maxDelivery` is `1` and `dlq` is
 *  `false` (retry/DLQ are no-ops on streams). `streamOffset` is set when the
 *  consumer is on a stream queue. */
export interface ResolvedConsumerOptions {
  readonly maxDelivery: number;
  readonly retryPolicy: RetryPolicy;
  readonly dlq: boolean;
  readonly maxWindow: number;
  readonly streamOffset?: StreamOffset;
  /** Consumer-side filter expression, see {@link ConsumeOptions.selector}. */
  readonly selector?: string;
  /** Durable subscription name, see {@link SubscribeOptions.durable}.
   *  `@Subscribe` only. */
  readonly durable?: string;
  /** How the handler receives the body, see {@link ConsumeOptions.format}. */
  readonly format?: AmqpBodyFormat;
  /** AMQP filters on the link, see {@link ConsumeOptions.filter}. */
  readonly filter?: AmqpFilters;
}

/** What `@Consume` / `@Subscribe` records on the method via
 *  `Reflect.defineMetadata`. `brokerName` is undefined when the decorator
 *  omits it — the explorer resolves to the lone broker (or throws if several
 *  are configured). `kind` lets the explorer distinguish the two flavours
 *  for clean logs and per-flavour validation. */
export interface ConsumerMetadata {
  readonly address: string;
  readonly brokerName?: string;
  readonly kind: 'consume' | 'subscribe';
  readonly options: ResolvedConsumerOptions;
}

/** Options accepted by publishers' `send()`. */
export interface SendOptions extends AmqpBodyOptions {
  /** Override the configured default for this call. */
  readonly timeoutMs?: number;
  /** Extra AMQP message properties (subject, content_type, …). `reply_to` and
   *  `correlation_id` are managed by the publisher and ignored if set here. */
  readonly properties?: Omit<MessageProperties, 'reply_to' | 'correlation_id'>;
  /** `application_properties` carried alongside the body. */
  readonly applicationProperties?: Record<string, unknown>;
}

/** Options accepted by publishers' `emit()`. */
export interface EmitOptions extends AmqpBodyOptions {
  readonly properties?: MessageProperties;
  readonly applicationProperties?: Record<string, unknown>;
}

/** Options accepted by publishers' `emitConfirmed()` — `emit()` options plus
 *  the guard delay, which only makes sense when someone waits for a verdict. */
export interface EmitConfirmedOptions extends EmitOptions {
  /** Override the broker's `confirmTimeoutMs` for this call. Covers the whole
   *  wait: getting credit on the link, then the broker's verdict. */
  readonly timeoutMs?: number;
}

/** Internal: what the consumer-explorer hands to the per-message router. */
export interface IncomingMessage {
  readonly address: string;
  readonly message: Message;
  readonly delivery: Delivery;
}

/** Parameter decorator kinds — each value identifies one `@Amqp*()` decorator
 *  and tells the dispatcher how to resolve the parameter at call time. */
export type AmqpParamKind =
  | 'BODY'
  | 'ADDRESS'
  | 'DELIVERY_COUNT'
  | 'HEADER'
  | 'PROPERTIES'
  | 'PROPERTY'
  | 'APP_PROPERTIES'
  | 'APP_PROPERTY'
  | 'SETTLER'
  | 'CONTEXT';

/** Per-parameter metadata stored on a `@Consume` / `@Subscribe` method by
 *  `@Amqp*()`. */
export interface AmqpParamMeta {
  readonly kind: AmqpParamKind;
  /** Optional key for `@AmqpProperty(name)` / `@AmqpAppProperty(name)`. */
  readonly key?: string;
  /** `@AmqpBody(format)`: overrides the consumer's `format` for this
   *  parameter. */
  readonly format?: AmqpBodyFormat;
}
