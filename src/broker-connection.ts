import { Logger } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import rhea from 'rhea';
import type { Connection, EventContext, Message, Receiver, Sender, Source } from 'rhea';
import { BehaviorSubject, EMPTY, Observable, ReplaySubject, Subject } from 'rxjs';
import { filter, take } from 'rxjs/operators';
import { AmqpConnectionError, AmqpFilterError, AmqpPublishError } from './amqp.errors';
import {
  failSpan,
  injectTraceContext,
  linkToCarriedContext,
  recordPublish,
  SpanKind,
  startClock,
  startMessagingSpan,
  withSpan,
} from './telemetry';
import type { ResolvedBrokerOptions } from './amqp.options';
import type { AmqpBodyFormat, AmqpFilters, IncomingMessage, StreamOffset } from './amqp.types';
import { type AmqpBodyCodec, defaultBodyCodec } from './body-codec';
import { decodeBody, encodeBody } from './body-format';
import { buildFilterSet, describeFilters, hasContentFilters, hasFilters } from './link-filters';
import { toRheaConnectOptions } from './connection-options';
import { normalizeIncoming, toRheaOutgoing } from './rhea-adapter';
import type { ExpectedDestination } from './topology-manifest';
import type { Span } from '@opentelemetry/api';

/** Brand reported by the peer in its AMQP Open frame `properties.product`
 *  field. Used for diagnostics and to gate broker-specific features
 *  (delayed redelivery in 0.3.x). `'unknown'` means we couldn't recognise
 *  the product string — falls back to AMQP-standard behaviour everywhere. */
export type BrokerBrand = 'rabbitmq' | 'artemis' | 'qpid' | 'unknown';

/**
 * Link errors that retrying cannot fix: the topology or the permissions are
 * wrong broker-side. Everything else (a dropped connection, an internal error)
 * stays on the normal retry path.
 */
const PERMANENT_LINK_CONDITIONS = new Set([
  'amqp:not-found',
  'amqp:unauthorized-access',
  'amqp:not-allowed',
]);

/** The four AMQP 1.0 delivery outcomes a publisher can be told about.
 *  `'accepted'` is the only success: every target queue took the message
 *  (on a quorum queue, a majority of replicas wrote it to disk). */
type DeliveryOutcome = 'accepted' | 'released' | 'rejected' | 'modified';

/** One caller blocked on `publishConfirmed()`, waiting for the broker's
 *  verdict on a single delivery. */
interface PendingConfirm {
  /** User-facing address — what the error message quotes (not the
   *  broker-specific form `toBrokerAddress` produces). */
  readonly address: string;
  /** The link the delivery went out on, so a `sender_error` can fail exactly
   *  the callers that link was carrying. */
  readonly sender: Sender;
  /** Resolve the caller: no argument completes it, an error fails it. */
  readonly settle: (error?: AmqpPublishError) => void;
}

/**
 * Low-level rhea wrapper for **one** broker. Owns the single AMQP 1.0
 * Connection, the receiver on the shared reply stream (filtered by a
 * per-process correlation prefix), a per-address sender pool, and the
 * body codec used to (de)serialise message bodies on this broker.
 *
 * Topology is fully static — declared broker-side, no Management API call
 * at runtime. `start()` opens the connection; rhea handles reconnects
 * transparently. The instance is constructed by `BrokerRegistry` — not a
 * NestJS provider on its own.
 */
export class BrokerConnection {
  private readonly logger: Logger;

  private connection?: Connection;
  private replyReceiver?: Receiver;
  private readonly senders = new Map<string, Sender>();

  /** Why the reply stream is unusable, once a permanent failure has been seen.
   *  Sticky for the life of the process: the cause is broker-side topology or
   *  permissions, and re-attaching costs a session — a channel — every time. */
  private replyStreamFailure?: string;
  /** Addresses whose link the broker refused for a reason retrying cannot fix,
   *  with the description. Cleared on every `connection_open`: a fresh
   *  connection deserves a fresh attempt, and the topology may have been
   *  declared in the meantime. */
  private readonly unusableAddresses = new Map<string, string>();

  /** In-flight confirmed publishes, keyed by `<broker address>#<delivery id>`
   *  — the correlation the broker's disposition frames carry back. An entry
   *  exists only between `sender.send()` and the verdict (or the caller
   *  unsubscribing); `emit()` never registers one. */
  private readonly pendingConfirms = new Map<string, PendingConfirm>();
  /** Every in-flight confirmed publish, including those still waiting for
   *  credit on their link (no delivery id yet). Lets a `disconnected` or a
   *  shutdown fail them all rather than leave callers hanging. */
  private readonly inFlightConfirms = new Set<PendingConfirm>();

  private brandDetected: BrokerBrand = 'unknown';
  private brandProduct?: string;
  private brandVersion?: string;

  /** Per-process correlation prefix. Reply messages whose `correlation_id`
   *  does not start with `${replyPrefix}:` belong to another instance and are
   *  accept-and-dropped (the stream offset advances). Generated once at
   *  construction; stable across reconnects. */
  readonly replyPrefix = randomUUID();

  /** Emits true on `connection_open`, false on `disconnected`. Seeded false. */
  private readonly connectedSubject = new BehaviorSubject<boolean>(false);
  /** The reply-to address (the static stream). Emitted once on first
   *  `connection_open`. Never emits if no reply stream is configured. */
  private readonly replyAddressSubject = new ReplaySubject<string>(1);
  /** Reply messages addressed to *this* process (filtered by prefix in the
   *  receiver's `message` handler). The publisher correlates each entry by
   *  `correlation_id` to route to the right pending Subject. */
  private readonly repliesSubject = new Subject<IncomingMessage>();

  readonly connected$ = this.connectedSubject.asObservable();
  readonly replyToAddress$ = this.replyAddressSubject.asObservable();
  readonly replies$ = this.repliesSubject.asObservable();

  private readonly codec: AmqpBodyCodec;

  /** Destinations this broker is expected to consume from — populated by
   *  `AmqpConsumerExplorer.wire` for each `@Consume` / `@Subscribe`. Drives
   *  the topology manifest output. */
  private readonly expectedDestinations: ExpectedDestination[] = [];

  constructor(readonly options: ResolvedBrokerOptions) {
    this.logger = new Logger(`${BrokerConnection.name}:${options.name}`);
    this.codec = options.bodyCodec ?? defaultBodyCodec;
  }

  /** Register an address the consumer-explorer wired to this broker. Called
   *  once per `@Consume` / `@Subscribe` at module init, before any connection
   *  attempt. */
  registerExpectedDestination(d: ExpectedDestination): void {
    this.expectedDestinations.push(d);
  }

  /** Snapshot of the destinations registered so far. Used by the topology
   *  manifest emitter. */
  getExpectedDestinations(): ReadonlyArray<ExpectedDestination> {
    return this.expectedDestinations;
  }

  /** Brand detected on the peer's Open frame. `'unknown'` until the first
   *  `connection_open` fires (or if the peer doesn't advertise `product`). */
  get brand(): BrokerBrand {
    return this.brandDetected;
  }

  /** Set when the configured reply stream turned out to be unusable — a
   *  missing queue, a permission denied. `send()` then fails immediately with
   *  this reason instead of waiting out its timeout. */
  get replyStreamUnavailable(): string | undefined {
    return this.replyStreamFailure;
  }

  /** Raw product string from the peer's Open frame, if any. */
  get peerProduct(): string | undefined {
    return this.brandProduct;
  }

  /** Raw version string from the peer's Open frame, if any. */
  get peerVersion(): string | undefined {
    return this.brandVersion;
  }

  /** Encode a JS value for the wire: with the broker's body codec for
   *  `'json'` (the default), as it is for `'text'` and `'binary'`. */
  encodeBody(value: unknown, format?: AmqpBodyFormat): unknown {
    return encodeBody(this.codec, value, format);
  }

  /** Decode an incoming body: with the broker's body codec for `'json'` (the
   *  default), as a string for `'text'`, as a Buffer for `'binary'`. */
  decodeBody(body: unknown, format?: AmqpBodyFormat): unknown {
    return decodeBody(this.codec, body, format);
  }

  /** Open the connection. Called by `BrokerRegistry.onModuleInit`. */
  start(): void {
    if (!this.options.enabled) {
      this.logger.log('AMQP disabled (enabled=false) — broker inactive; send/emit/consumers are no-ops');
      return;
    }
    const conn = rhea.connect(toRheaConnectOptions(this.options));
    this.connection = conn;

    conn.on('connection_open', () => {
      // A new connection is a new chance: an address refused a moment ago may
      // have been declared broker-side since.
      this.unusableAddresses.clear();
      this.detectBrand(conn);
      this.logger.log(
        `connection_open to ${this.options.url}${this.brandProduct ? ` (peer: ${this.brandProduct}${this.brandVersion ? ` ${this.brandVersion}` : ''})` : ''}`,
      );
      this.connectedSubject.next(true);
      if (this.options.replyStreamAddress) this.openReplyReceiver(conn);
    });
    conn.on('disconnected', () => {
      this.logger.warn(`disconnected — rhea will retry (limit=${this.options.reconnectLimit})`);
      this.connectedSubject.next(false);
      // Verdicts for deliveries that were in flight will never come back:
      // the session is gone with its delivery ids. Fail those callers now.
      this.failAllConfirms(
        'disconnected',
        `the connection to broker '${this.options.name}' dropped before the broker confirmed the delivery`,
      );
    });
    conn.on('connection_close', () => this.logger.log('connection_close'));
    conn.on('connection_error', (ctx) => {
      this.logger.error(`connection_error: ${describeAmqpError(extractAmqpError(ctx))}`);
    });
    conn.on('error', (ctx) => {
      this.logger.warn(`error event: ${describeAmqpError(extractAmqpError(ctx))}`);
    });
  }

  /**
   * Observable of incoming messages on `address`. Subscribing opens a receiver,
   * unsubscribing closes it. Waits for connection-open before opening — so safe
   * to subscribe immediately at module init even if the broker is still down.
   *
   * `opts.streamOffset` positions the consumer on a stream queue via the
   * `rabbitmq:stream-offset-spec` filter. No effect on classic/quorum queues.
   *
   * `opts.selector` asks the broker to filter (see {@link selectorFilterFor}).
   * A broker that attaches the link without echoing the filter back does not
   * apply it: the receiver is then closed and the Observable errors, because
   * handing the handler unfiltered traffic would be worse than consuming
   * nothing.
   *
   * `opts.durable` attaches as a shared durable subscription of that name.
   * Unsubscribing then **detaches** the link instead of closing it: a close
   * tells the broker to delete the subscription, a detach keeps it — and keeps
   * it queueing — until the subscriber comes back.
   */
  messages$(address: string, opts: ReceiverRequest): Observable<IncomingMessage> {
    if (!this.options.enabled) return EMPTY;
    return new Observable<IncomingMessage>((subscriber) => {
      let receiver: Receiver | undefined;
      const ready = this.connected$.pipe(
        filter((c) => c),
        take(1),
      );
      const sub = ready.subscribe(() => {
        const conn = this.connection;
        if (!conn) {
          subscriber.error(new AmqpConnectionError(`AMQP connection '${this.options.name}' vanished`));
          return;
        }
        const filtered = opts.selector !== undefined || hasFilters(opts.filter);
        const refusal = this.unsupportedFilters(address, opts);
        if (refusal) {
          this.logger.error(refusal.message);
          subscriber.error(refusal);
          return;
        }
        if (opts.durable !== undefined && this.brandDetected === 'rabbitmq') {
          this.logger.warn(`durable subscription '${opts.durable}' on '${address}': RabbitMQ does not track a subscriber's position on a stream over AMQP 1.0 — ` + `messages published while it is away will NOT be replayed. Give the subscriber its own queue bound to an exchange and consume it with @Consume.`);
        }
        const filters = {
          ...(opts.streamOffset !== undefined && this.streamOffsetFilterFor(opts.streamOffset, address)),
          ...(opts.selector !== undefined && this.selectorFilterFor(opts.selector)),
          ...buildFilterSet(opts.filter),
        };
        const source: Parameters<Connection['open_receiver']>[0] = {
          ...(opts.durable !== undefined && { name: opts.durable }),
          source: {
            address: this.toBrokerAddress(address),
            ...(Object.keys(filters).length > 0 && { filter: filters }),
            ...(opts.durable !== undefined && durableSubscriptionSource()),
          },
          autoaccept: false,
          credit_window: opts.creditWindow,
        };
        receiver = conn.open_receiver(source);
        const current = receiver;
        let stopped = false;
        const stop = (err: AmqpFilterError): void => {
          if (stopped) return;
          stopped = true;
          this.logger.error(err.message);
          if (current.is_open()) current.close();
          subscriber.error(err);
        };
        current.on('receiver_open', () => {
          if (!filtered) {
            this.logger.debug(`receiver_open '${address}'`);
            return;
          }
          if (!hasRemoteSource(current)) {
            // An attach without a source is how a broker refuses a link: the
            // detach carrying the reason follows (AMQP 1.0, 2.6.3). Judge on
            // that reason, not on the filters this empty attach cannot echo.
            this.logger.debug(`receiver '${address}' attached without a source — the broker is refusing the link`);
            return;
          }
          const missing = this.unappliedFilters(current, filters);
          if (missing.length === 0) {
            // What the broker says it applies — the attach echoes the filter set.
            this.logger.log(`receiver '${address}' attached, filters applied by the broker: ${Object.keys(echoedFilters(current)).join(', ')}`);
            return;
          }
          stop(
            new AmqpFilterError(
              address,
              'not-applied',
              `the broker attached '${address}' without ${describeRequested(opts)} (filter ${missing.map((k) => `'${k}'`).join(', ')} not echoed back) — ` +
                `it does not filter there, so this consumer is stopped rather than fed unfiltered messages`,
              missing,
            ),
          );
        });
        current.on('message', (ctx) => {
          if (!ctx.message || !ctx.delivery) return;
          subscriber.next({ address, message: normalizeIncoming(ctx.message), delivery: ctx.delivery });
        });
        current.on('receiver_error', (ctx) => {
          const err = extractAmqpError(ctx);
          const { condition, description } = amqpErrorFields(err);
          if (filtered && condition === 'amqp:invalid-field') {
            // The broker read the filters and refused them — a syntax error in
            // an expression, a value of the wrong type. Retrying cannot help.
            stop(
              new AmqpFilterError(
                address,
                'refused',
                `the broker refused ${describeRequested(opts)} on '${address}': ${describeAmqpError(err)}`,
                Object.keys(filters),
                condition,
                description,
              ),
            );
            return;
          }
          this.logger.warn(`receiver_error '${address}': ${describeAmqpError(err)}`);
        });
      });
      return () => {
        sub.unsubscribe();
        if (!receiver?.is_open()) return;
        if (opts.durable !== undefined) receiver.detach();
        else receiver.close();
      };
    });
  }

  /**
   * The filters the broker left out of its attach. AMQP 1.0 has the
   * receiving end echo the filters it actually applies; one that is missing
   * was not understood, and a filter the broker ignores is a consumer that
   * silently gets everything (RabbitMQ does exactly that with a JMS selector).
   */
  private unappliedFilters(receiver: Receiver, requested: Record<string, unknown>): string[] {
    const echoed = echoedFilters(receiver);
    return Object.keys(requested).filter((key) => !(key in echoed));
  }

  /**
   * Filters this broker is known to accept and then not honour — refused
   * before attaching, because the echo check cannot catch them.
   *
   * RabbitMQ filters on stream queues only — and, measured on 4.4, echoes a
   * filter back on a quorum queue all the same while delivering everything.
   * So a filter on the content outside a stream (any `@Consume`) is refused
   * up front. A selector and an SQL filter together would be two SQL filters
   * there (the selector is sent as one): refused too, rather than guessing
   * which one it keeps.
   */
  private unsupportedFilters(address: string, opts: ReceiverRequest): AmqpFilterError | undefined {
    if (this.brandDetected !== 'rabbitmq') return undefined;
    const content = opts.selector !== undefined || hasContentFilters(opts.filter);
    if (content && opts.streamOffset === undefined) {
      return new AmqpFilterError(
        address,
        'unsupported',
        `${describeRequested(opts)} on '${address}' refused: RabbitMQ applies filters on stream queues only ` +
          `(@Subscribe), and accepts then ignores them on other queues — this consumer would get every message`,
        describeFilters(opts.filter),
      );
    }
    if (opts.selector !== undefined && opts.filter?.sql !== undefined) {
      return new AmqpFilterError(
        address,
        'unsupported',
        `selector and filter.sql on '${address}' refused: RabbitMQ takes the selector as an amqp:sql-filter already — ` +
          `combine both expressions in one (with AND)`,
        ['sql-filter'],
      );
    }
    return undefined;
  }

  /**
   * Open a receiver with manual credit control (`credit_window: 0`) on
   * `address`. Used by `DlqBrowserService` to drain N messages at a time.
   * Caller is responsible for `add_credit`, settling each delivery, and
   * closing the receiver. Returns `undefined` if AMQP is disabled or the
   * connection isn't open yet (caller should retry on `connected$`).
   */
  openManualReceiver(address: string): Receiver | undefined {
    if (!this.options.enabled) return undefined;
    const conn = this.connection;
    if (!conn?.is_open()) return undefined;
    return conn.open_receiver({
      source: { address: this.toBrokerAddress(address) },
      autoaccept: false,
      credit_window: 0,
    });
  }

  /**
   * Publish `message` on `address`. Sender pooled per-address. Fire-and-forget
   * at this layer: if the broker is disabled or not connected, the call is
   * logged and dropped, and we return `false` so the caller can fall back to
   * another transport (in-process bus, local store-and-forward, retry queue,
   * …). Returns `true` once the message has been handed off to rhea's sender
   * — this is a "local emit", not a broker-side ack (the broker may still
   * reject the message later; that surfaces as a sender `rejected` event in
   * the logs). Reply correlation is the publisher's concern, not this
   * method's.
   */
  publish(address: string, message: Message): boolean {
    if (!this.options.enabled) return false;
    const startedAt = startClock();
    const conn = this.connection;
    // Resolved once and handed to both the span and the metric: they reported
    // different labels for one queue when each derived it on its own.
    const reported = this.toUserAddress(address);
    const { message: outgoing, span } = this.prepareOutgoing(reported, message);
    const measure = (errorType?: string): void =>
      recordPublish({ address: reported, brand: this.brandDetected, startedAt, errorType });
    if (!conn?.is_open()) {
      this.logger.warn(`publish to '${address}' dropped — connection not open`);
      failSpan(span, 'unsent');
      measure('unsent');
      return false;
    }
    const brokerAddress = this.toBrokerAddress(address);
    const refused = this.unusableAddresses.get(brokerAddress);
    if (refused !== undefined) {
      // Logged loudly when the link first failed; at debug here so a publish
      // loop doesn't drown the reason that matters.
      this.logger.debug(`publish to '${address}' dropped — ${refused}`);
      failSpan(span, 'unsent');
      measure('unsent');
      return false;
    }
    const sender = this.getOrCreateSender(conn, brokerAddress);
    sender.send(toRheaOutgoing(outgoing));
    span.end();
    measure();
    return true;
  }

  /**
   * Clone the outgoing message's `application_properties`, put the current
   * trace context in them, and open the PRODUCER span for this publish.
   *
   * The clone matters: injecting into the object the application handed us
   * would leak a `traceparent` into the next publish that reuses it. And a
   * message that **already** carries a context — a DLQ replay, above all —
   * keeps it and gets a span link instead, so a dead letter stays correlated
   * with the publication that produced it.
   *
   * `reported` is the address telemetry names — the caller resolves it once,
   * from the one that goes on the wire, so the span and the metric cannot
   * disagree about a queue the way they did in 1.3.0.
   */
  private prepareOutgoing(reported: string, message: Message): { message: Message; span: Span } {
    const carrier: Record<string, unknown> = { ...(message.application_properties ?? {}) };
    const carried = linkToCarriedContext(carrier);
    const span = startMessagingSpan({
      address: reported,
      brand: this.brandDetected,
      operationName: 'send',
      operationType: 'send',
      kind: SpanKind.PRODUCER,
      messageId: message.properties?.message_id,
      conversationId: message.properties?.correlation_id,
      links: carried ? [carried] : undefined,
    });
    // Injected with the span active, so a consumer's `process` span becomes a
    // child of this publish rather than of whatever triggered it.
    if (!carried) withSpan(span, undefined, () => injectTraceContext(carrier));
    // No SDK registered → nothing was written → leave the message untouched
    // rather than add an empty map section to the wire.
    if (Object.keys(carrier).length === 0) return { message, span };
    return { message: { ...message, application_properties: carrier }, span };
  }

  /**
   * Publish `message` on `address` and report what the broker did with it.
   * Same sender pool as {@link publish} — the difference is that the
   * `Delivery` is kept and correlated with the broker's disposition frame.
   *
   * The returned Observable is cold (each subscription publishes once, like
   * `send()`), emits a single `void` and completes on `accepted`, and errors
   * with an {@link AmqpPublishError} on anything else: `released` (no queue
   * matched), `rejected`, `modified`, a link failure, a disconnect, or a
   * broker that is disabled / not connected. It never errors on time by
   * itself — the guard delay belongs to the caller (`BrokerPublisher`
   * applies the broker's `confirmTimeoutMs`).
   *
   * When the link has no credit yet the message is **not** handed to rhea:
   * it would go out later, after the caller was already told the publish
   * failed. We wait for the link's `sendable` event instead, so a failed
   * confirm always means nothing was published.
   */
  publishConfirmed(address: string, message: Message): Observable<void> {
    return new Observable<void>((subscriber) => {
      if (!this.options.enabled) {
        subscriber.error(
          new AmqpPublishError(address, 'unsent', `broker '${this.options.name}' is disabled (enabled=false)`),
        );
        return;
      }
      // One span per subscription — each subscription publishes once. It stays
      // open until the broker's verdict, so its duration is the confirm
      // latency, not the handoff to rhea.
      const startedAt = startClock();
      const reported = this.toUserAddress(address);
      const { message: outgoing, span } = this.prepareOutgoing(reported, message);
      let spanOpen = true;
      const closeSpan = (errorType?: string, err?: unknown): void => {
        if (!spanOpen) return;
        spanOpen = false;
        if (errorType) failSpan(span, errorType, err);
        else span.end();
        // Measured at the same instant as the span: for a confirmed publish
        // that is the broker's verdict, so the histogram is confirm latency
        // and `error.type` is the outcome people alert on.
        recordPublish({ address: reported, brand: this.brandDetected, startedAt, errorType });
      };

      const conn = this.connection;
      if (!conn?.is_open()) {
        closeSpan('unsent');
        subscriber.error(
          new AmqpPublishError(address, 'unsent', `the connection to broker '${this.options.name}' is not open`),
        );
        return;
      }
      const brokerAddress = this.toBrokerAddress(address);
      const refused = this.unusableAddresses.get(brokerAddress);
      if (refused !== undefined) {
        closeSpan('unsent');
        subscriber.error(new AmqpPublishError(address, 'unsent', refused));
        return;
      }
      const sender = this.getOrCreateSender(conn, brokerAddress);
      const pending: PendingConfirm = {
        address,
        sender,
        settle: (error?: AmqpPublishError) => {
          closeSpan(error?.outcome, error);
          if (subscriber.closed) return;
          if (error) {
            subscriber.error(error);
            return;
          }
          subscriber.next();
          subscriber.complete();
        },
      };
      this.inFlightConfirms.add(pending);

      let key: string | undefined;
      const send = (): void => {
        const delivery = sender.send(toRheaOutgoing(outgoing));
        if (delivery?.id === undefined) {
          // rhea always allocates one; without it there is nothing to
          // correlate the verdict with, so say so rather than hang.
          pending.settle(
            new AmqpPublishError(
              address,
              'unsent',
              'rhea returned a delivery without an id — the broker verdict cannot be correlated',
            ),
          );
          return;
        }
        key = confirmKey(brokerAddress, delivery.id);
        this.pendingConfirms.set(key, pending);
      };

      let onSendable: ((ctx: EventContext) => void) | undefined;
      if (sender.sendable()) {
        send();
      } else {
        // Normal right after attach: the broker's first flow frame is a
        // round-trip away. Also covers broker-side flow control.
        this.logger.debug(`publishConfirmed '${address}' — waiting for credit on the link`);
        onSendable = () => {
          onSendable = undefined;
          send();
        };
        sender.once('sendable', onSendable);
      }

      return () => {
        // Left without a verdict: inside the library that is the confirm
        // timeout (the only thing that unsubscribes); user code cancelling a
        // pending publish lands here too, which reads the same on a trace.
        closeSpan('timeout');
        if (onSendable) sender.removeListener('sendable', onSendable);
        if (key !== undefined) this.pendingConfirms.delete(key);
        this.inFlightConfirms.delete(pending);
      };
    });
  }

  stop(): void {
    if (!this.options.enabled) return;
    this.logger.log('shutting down');
    this.failAllConfirms('unsent', `broker '${this.options.name}' is shutting down`);
    this.senders.forEach((sender) => {
      if (sender.is_open()) sender.close();
    });
    this.senders.clear();
    if (this.replyReceiver?.is_open()) this.replyReceiver.close();
    // Stopped whether or not it is open right now. A connection that is
    // between two reconnect attempts is not "open", and leaving it alone kept
    // rhea reconnecting forever after shutdown — the process never exited
    // while the broker was unreachable or refused us (a bad certificate, say).
    // Reconnection goes off first: a local close alone does not stop rhea from
    // scheduling the next attempt when the connection never got established.
    const conn = this.connection;
    if (conn) {
      conn.set_reconnect(false);
      if (!conn.is_closed()) conn.close();
    }
    this.connectedSubject.complete();
    this.replyAddressSubject.complete();
    this.repliesSubject.complete();
  }

  private openReplyReceiver(conn: Connection): void {
    if (this.replyReceiver?.is_open()) return;
    const replyStream = this.options.replyStreamAddress;
    if (!replyStream) return;
    // Already known unusable: re-attaching would fail the same way, and each
    // attempt opens a session the broker never gets back. That loop is what
    // exhausts the channel numbers and kills the connection for good.
    if (this.replyStreamFailure) return;
    const address = this.toBrokerAddress(replyStream);
    // Subscribe to the broadcast reply stream starting at the most recent
    // offset (`next` = only messages produced AFTER our attach). A reconnect
    // re-opens with `next` again — replies that arrived during the gap are
    // lost; the calling `send()` times out (acceptable).
    const receiver = conn.open_receiver({
      source: { address, ...withFilters(this.streamOffsetFilterFor('next', replyStream)) },
      autoaccept: false,
      credit_window: 100,
    });
    this.replyReceiver = receiver;
    const prefixMatch = `${this.replyPrefix}:`;
    receiver.on('receiver_open', () => {
      this.logger.log(`reply receiver attached: ${address} (prefix=${this.replyPrefix})`);
      this.replyAddressSubject.next(address);
    });
    receiver.on('message', (ctx) => {
      if (!ctx.message || !ctx.delivery) return;
      const message = normalizeIncoming(ctx.message);
      const corrId = message.properties?.correlation_id;
      if (typeof corrId !== 'string' || !corrId.startsWith(prefixMatch)) {
        ctx.delivery.accept();
        return;
      }
      this.repliesSubject.next({ address, message, delivery: ctx.delivery });
    });
    receiver.on('receiver_error', (ctx) => {
      if (this.giveUpOnReplyStream(replyStream, extractAmqpError(ctx), receiver)) return;
      this.logger.warn(`reply receiver_error: ${describeAmqpError(extractAmqpError(ctx))}`);
    });
    receiver.on('receiver_close', (ctx) => {
      const err = extractAmqpError(ctx);
      if (!err) return;
      if (this.giveUpOnReplyStream(replyStream, err, receiver)) return;
      this.logger.warn(`reply receiver closed by peer: ${describeAmqpError(err)}`);
    });
  }

  /**
   * Record a reply stream the broker will never hand over — a missing queue, a
   * permission denied — and stop trying.
   *
   * Retrying is not just useless here, it is destructive: the failed attach
   * takes the session down with it, rhea reconnects, we re-attach, and each
   * turn of that loop consumes a channel number. RabbitMQ allows 64 per
   * connection, so a misconfigured reply stream would take the service from
   * healthy to permanently disconnected in about a second, behind a wall of
   * warnings. One explicit error and a definitive stop are far more useful.
   *
   * Returns true when it has taken charge of the error.
   */
  private giveUpOnReplyStream(replyStream: string, err: unknown, receiver: Receiver): boolean {
    const { condition } = amqpErrorFields(err);
    if (!condition || !PERMANENT_LINK_CONDITIONS.has(condition)) return false;
    if (this.replyStreamFailure) return true;
    this.replyStreamFailure = describeAmqpError(err);
    this.logger.error(
      `reply stream '${replyStream}' is unusable: ${this.replyStreamFailure}. ` +
        `This is a topology problem, not a network one — declare it broker-side (a stream queue) and restart. ` +
        `send() now fails immediately instead of retrying; emit(), emitConfirmed() and consumers are unaffected.`,
    );
    if (receiver.is_open()) receiver.close();
    this.replyReceiver = undefined;
    return true;
  }

  private getOrCreateSender(conn: Connection, address: string): Sender {
    const existing = this.senders.get(address);
    if (existing?.is_open()) return existing;
    // `treat_modified_as_released: false` stops rhea from re-dispatching a
    // `modified` outcome as `released` (its default), so the four AMQP
    // outcomes map one-to-one onto the events below.
    const sender = conn.open_sender({ target: { address }, treat_modified_as_released: false });
    sender.on('sender_open', () => this.logger.debug(`sender_open '${address}'`));
    sender.on('sender_error', (ctx) => {
      const err = extractAmqpError(ctx);
      this.logger.warn(`sender_error '${address}': ${describeAmqpError(err)}`);
      // A link that fails (unknown address, revoked permission, …) will never
      // produce a verdict for what it was carrying — fail those callers now
      // rather than make them sit out the confirm timeout.
      this.failConfirmsOnSender(sender, `the link to '${address}' failed: ${describeAmqpError(err)}`, err);
      // And when the refusal is one retrying cannot fix, stop re-attaching:
      // the pooled sender is dead, so every later publish would open a fresh
      // session — a channel each — until the broker cuts the connection.
      const { condition } = amqpErrorFields(err);
      if (condition && PERMANENT_LINK_CONDITIONS.has(condition)) {
        this.unusableAddresses.set(address, describeAmqpError(err));
        this.senders.delete(address);
        if (sender.is_open()) sender.close();
      }
    });
    // The four delivery outcomes. Only `accepted` means the broker took
    // responsibility for the message; `released` (nothing matched the routing
    // key) is the quiet failure that used to go unnoticed, hence the warn.
    sender.on('accepted', (ctx) => this.settleConfirm(address, ctx, 'accepted'));
    sender.on('released', (ctx) => {
      this.logger.warn(`message released on '${address}' — the broker routed it to no queue`);
      this.settleConfirm(address, ctx, 'released');
    });
    sender.on('rejected', (ctx) => {
      this.logger.warn(`message rejected on '${address}': ${describeAmqpError(extractAmqpError(ctx))}`);
      this.settleConfirm(address, ctx, 'rejected');
    });
    sender.on('modified', (ctx) => {
      this.logger.warn(`message modified on '${address}': ${describeAmqpError(extractAmqpError(ctx))}`);
      this.settleConfirm(address, ctx, 'modified');
    });
    this.senders.set(address, sender);
    return sender;
  }

  /** Route one delivery outcome to the caller waiting on it, if any. A
   *  delivery nobody awaits (every `emit()`) simply has no entry. */
  private settleConfirm(brokerAddress: string, ctx: EventContext, outcome: DeliveryOutcome): void {
    const id = ctx.delivery?.id;
    if (id === undefined) return;
    const pending = this.pendingConfirms.get(confirmKey(brokerAddress, id));
    if (!pending) return;
    if (outcome === 'accepted') {
      pending.settle();
      return;
    }
    const err = extractAmqpError(ctx);
    const { condition, description } = amqpErrorFields(err);
    pending.settle(new AmqpPublishError(pending.address, outcome, outcomeReason(outcome, err), condition, description));
  }

  /** Fail every confirmed publish riding on `sender` — used when the link
   *  itself breaks. */
  private failConfirmsOnSender(sender: Sender, reason: string, err: unknown): void {
    const { condition, description } = amqpErrorFields(err);
    for (const pending of [...this.inFlightConfirms]) {
      if (pending.sender !== sender) continue;
      pending.settle(new AmqpPublishError(pending.address, 'unsent', reason, condition, description));
    }
  }

  /** Fail every confirmed publish still in flight — disconnect, shutdown. */
  private failAllConfirms(outcome: 'disconnected' | 'unsent', reason: string): void {
    for (const pending of [...this.inFlightConfirms]) {
      pending.settle(new AmqpPublishError(pending.address, outcome, reason));
    }
  }

  /**
   * The source filter set positioning a consumer on a stream queue — or
   * nothing at all when the peer isn't RabbitMQ.
   *
   * `rabbitmq:stream-offset-spec` is, as its name says, a RabbitMQ extension.
   * We used to send it to every peer on the assumption that a broker ignores
   * filters it doesn't know. Qpid Broker-J does not: it validates the filter
   * set and closes the **connection** with `Expected value type is 'Filter'
   * but got 'LinkedHashMap'`, which took down `@Subscribe` and the reply
   * stream on that broker. Artemis and Qpid have no stream queues anyway, so
   * there is no offset to position — skipping the filter costs nothing and
   * keeps the connection alive.
   */
  private streamOffsetFilterFor(offset: StreamOffset, address: string): Record<string, unknown> {
    if (this.brandDetected === 'rabbitmq') return streamOffsetFilter(offset);
    this.logger.debug(
      `stream offset '${String(offset)}' not applied on '${address}' — peer is ${this.brandDetected}, not RabbitMQ`,
    );
    return {};
  }

  /**
   * The filter-set entry carrying a selector, in the form the peer
   * understands. The expression itself is the same everywhere — comparisons
   * on application properties are common to both syntaxes; only the
   * descriptor differs:
   *
   *   - RabbitMQ 4.x implements the OASIS AMQP SQL filter expression
   *     (`amqp:sql-filter`), on stream queues. It silently drops the JMS form.
   *   - Artemis, Qpid Broker-J and most other AMQP 1.0 brokers implement the
   *     JMS selector of the AMQP JMS mapping
   *     (`apache.org:selector-filter:string`, code 0x468C00000004).
   *
   * Either way the broker must echo it back on attach, or the consumer is
   * stopped (see {@link messages$}) — a wrong guess fails loudly.
   */
  private selectorFilterFor(selector: string): Record<string, unknown> {
    if (this.brandDetected === 'rabbitmq') {
      return { 'sql-filter': rhea.types.wrap_described(selector, 'amqp:sql-filter') };
    }
    return { 'jms-selector': rhea.types.wrap_described(selector, JMS_SELECTOR_DESCRIPTOR) };
  }

  /**
   * The reverse of {@link toBrokerAddress}, for telemetry only: report the
   * address as a developer writes it.
   *
   * Most publishes already carry that form, but not all — the reply path
   * publishes to the `reply_to` the requester put on the wire, which has to be
   * the broker-specific form so that a responder written against another
   * library can use it verbatim. Without this, one span in a request/reply
   * trace would report `/queues/x` while its siblings report `x`, which breaks
   * grouping by destination for no good reason.
   */
  private toUserAddress(address: string): string {
    const prefix = '/queues/';
    if (this.brandDetected === 'rabbitmq' && address.startsWith(prefix)) return address.slice(prefix.length);
    return address;
  }

  /**
   * Normalise a user-facing address (a bare name) to the broker-specific
   * scheme. RabbitMQ 4.x rejects bare names (`amqp_address_v1_not_permitted`)
   * and requires the v2 scheme `/queues/<name>`, `/exchanges/...`, `/topic/...`.
   * Artemis and Qpid accept bare names directly.
   *
   * We auto-detect via the peer's `product` (see {@link brand}) — the brand
   * is known by the time we reach this point (see lifecycle notes on
   * {@link messages$} and {@link publish}). Already-prefixed addresses
   * (starting with `/`) always pass through unchanged, which is the escape
   * hatch for any setup where the heuristic doesn't fit (custom proxy,
   * Pulsar via the AMQP proxy, etc.).
   */
  private toBrokerAddress(address: string): string {
    if (address.startsWith('/')) return address;
    if (this.brandDetected === 'rabbitmq') return `/queues/${address}`;
    return address;
  }

  private detectBrand(conn: Connection): void {
    const properties = readPeerProperties(conn);
    if (!properties) {
      this.brandDetected = 'unknown';
      return;
    }
    const product = typeof properties.product === 'string' ? properties.product : undefined;
    const version = typeof properties.version === 'string' ? properties.version : undefined;
    this.brandProduct = product;
    this.brandVersion = version;
    if (!product) {
      this.brandDetected = 'unknown';
      return;
    }
    const lower = product.toLowerCase();
    if (lower.includes('rabbitmq')) this.brandDetected = 'rabbitmq';
    else if (lower.includes('artemis')) this.brandDetected = 'artemis';
    else if (lower.includes('qpid')) this.brandDetected = 'qpid';
    else this.brandDetected = 'unknown';
  }
}

/** Try a few possible locations rhea may expose the peer's Open frame
 *  properties under. Best effort — returns undefined if none match. */
function readPeerProperties(conn: Connection): Record<string, unknown> | undefined {
  const c = conn as unknown as Record<string, unknown>;
  const remote = c.remote as { open?: { properties?: Record<string, unknown> } } | undefined;
  if (remote?.open?.properties && typeof remote.open.properties === 'object') return remote.open.properties;
  const remoteProperties = c.remote_properties as Record<string, unknown> | undefined;
  if (remoteProperties && typeof remoteProperties === 'object') return remoteProperties;
  const properties = c.properties as Record<string, unknown> | undefined;
  if (properties && typeof properties === 'object') return properties;
  return undefined;
}

/** Build the AMQP 1.0 filter set positioning a stream consumer at the given
 *  offset. The RabbitMQ-specific `rabbitmq:stream-offset-spec` descriptor
 *  accepts the named values `'first' | 'last' | 'next'`, a numeric offset,
 *  or a `Date` (interpreted as absolute timestamp). */
function streamOffsetFilter(offset: StreamOffset): Record<string, unknown> {
  const value = offset instanceof Date ? offset.getTime() : offset;
  // A described type, not a `{ descriptor, value }` object: rhea encodes the
  // latter as a plain map, which RabbitMQ drops without a word (its attach
  // echo comes back empty) and Qpid rejects as a decode error.
  return { 'rabbitmq:stream-offset-spec': rhea.types.wrap_described(value, 'rabbitmq:stream-offset-spec') };
}

/** `{ filter }` when there is something to filter on, nothing otherwise — an
 *  empty filter set is still a filter set on the wire. */
function withFilters(filters: Record<string, unknown>): { filter?: Record<string, unknown> } {
  return Object.keys(filters).length > 0 ? { filter: filters } : {};
}

/** `apache.org:selector-filter:string` — the JMS selector descriptor of the
 *  AMQP JMS mapping, by its numeric code. */
const JMS_SELECTOR_DESCRIPTOR = 0x468c00000004;

/**
 * Source terminus of a shared durable subscription, as the AMQP JMS mapping
 * defines it (the link name carries the subscription name): the broker keeps
 * the subscription when the link detaches, never expires it, and lets several
 * links — the instances of one service — share it.
 */
function durableSubscriptionSource(): Pick<Source, 'durable' | 'expiry_policy' | 'capabilities'> {
  return { durable: 2, expiry_policy: 'never', capabilities: ['topic', 'shared'] };
}

/** What a consumer asks of its receiver link. */
export interface ReceiverRequest {
  readonly creditWindow: number;
  readonly streamOffset?: StreamOffset;
  readonly selector?: string;
  readonly filter?: AmqpFilters;
  readonly durable?: string;
}

/**
 * Whether the broker's attach carries a source. A refusing broker answers
 * with a null one — which rhea hands over as a typed AMQP null, an object,
 * rather than as `null` — then detaches with the reason.
 */
function hasRemoteSource(receiver: Receiver): boolean {
  const source = receiver.remote?.attach?.source as { type?: { name?: string }; value?: unknown } | null | undefined;
  if (source === null || source === undefined) return false;
  return !(source.type?.name === 'Null' && source.value === null);
}

/** The filter set of the broker's attach — what it says it applies. */
function echoedFilters(receiver: Receiver): Record<string, unknown> {
  return receiver.remote?.attach?.source?.filter ?? {};
}

/** "the selector "…" and the filters properties-filter, no-local", for errors. */
function describeRequested(opts: ReceiverRequest): string {
  const parts: string[] = [];
  if (opts.selector !== undefined) parts.push(`the selector "${opts.selector}"`);
  const filters = describeFilters(opts.filter);
  if (filters.length > 0) parts.push(`the filter${filters.length > 1 ? 's' : ''} ${filters.join(', ')}`);
  return parts.join(' and ');
}

/** AMQP errors hide on different paths of the rhea EventContext depending on
 *  which link/peer triggered them. */
function extractAmqpError(ctx: unknown): unknown {
  if (!ctx || typeof ctx !== 'object') return undefined;
  const c = ctx as Record<string, unknown>;
  if (looksLikeAmqpError(c.error)) return c.error;
  for (const key of ['receiver', 'sender', 'connection', 'session', 'delivery'] as const) {
    const node = c[key] as Record<string, unknown> | undefined;
    if (!node) continue;
    if (looksLikeAmqpError(node.error)) return node.error;
    const remote = (node as { remote_state?: { error?: unknown } }).remote_state;
    if (remote && looksLikeAmqpError(remote.error)) return remote.error;
  }
  return undefined;
}

function looksLikeAmqpError(x: unknown): boolean {
  if (!x || typeof x !== 'object') return false;
  const e = x as Record<string, unknown>;
  return typeof e.condition === 'string' || typeof e.description === 'string';
}

function describeAmqpError(err: unknown): string {
  if (err === null || err === undefined) return 'unknown';
  if (err instanceof Error) return err.message;
  if (typeof err === 'string') return err;
  if (typeof err === 'object') {
    const e = err as { condition?: string; description?: string };
    if (e.condition && e.description) return `${e.condition} - ${e.description}`;
    return e.description ?? e.condition ?? JSON.stringify(err);
  }
  return JSON.stringify(err);
}

/** Correlation key for one in-flight confirmed publish. Delivery ids are
 *  allocated per session; scoping by address keeps the key unique even if a
 *  future rhea session policy puts senders on separate sessions. */
function confirmKey(brokerAddress: string, deliveryId: number): string {
  return `${brokerAddress}#${deliveryId}`;
}

/** The AMQP error fields worth handing to the caller, when the broker sent one. */
function amqpErrorFields(err: unknown): { condition?: string; description?: string } {
  if (!err || typeof err !== 'object') return {};
  const e = err as { condition?: unknown; description?: unknown };
  return {
    condition: typeof e.condition === 'string' ? e.condition : undefined,
    description: typeof e.description === 'string' ? e.description : undefined,
  };
}

/** Human-readable reason for a non-`accepted` delivery outcome, with the AMQP
 *  condition appended whenever the broker reported one. */
function outcomeReason(outcome: Exclude<DeliveryOutcome, 'accepted'>, err: unknown): string {
  const detail = err === undefined ? undefined : describeAmqpError(err);
  switch (outcome) {
    case 'released':
      return `the broker routed the message to no queue${detail ? ` (${detail})` : ''} — check the address, the routing key and the bindings`;
    case 'rejected':
      return `the broker refused the message: ${detail ?? 'no error condition reported'}`;
    case 'modified':
      return `the broker asked for the message to be modified before redelivery${detail ? `: ${detail}` : ''}`;
  }
}
