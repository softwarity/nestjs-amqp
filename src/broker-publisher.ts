import { Logger } from '@nestjs/common';
import { randomUUID } from 'node:crypto';
import { defer, Observable, Subject, type Subscription, throwError } from 'rxjs';
import { finalize, switchMap, take, tap, timeout } from 'rxjs/operators';
import { AmqpConnectionError, AmqpPublishError, AmqpTimeoutError } from './amqp.errors';
import type { AmqpBodyOptions, EmitConfirmedOptions, EmitOptions, IncomingMessage, SendOptions } from './amqp.types';
import type { MessageProperties } from 'rhea';
import type { BrokerConnection } from './broker-connection';
import {
  errorTypeOf,
  failSpan,
  linkToCarriedContext,
  SpanKind,
  startMessagingSpan,
  withSpan,
} from './telemetry';
import type { Span } from '@opentelemetry/api';

/**
 * Per-broker high-level publisher. `send()` is request/reply: it ships the
 * body with a generated `correlation_id` and the shared reply-to address,
 * then resolves the Observable when a matching reply lands on the broker's
 * reply queue. `emit()` is fire-and-forget — no correlation, no reply.
 *
 * Owned by {@link import('./broker-registry').BrokerRegistry} — one publisher
 * per broker. Not a NestJS provider on its own.
 */
export class BrokerPublisher {
  private readonly logger: Logger;

  // Each in-flight `send()` is keyed by its correlation_id. The subject is
  // resolved on reply arrival or completed by `timeout` via the `finalize`
  // operator (which removes the entry). The span is the round trip's own —
  // see `send()` for why the reply is a link rather than a child.
  private readonly pendingReplies = new Map<string, PendingReply>();
  private repliesSub?: Subscription;

  constructor(private readonly broker: BrokerConnection) {
    this.logger = new Logger(`${BrokerPublisher.name}:${broker.options.name}`);
  }

  /** Called by `BrokerRegistry.onModuleInit` after `broker.start()`. Wires
   *  the broker's reply stream to the local correlation router. No-op if
   *  the broker has no reply stream configured. */
  start(): void {
    if (!this.broker.options.replyStreamAddress) return;
    this.repliesSub = this.broker.replies$.subscribe({
      next: (incoming) => this.routeReply(incoming),
      error: (err) => this.logger.error(`reply stream errored: ${describeUnknown(err)}`),
    });
  }

  stop(): void {
    this.repliesSub?.unsubscribe();
    this.pendingReplies.forEach((pending) => {
      pending.close('unsent');
      pending.subject.complete();
    });
    this.pendingReplies.clear();
  }

  /**
   * Send `payload` on `address` and wait for a reply on this broker's shared
   * reply queue. Times out after `opts.timeoutMs` (default: the broker's
   * `defaultSendTimeoutMs`).
   */
  send<TRes>(address: string, payload: unknown, opts: SendOptions = {}): Observable<TRes> {
    if (!this.broker.options.replyStreamAddress) {
      return throwError(
        () =>
          new AmqpConnectionError(
            `Broker '${this.broker.options.name}': send() requires a configured replyStreamAddress. Use emit() instead.`,
          ),
      );
    }
    const unusable = this.broker.replyStreamUnavailable;
    if (unusable) {
      // The reply will never come: the stream itself was refused by the
      // broker. Say so now rather than let every call wait out its timeout.
      return throwError(
        () =>
          new AmqpConnectionError(
            `Broker '${this.broker.options.name}': the reply stream ` +
              `'${this.broker.options.replyStreamAddress}' is unusable (${unusable}). ` +
              `Declare it broker-side and restart; emit() and emitConfirmed() are unaffected.`,
          ),
      );
    }
    const timeoutMs = opts.timeoutMs ?? this.broker.options.defaultSendTimeoutMs;
    return this.broker.replyToAddress$.pipe(
      take(1),
      switchMap((replyAddr) => {
        // Encoded first: a payload that does not fit its format errors the
        // Observable here, before anything is registered or opened.
        const body = this.broker.encodeBody(payload, opts.format);
        // Per-process prefix lets us filter our own replies out of the shared
        // reply stream — other instances see this id and ignore it.
        const correlationId = `${this.broker.replyPrefix}:${randomUUID()}`;
        const subject = new Subject<TRes>();
        // A CLIENT span for the whole round trip: it is what shows the caller
        // waiting, and the publish nests inside it as a PRODUCER span. The
        // reply is attached as a LINK, not a child — on a shared reply stream
        // the reply belongs to the consumer's trace, and claiming it as a
        // descendant of the request would be a fiction.
        const span = startMessagingSpan({
          address,
          brand: this.broker.brand,
          operationName: 'send',
          operationType: 'send',
          kind: SpanKind.CLIENT,
          conversationId: correlationId,
        });
        let spanOpen = true;
        const close = (errorType?: string, err?: unknown): void => {
          if (!spanOpen) return;
          spanOpen = false;
          if (errorType) failSpan(span, errorType, err);
          else span.end();
        };
        this.pendingReplies.set(correlationId, { subject: subject as Subject<unknown>, span, close });
        withSpan(span, undefined, () =>
          this.broker.publish(address, {
            body,
            properties: {
              ...withContentType(opts, opts.properties),
              reply_to: replyAddr,
              correlation_id: correlationId,
            },
            application_properties: opts.applicationProperties,
          }),
        );
        return subject.pipe(
          take(1),
          timeout({
            each: timeoutMs,
            with: () => throwError(() => new AmqpTimeoutError(address, correlationId, timeoutMs)),
          }),
          tap({ error: (err: unknown) => close(errorTypeOf(err), err) }),
          finalize(() => {
            close();
            this.pendingReplies.delete(correlationId);
          }),
        );
      }),
    );
  }

  /** Fire-and-forget. No reply queue, no correlation. Returns synchronously.
   *  `true` if the message was handed off to rhea's sender (broker enabled +
   *  connected); `false` if the broker is disabled or not connected, in which
   *  case the message is dropped and the caller can fall back to another
   *  transport (e.g. NestJS EventEmitter2 for in-process delivery, a local
   *  outbox table, …). */
  emit(address: string, payload: unknown, opts: EmitOptions = {}): boolean {
    return this.broker.publish(address, {
      body: this.broker.encodeBody(payload, opts.format),
      properties: withContentType(opts, opts.properties),
      application_properties: opts.applicationProperties,
    });
  }

  /**
   * Publish like {@link emit}, but report what the broker did with the
   * message. The Observable emits once and completes when the broker
   * **accepted** the delivery — every target queue took it — and errors with
   * an `AmqpPublishError` otherwise: `released` (no queue matched the
   * address / routing key), `rejected`, `modified`, a link failure, a
   * disconnect, a broker that is disabled or not connected, or no verdict
   * within `opts.timeoutMs` (default: the broker's `confirmTimeoutMs`).
   *
   * Cold, like `send()`: nothing is published until something subscribes,
   * and each subscription publishes once.
   *
   * Not to be confused with `send()`: this waits for a **delivery verdict**
   * from the broker, `send()` waits for an **application reply** from a
   * consumer.
   */
  emitConfirmed(address: string, payload: unknown, opts: EmitConfirmedOptions = {}): Observable<void> {
    const timeoutMs = opts.timeoutMs ?? this.broker.options.confirmTimeoutMs;
    // `defer` keeps body encoding inside the subscription, so a codec that
    // throws errors the Observable instead of the call site.
    return defer(() =>
      this.broker.publishConfirmed(address, {
        body: this.broker.encodeBody(payload, opts.format),
        properties: withContentType(opts, opts.properties),
        application_properties: opts.applicationProperties,
      }),
    ).pipe(
      timeout({
        each: timeoutMs,
        with: () =>
          throwError(
            () =>
              new AmqpPublishError(
                address,
                'timeout',
                `no delivery verdict from the broker after ${timeoutMs}ms`,
              ),
          ),
      }),
    );
  }

  private routeReply(incoming: IncomingMessage): void {
    const raw = incoming.message.properties?.correlation_id;
    const id = typeof raw === 'string' ? raw : raw === undefined ? undefined : String(raw);
    if (id === undefined) {
      this.logger.debug('reply without correlation_id - accepting and dropping');
      incoming.delivery.accept();
      return;
    }
    const pending = this.pendingReplies.get(id);
    if (!pending) {
      this.logger.debug(`reply with unknown correlation_id ${id} - accepting and dropping`);
      incoming.delivery.accept();
      return;
    }
    // The reply carries the consumer's trace context: link to it, so the round
    // trip points at the work that answered without pretending to own it.
    const link = linkToCarriedContext(incoming.message.application_properties);
    if (link) pending.span.addLink(link);
    try {
      const parsed = this.broker.decodeBody(incoming.message.body);
      pending.subject.next(parsed);
      pending.subject.complete();
    } catch (err) {
      pending.subject.error(err);
    }
    incoming.delivery.accept();
  }
}

/** One in-flight `send()`: its reply subject and its round-trip span. */
interface PendingReply {
  readonly subject: Subject<unknown>;
  readonly span: Span;
  readonly close: (errorType?: string, err?: unknown) => void;
}

/** `properties` with `content_type` set from the `contentType` shorthand —
 *  unless `properties` names one itself, which wins. */
function withContentType<P extends MessageProperties>(opts: AmqpBodyOptions, properties: P | undefined): P | undefined {
  if (opts.contentType === undefined || properties?.content_type !== undefined) return properties;
  return { ...properties, content_type: opts.contentType } as P;
}

function describeUnknown(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}
