import { Inject } from '@nestjs/common';
import { ModuleRef } from '@nestjs/core';
import type { Observable } from 'rxjs';
import type { BrokerPublisher } from './broker-publisher';
import type { BrokerRegistry } from './broker-registry';
import type { AmqpBodyOptions, AmqpDestinationOptions, EmitConfirmedOptions, EmitOptions, SendOptions } from './amqp.types';
import { isBodyFormat } from './body-format';

// ---------------------------------------------------------------------------
// Public types — co-located with their decorators so the barrel can re-export
// both (decorator value + interface type) under the same name.
// ---------------------------------------------------------------------------

/** Publish handle for a **work-queue** (classic/quorum). Supports both
 *  `send()` (request/reply, waits for the reply on the broker's shared reply
 *  stream) and `emit()` (fire-and-forget). Use for point-to-point messaging
 *  where one message is processed by exactly one consumer.
 *
 *  Generic on the payload type `T` — declare the queue with the event shape
 *  it carries (`AmqpQueue<MyEvent>`) and `emit()` / `send()` are type-checked
 *  at every call site. Defaults to `unknown` so legacy declarations without
 *  a generic argument keep compiling. */
export interface AmqpQueue<T = unknown> {
  /** Request/reply. Returns an Observable that emits the peer's reply and
   *  completes. Errors with `AmqpTimeoutError` after `timeoutMs` (default
   *  configured via `defaultSendTimeoutMs`). `TRes` is supplied at the call
   *  site — the queue's static `T` only constrains the request payload. */
  send<TRes>(payload: T, options?: SendOptions): Observable<TRes>;
  /** Fire-and-forget. Returns `true` if the message was handed off to the
   *  sender (broker enabled and connected), `false` if it was dropped
   *  (broker disabled or not connected) — caller can then fall back to an
   *  in-process bus, a local outbox, etc. */
  emit(payload: T, options?: EmitOptions): boolean;
  /** Publish and wait for the broker's verdict on the delivery. Emits once
   *  and completes when the broker **accepted** the message; errors with
   *  `AmqpPublishError` on `released` (no queue matched), `rejected`,
   *  `modified`, a link failure, a disconnect, a disabled or disconnected
   *  broker, or no verdict within the confirm timeout.
   *
   *  Mental model: `emit()` — I don't want to know; `emitConfirmed()` — tell
   *  me what the broker did with it. Distinct from {@link send}, which waits
   *  for an application **reply**, not a delivery verdict. */
  emitConfirmed(payload: T, options?: EmitConfirmedOptions): Observable<void>;
}

/** Publish handle for a **topic** (stream-backed broadcast). Only exposes
 *  `emit()` — request/reply (`send()`) is intentionally excluded because
 *  broadcast semantics don't fit a single-reply correlation model.
 *
 *  Generic on the payload type `T` — same convention as {@link AmqpQueue},
 *  default `unknown` to preserve legacy declarations. */
export interface AmqpTopic<T = unknown> {
  /** Fire-and-forget broadcast. All connected `@Subscribe` consumers
   *  on this address receive the message. Returns `true` if the message was
   *  handed off to the sender (broker enabled and connected), `false` if it
   *  was dropped (broker disabled or not connected) — caller can then fall
   *  back to an in-process bus, a local outbox, etc. */
  emit(payload: T, options?: EmitOptions): boolean;
  /** Broadcast and wait for the broker's verdict on the delivery. Same
   *  semantics as {@link AmqpQueue.emitConfirmed}: completes on `accepted`,
   *  errors with `AmqpPublishError` on anything else. */
  emitConfirmed(payload: T, options?: EmitConfirmedOptions): Observable<void>;
}

// ---------------------------------------------------------------------------
// Internal: registry handoff. `BrokerRegistry` constructor calls
// `setAmqpBrokerRegistry(this)` so property decorators can resolve the
// publisher at first property access without going through Nest DI on the
// property itself.
// ---------------------------------------------------------------------------

let registryRef: BrokerRegistry | undefined;

/** Internal — called by `BrokerRegistry` during construction. Not exported
 *  via the module barrel. */
export function setAmqpBrokerRegistry(registry: BrokerRegistry): void {
  registryRef = registry;
}

// The bound impls stay non-parametric — the generic `T` is purely a
// compile-time contract carried by the public interface. At runtime every
// payload reaches the codec the same way regardless of its declared shape,
// so erasing `T` here costs nothing and keeps the impl small.
class BoundAmqpQueue implements AmqpQueue<unknown> {
  constructor(
    private readonly publisher: BrokerPublisher,
    private readonly address: string,
    private readonly defaults: AmqpDestinationOptions = {},
  ) {}

  send<TRes>(payload: unknown, options?: SendOptions): Observable<TRes> {
    return this.publisher.send<TRes>(this.address, payload, withBodyDefaults(this.defaults, options));
  }

  emit(payload: unknown, options?: EmitOptions): boolean {
    return this.publisher.emit(this.address, payload, withBodyDefaults(this.defaults, options));
  }

  emitConfirmed(payload: unknown, options?: EmitConfirmedOptions): Observable<void> {
    return this.publisher.emitConfirmed(this.address, payload, withBodyDefaults(this.defaults, options));
  }
}

class BoundAmqpTopic implements AmqpTopic<unknown> {
  constructor(
    private readonly publisher: BrokerPublisher,
    private readonly address: string,
    private readonly defaults: AmqpDestinationOptions = {},
  ) {}

  emit(payload: unknown, options?: EmitOptions): boolean {
    return this.publisher.emit(this.address, payload, withBodyDefaults(this.defaults, options));
  }

  emitConfirmed(payload: unknown, options?: EmitConfirmedOptions): Observable<void> {
    return this.publisher.emitConfirmed(this.address, payload, withBodyDefaults(this.defaults, options));
  }
}

/** Internal — a destination's handles, bound to a publisher. Shared with
 *  `AmqpDestinations`. */
export function bindQueue<T>(publisher: BrokerPublisher, address: string, defaults?: AmqpDestinationOptions): AmqpQueue<T> {
  return new BoundAmqpQueue(publisher, address, defaults) as AmqpQueue<T>;
}

/** Internal — see {@link bindQueue}. */
export function bindTopic<T>(publisher: BrokerPublisher, address: string, defaults?: AmqpDestinationOptions): AmqpTopic<T> {
  return new BoundAmqpTopic(publisher, address, defaults) as AmqpTopic<T>;
}

/** A call's options with the destination's body defaults filled in where the
 *  call leaves them out. */
function withBodyDefaults<O extends AmqpBodyOptions>(defaults: AmqpDestinationOptions, options: O | undefined): O | undefined {
  if (defaults.format === undefined && defaults.contentType === undefined) return options;
  const merged = { ...options } as O & { format?: AmqpBodyOptions['format']; contentType?: string };
  if (merged.format === undefined && defaults.format !== undefined) merged.format = defaults.format;
  if (merged.contentType === undefined && defaults.contentType !== undefined) merged.contentType = defaults.contentType;
  return merged;
}

/** Internal — `(address, brokerName?, options?)` or `(address, options?)`,
 *  checked: a typo in a format would otherwise fail at the first publish. */
export function splitDestinationArgs(
  where: string,
  arg2: string | AmqpDestinationOptions | undefined,
  arg3: AmqpDestinationOptions | undefined,
): { brokerName: string | undefined; options: AmqpDestinationOptions | undefined } {
  const split = typeof arg2 === 'string' ? { brokerName: arg2, options: arg3 } : { brokerName: undefined, options: arg2 };
  const format = split.options?.format;
  if (format !== undefined && !isBodyFormat(format)) {
    throw new Error(`${where}: unknown body format '${String(format)}' (expected 'json', 'text' or 'binary').`);
  }
  const contentType = split.options?.contentType;
  if (contentType !== undefined && (typeof contentType !== 'string' || contentType.trim().length === 0)) {
    throw new Error(`${where}: contentType must be a non-empty string when set.`);
  }
  return split;
}

function resolvePublisher(decoratorName: string, address: string, brokerName: string | undefined): BrokerPublisher {
  if (registryRef === undefined) {
    throw new Error(
      `@${decoratorName}('${address}'${brokerName ? `, '${brokerName}'` : ''}): the AMQP module has not initialised yet - ` +
        `the broker registry is unavailable. This usually means the ` +
        `decorated property was accessed from a constructor or another ` +
        `path that runs before NestJS lifecycle hooks. Defer the call to ` +
        `OnModuleInit / OnApplicationBootstrap or to a normal method invocation.`,
    );
  }
  return registryRef.resolvePublisher(brokerName);
}

/**
 * Keep the prototype accessor reachable on instances Nest creates.
 *
 * With `useDefineForClassFields` — TypeScript's default from `target: ES2022`,
 * so every NestJS 11+ project — `private readonly orders!: AmqpQueue<T>`
 * compiles to a class field: the constructor defines an own `orders =
 * undefined` on the instance, in front of the accessor. A property decorator
 * gets no hook after construction, but Nest's property injection does — it
 * assigns injected properties right after `new`. So a dependency is declared
 * under a private symbol whose setter only drops that shadowing field.
 * `ModuleRef` is the token because every module provides it: this never adds
 * a resolution failure, with or without `AmqpModule`.
 */
function unshadowAfterConstruction(target: object, propertyKey: string | symbol): void {
  const hookKey = Symbol(`amqp:unshadow:${String(propertyKey)}`);
  Object.defineProperty(target, hookKey, {
    configurable: true,
    set(this: object) {
      const own = Object.getOwnPropertyDescriptor(this, propertyKey);
      // A value the accessor already memoised is kept; only the empty field goes.
      if (own && 'value' in own && own.value === undefined) {
        delete (this as Record<string | symbol, unknown>)[propertyKey];
      }
    },
  });
  Inject(ModuleRef)(target, hookKey);
}

// ---------------------------------------------------------------------------
// Property decorators
// ---------------------------------------------------------------------------

/**
 * Inject an {@link AmqpQueue} handle bound to a **work-queue** address on
 * the named broker. Property decorator. First access reads the broker
 * publisher from the registry; subsequent accesses reuse a memoised handle.
 *
 * `brokerName` is optional when a single broker is configured — the lone
 * broker is resolved automatically. With several brokers, omitting
 * `brokerName` throws at first access.
 *
 * Works whatever `useDefineForClassFields` is on instances Nest creates
 * (providers, controllers, any scope). On an object built by hand with `new`,
 * a class field hides the handle when that option is on — inject
 * {@link AmqpDestinations} there instead.
 *
 * Usage:
 * ```ts
 * @AmqpQueue('orders.create')                  // single-broker setup
 * private readonly orders!: AmqpQueue<OrderBody>;
 *
 * @AmqpQueue('orders.create', 'primary')       // multi-broker setup
 * private readonly orders!: AmqpQueue<OrderBody>;
 *
 * @AmqpQueue('invoices', { format: 'text', contentType: 'application/xml' })
 * private readonly invoices!: AmqpQueue<string>;  // XML documents, as they are
 * ```
 *
 * `options` sets the body defaults of every publish through the handle
 * ({@link AmqpDestinationOptions}); a call's own `format` / `contentType`
 * overrides them.
 *
 * For broadcast / pub-sub semantics, use {@link AmqpTopic} instead.
 */
export function AmqpQueue(address: string, brokerName?: string, options?: AmqpDestinationOptions): PropertyDecorator;
export function AmqpQueue(address: string, options?: AmqpDestinationOptions): PropertyDecorator;
export function AmqpQueue(address: string, arg2?: string | AmqpDestinationOptions, arg3?: AmqpDestinationOptions): PropertyDecorator {
  const { brokerName, options } = splitDestinationArgs(`@AmqpQueue('${address}')`, arg2, arg3);
  return (target, propertyKey) => {
    Object.defineProperty(target, propertyKey, {
      configurable: true,
      enumerable: true,
      get(this: object): AmqpQueue<unknown> {
        const handle = new BoundAmqpQueue(resolvePublisher('AmqpQueue', address, brokerName), address, options);
        Object.defineProperty(this, propertyKey, {
          value: handle,
          configurable: true,
          writable: false,
          enumerable: true,
        });
        return handle;
      },
    });
    unshadowAfterConstruction(target, propertyKey);
  };
}

/**
 * Inject an {@link AmqpTopic} handle bound to a **broadcast** address
 * (stream-backed) on the named broker. Only exposes `emit()` — request/reply
 * doesn't apply to broadcast. Same `brokerName` semantics as
 * {@link AmqpQueue}.
 *
 * Usage:
 * ```ts
 * @AmqpTopic('changes.bulletin')                  // single-broker setup
 * private readonly changes!: AmqpTopic<BulletinChangedEvent>;
 *
 * @AmqpTopic('changes.bulletin', 'primary')       // multi-broker setup
 * private readonly changes!: AmqpTopic<BulletinChangedEvent>;
 *
 * @AmqpTopic('images', { format: 'binary', contentType: 'image/png' })
 * private readonly images!: AmqpTopic<Buffer>;
 * ```
 *
 * For work-queue semantics, use {@link AmqpQueue} instead.
 */
export function AmqpTopic(address: string, brokerName?: string, options?: AmqpDestinationOptions): PropertyDecorator;
export function AmqpTopic(address: string, options?: AmqpDestinationOptions): PropertyDecorator;
export function AmqpTopic(address: string, arg2?: string | AmqpDestinationOptions, arg3?: AmqpDestinationOptions): PropertyDecorator {
  const { brokerName, options } = splitDestinationArgs(`@AmqpTopic('${address}')`, arg2, arg3);
  return (target, propertyKey) => {
    Object.defineProperty(target, propertyKey, {
      configurable: true,
      enumerable: true,
      get(this: object): AmqpTopic<unknown> {
        const handle = new BoundAmqpTopic(resolvePublisher('AmqpTopic', address, brokerName), address, options);
        Object.defineProperty(this, propertyKey, {
          value: handle,
          configurable: true,
          writable: false,
          enumerable: true,
        });
        return handle;
      },
    });
    unshadowAfterConstruction(target, propertyKey);
  };
}
