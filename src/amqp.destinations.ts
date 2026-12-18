import { Injectable } from '@nestjs/common';
import { type AmqpQueue, type AmqpTopic, bindQueue, bindTopic, splitDestinationArgs } from './amqp.queue';
import type { AmqpDestinationOptions } from './amqp.types';
import { BrokerRegistry } from './broker-registry';

/**
 * Runtime equivalent of the `@AmqpQueue` / `@AmqpTopic` property decorators.
 * Inject this service when you need a publish handle for an address that
 * isn't known at compile time — e.g. tenant-scoped queues, multi-route
 * dispatchers, dynamic broker selection.
 *
 * `brokerName` is optional when a single broker is configured. With several
 * brokers, omitting it throws.
 *
 * ```ts
 * @Injectable()
 * export class DynamicPublisher {
 *   constructor(private readonly amqp: AmqpDestinations) {}
 *
 *   publish(tenantId: string, body: OrderBody): void {
 *     this.amqp.queue<OrderBody>(`orders.${tenantId}`, 'primary').emit(body);
 *   }
 * }
 * ```
 */
@Injectable()
export class AmqpDestinations {
  constructor(private readonly registry: BrokerRegistry) {}

  /** Return an {@link AmqpQueue} handle for `address` on the given broker.
   *  `options` sets the body defaults of every publish through it. */
  queue<T = unknown>(address: string, brokerName?: string, options?: AmqpDestinationOptions): AmqpQueue<T>;
  queue<T = unknown>(address: string, options?: AmqpDestinationOptions): AmqpQueue<T>;
  queue<T = unknown>(address: string, arg2?: string | AmqpDestinationOptions, arg3?: AmqpDestinationOptions): AmqpQueue<T> {
    const { brokerName, options } = splitDestinationArgs(`AmqpDestinations.queue('${address}')`, arg2, arg3);
    return bindQueue<T>(this.registry.resolvePublisher(brokerName), address, options);
  }

  /** Return an {@link AmqpTopic} handle for `address` on the given broker.
   *  `options` sets the body defaults of every publish through it. */
  topic<T = unknown>(address: string, brokerName?: string, options?: AmqpDestinationOptions): AmqpTopic<T>;
  topic<T = unknown>(address: string, options?: AmqpDestinationOptions): AmqpTopic<T>;
  topic<T = unknown>(address: string, arg2?: string | AmqpDestinationOptions, arg3?: AmqpDestinationOptions): AmqpTopic<T> {
    const { brokerName, options } = splitDestinationArgs(`AmqpDestinations.topic('${address}')`, arg2, arg3);
    return bindTopic<T>(this.registry.resolvePublisher(brokerName), address, options);
  }
}
