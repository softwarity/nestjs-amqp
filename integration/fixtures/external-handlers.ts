import { Injectable, Module } from '@nestjs/common';
import { Consume, Subscribe } from '../../src';
import { received } from './test-state';

/**
 * Handlers that need a lifecycle of their own — a module booted and closed
 * inside one scenario — instead of the shared TestHandlersModule.
 */

/** Name of the durable subscription the Artemis and Qpid scenarios use. */
export const DURABLE_SUBSCRIPTION = 'integ.durable-sub';

/** A durable subscriber: what is published while its module is closed must
 *  be waiting for it when the module comes back. */
@Injectable()
export class DurableSubscriber {
  @Subscribe('integ.durable-topic', { durable: DURABLE_SUBSCRIPTION })
  onEvent(body: unknown): void {
    received.durable.next(body);
  }
}

@Module({ providers: [DurableSubscriber] })
export class DurableSubscriberModule {}

/**
 * RabbitMQ's counterpart: a stream does not track a subscriber's position
 * over AMQP 1.0, so a durable subscription there is a queue of its own,
 * bound to a fanout exchange, consumed like any work queue.
 */
@Injectable()
export class RabbitDurableQueueConsumer {
  @Consume('integ.durable-topic.billing')
  onEvent(body: unknown): void {
    received.durable.next(body);
  }
}

@Module({ providers: [RabbitDurableQueueConsumer] })
export class RabbitDurableQueueModule {}

/** Consumes over a TLS connection — PLAIN or EXTERNAL, the module decides. */
@Injectable()
export class TlsConsumer {
  @Consume('integ.tls')
  onTls(body: unknown): void {
    received.tls.next(body);
  }
}

@Module({ providers: [TlsConsumer] })
export class TlsHandlersModule {}
