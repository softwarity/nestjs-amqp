import { Component } from '@angular/core';
import { RouterLink } from '@angular/router';

@Component({
  selector: 'app-broker-support',
  imports: [RouterLink],
  template: `
    <h2>Broker support</h2>

    <p>
      RabbitMQ, Artemis and Qpid Broker-J run in the integration suite on every push. Kalahari runs in
      Kalahari's own CI, against this repository's <code>main</code>: the 21
      Artemis scenarios, pointed at Kalahari, plus the 10 of its own spec. This matrix says what is
      <strong>verified</strong> there — not what ought to work by reading the AMQP 1.0 spec.
    </p>

    <p>
      <strong>✅</strong> verified &nbsp;·&nbsp; <strong>⚠️</strong> works with a caveat
      &nbsp;·&nbsp; <strong>❌</strong> not usable &nbsp;·&nbsp; <strong>—</strong> not verified
    </p>

    <table>
      <thead>
        <tr>
          <th></th>
          <th>RabbitMQ 4.x</th>
          <th>Apache Artemis</th>
          <th>Qpid Broker-J</th>
          <th>Kalahari</th>
        </tr>
      </thead>
      <tbody>
        <tr>
          <td><strong>Integration suite</strong></td>
          <td>21 / 21 scenarios</td>
          <td>21 / 21</td>
          <td>21 / 21</td>
          <td>31 / 31 (the Artemis 21 + its own 10)</td>
        </tr>
        <tr>
          <td><code>emit()</code> + <code>&#64;Consume</code></td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
        </tr>
        <tr>
          <td><a routerLink="/confirmed-publish"><code>emitConfirmed()</code></a></td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
        </tr>
        <tr>
          <td><a routerLink="/request-reply"><code>send()</code> request / reply</a></td>
          <td>✅ stream reply queue</td>
          <td>✅ multicast reply address</td>
          <td>✅ fanout reply exchange</td>
          <td>✅ multicast reply address</td>
        </tr>
        <tr>
          <td><a routerLink="/consumers"><code>&#64;Subscribe</code> fan-out</a></td>
          <td>✅ stream queue, offset <code>next</code></td>
          <td>✅ multicast address</td>
          <td>✅ fanout exchange</td>
          <td>✅ multicast address</td>
        </tr>
        <tr>
          <td><a routerLink="/consumers">Durable subscription</a></td>
          <td>⚠️ a queue per subscriber + <code>&#64;Consume</code></td>
          <td>✅ multicast address</td>
          <td>✅ fanout exchange</td>
          <td>✅ multicast address</td>
        </tr>
        <tr>
          <td><a routerLink="/filters">Selector</a></td>
          <td>⚠️ <code>&#64;Subscribe</code> only (stream, SQL filter)</td>
          <td>✅ JMS selector</td>
          <td>✅ JMS selector</td>
          <td>✅ JMS selector, with <code>JSONPATH</code> / <code>XPATH</code> on the body</td>
        </tr>
        <tr>
          <td><a routerLink="/raw-bodies">Raw bodies</a> (XML as text, in a data section, bytes)</td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
        </tr>
        <tr>
          <td><a routerLink="/filters">AMQP filters</a>: properties, application properties, SQL</td>
          <td>⚠️ stream only; not an SQL filter beside property filters</td>
          <td>❌ not applied &rarr; consumer stopped</td>
          <td>❌ not applied &rarr; consumer stopped</td>
          <td>✅ all, with a selector</td>
        </tr>
        <tr>
          <td><a routerLink="/filters">No-local</a></td>
          <td>❌ not applied &rarr; consumer stopped</td>
          <td>⚠️ "local" = same container id</td>
          <td>✅</td>
          <td>✅</td>
        </tr>
        <tr>
          <td>Refused filter (<code>amqp:invalid-field</code>) surfaced</td>
          <td>—</td>
          <td>—</td>
          <td>—</td>
          <td>✅</td>
        </tr>
        <tr>
          <td>Large message (4 MiB)</td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
        </tr>
        <tr>
          <td><a routerLink="/configuration">TLS (<code>amqps://</code>)</a></td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
        </tr>
        <tr>
          <td><a routerLink="/configuration">SASL EXTERNAL</a></td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
        </tr>
        <tr>
          <td><a routerLink="/retry-and-dlq">Retry (<code>maxDelivery</code>)</a></td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
          <td>✅</td>
        </tr>
        <tr>
          <td><a routerLink="/retry-and-dlq">DLQ (<code>dlq: true</code>)</a></td>
          <td>✅ via DLX</td>
          <td>✅ via <code>dead-letter-address</code></td>
          <td>⚠️ needs <code>maximumDeliveryAttempts</code></td>
          <td>✅ via <code>dead_letter_address</code></td>
        </tr>
        <tr>
          <td>Missing destination</td>
          <td>link attach fails &rarr; <code>unsent</code></td>
          <td>link attach fails &rarr; <code>unsent</code> (auto-creation off)</td>
          <td>link attach fails &rarr; <code>unsent</code></td>
          <td>link attach fails &rarr; <code>unsent</code> (auto-creation off)</td>
        </tr>
        <tr>
          <td>Address scheme</td>
          <td><code>/queues/&lt;name&gt;</code> added automatically</td>
          <td>bare names</td>
          <td>bare names</td>
          <td>bare names</td>
        </tr>
        <tr>
          <td><a routerLink="/broker-topology">Topology manifest</a></td>
          <td><code>definitions.json</code></td>
          <td><code>broker.xml</code>, <code>broker.properties</code></td>
          <td><code>config.json</code></td>
          <td><code>kalahari.toml</code></td>
        </tr>
        <tr>
          <td><a routerLink="/broker-topology">Kubernetes operator — broker / cluster</a></td>
          <td>Cluster Operator: <code>RabbitmqCluster</code></td>
          <td>ArtemisCloud: <code>ActiveMQArtemis</code> (<code>BrokerCluster</code> on its main branch)</td>
          <td>no operator</td>
          <td>Kalahari operator: <code>KalahariCluster</code>, one node or a Raft cluster</td>
        </tr>
        <tr>
          <td><a routerLink="/broker-topology">Kubernetes operator — topology</a></td>
          <td>Messaging Topology Operator: <code>Queue</code>, <code>Exchange</code>, <code>Binding</code>
            per service, in the manifest</td>
          <td>the manifest's <code>broker.properties</code> lines in the broker resource's
            <code>spec.brokerProperties</code>, broker-wide</td>
          <td>no operator</td>
          <td>Kalahari operator: <code>KalahariAddress</code>, <code>KalahariUser</code>,
            <code>KalahariPermission</code> per service, in the manifest</td>
        </tr>
      </tbody>
    </table>

    <p>
      Scenario count per broker: the 10 core ones, retry exhausted at exactly <code>maxDelivery</code>,
      the external-subscriber set — <code>send()</code> across two instances, durable subscription,
      selector, large message, TLS, SASL EXTERNAL and an untrusted certificate refused — then raw
      bodies, the AMQP filters (RabbitMQ, Kalahari), no-local (Artemis, Qpid, Kalahari) and a filter
      the broker does not apply or refuses. Kalahari runs all of the Artemis ones — the last one then
      checks that the filter <em>is</em> applied — and its own spec adds the AMQP filters, body
      selectors (<code>JSONPATH</code>, <code>XPATH</code>) and a refused filter.
    </p>

    <h3>Reading the caveats</h3>

    <h4>Broadcast destinations — &#64;Subscribe and send() across instances</h4>

    <p>
      Both rest on the same assumption: a <strong>broadcast</strong> destination, where every
      instance sees every message and keeps its own. A RabbitMQ stream queue does exactly that, and so
      do an Artemis <strong>multicast</strong> address and a Qpid <strong>fanout exchange</strong>
      (a receiver attaching to an exchange gets a queue of its own). Declare the reply address that
      way too. On a plain queue, messages are competing-consumed instead: a second instance can
      swallow a reply meant for the first — which then times out — and only one subscriber gets
      each broadcast.
    </p>

    <h4>Durable subscriptions and selectors on RabbitMQ</h4>

    <p>
      A stream does not track a subscriber's position over AMQP 1.0, so <code>durable</code> cannot
      hold what was published while the subscriber was away — the library warns at attach. The
      RabbitMQ way is a queue per subscriber bound to an exchange, consumed with
      <code>&#64;Consume</code>, and that is what the RabbitMQ scenario verifies.
    </p>

    <p>
      RabbitMQ filters on stream queues only, with the AMQP filter expressions (a selector goes as its
      SQL filter). On a quorum queue it echoes a filter back and then ignores it — measured on 4.4 — so
      the library refuses a selector or a content filter on <code>&#64;Consume</code> there rather than
      hand the handler every message. On one link it leaves an SQL filter out of its attach when
      property filters come with it, and the library stops that consumer. Artemis and Qpid apply JMS
      selectors on any receiver, and not the AMQP filter expressions.
    </p>

    <div class="callout warn">
      <strong>DLQ on Qpid Broker-J needs the queue's own limit.</strong> Qpid answers a
      <code>rejected</code> outcome by redelivering the message, not by routing it to the alternate
      binding. Set the queue's <code>maximumDeliveryAttempts</code> to the consumer's
      <code>maxDelivery</code>: the library rejects on the last attempt, and Qpid's limit, reached on
      that same delivery, dead-letters it.
    </div>

    <h4>A missing destination is a policy choice on Artemis and Kalahari</h4>

    <p>
      The Artemis image's default configuration has <code>auto-create-queues = true</code>: publishing
      to an address that doesn't exist <em>creates</em> it and the publish is accepted — a typo goes
      unnoticed. With auto-creation off — as in the integration suite — the attach fails with
      <code>amqp:not-found</code> and <code>emitConfirmed()</code> reports <code>outcome: 'unsent'</code>
      straight away, as on RabbitMQ and Qpid, which declare nothing on their own. Kalahari behaves
      the same way: <code>auto_create_addresses</code> and <code>auto_create_queues</code> are on by
      default, and an <code>[[address_settings]]</code> block with <code>match = "#"</code> turns them
      off — see <a routerLink="/broker-topology">Broker topology</a>.
    </p>

    <h4>Vendor filters go where they belong</h4>

    <p>
      The <code>rabbitmq:stream-offset-spec</code> source filter is sent to RabbitMQ peers only. It
      is a vendor extension, and Qpid Broker-J doesn't merely ignore an unknown filter — it validates
      the filter set and closes the <strong>connection</strong>. The selector goes out as
      <code>amqp:sql-filter</code> to RabbitMQ and as the JMS selector
      (<code>apache.org:selector-filter:string</code>) to everyone else. Brand detection, from the
      peer's Open frame, picks the form.
    </p>

    <h3>Other AMQP 1.0 peers</h3>

    <p>
      The library speaks standard AMQP 1.0 and falls back to standard behaviour for a peer it doesn't
      recognise: bare addresses, no vendor filter, and a plain-text
      <a routerLink="/broker-topology">topology manifest</a>. Publishing, consuming and delivery
      verdicts are core protocol and should work; retry and DLQ depend on the peer tracking
      <code>delivery-count</code>, and a selector or a filter on the peer implementing it — the
      library checks the peer's attach, so one it ignores stops the consumer rather than passing
      everything. Nothing beyond the brokers here is covered by the suite, so treat it as untested
      rather than unsupported.
    </p>

    <h3>Running the suite yourself</h3>

    <p>
      Each broker has its configuration checked in under <code>integration/</code> —
      <code>definitions.json</code> for RabbitMQ, <code>broker.properties</code> for Artemis,
      <code>config.json</code> + <code>default.json</code> for Qpid — and they double as working
      examples. Docker and <code>openssl</code> (for the generated test PKI) are the only
      prerequisites:
    </p>

    <pre><code>npm run test:integration                                   # all brokers
npm run test:integration -- integration/specs/qpid.spec.ts  # one of them</code></pre>
  `,
})
export class BrokerSupportComponent {}
