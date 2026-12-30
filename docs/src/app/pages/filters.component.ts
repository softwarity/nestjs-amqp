import { Component, ChangeDetectionStrategy } from '@angular/core';
import { RouterLink } from '@angular/router';
import { CodeComponent } from '../code/code.component';

@Component({
  selector: 'app-filters',
  imports: [CodeComponent, RouterLink],
  changeDetection: ChangeDetectionStrategy.Eager,
  template: `
    <h2>Selectors &amp; filters</h2>

    <p>
      A consumer can ask the broker for some messages only. The broker evaluates the condition, so the handler never receives — nor acknowledges — the others. Two options, on
      <code>&#64;Consume</code> and <code>&#64;Subscribe</code> alike, applied together (AND):
    </p>

    <table>
      <thead>
        <tr>
          <th>Option</th>
          <th>On the wire</th>
          <th>Matches</th>
        </tr>
      </thead>
      <tbody>
        <tr>
          <td><code>selector</code></td>
          <td><code>apache.org:selector-filter:string</code> (JMS selector); <code>amqp:sql-filter</code> on RabbitMQ</td>
          <td>application properties — <code>"region = 'eu' AND amount &gt; 100"</code>; on Kalahari also <code>JSONPATH '…'</code> and <code>XPATH '…'</code> on the body</td>
        </tr>
        <tr>
          <td><code>filter.properties</code></td>
          <td><code>amqp:properties-filter</code> (<code>0x173</code>)</td>
          <td>standard properties, by their <code>MessageProperties</code> names: equality, <code>&amp;p:</code> prefix, <code>&amp;s:</code> suffix</td>
        </tr>
        <tr>
          <td><code>filter.applicationProperties</code></td>
          <td><code>amqp:application-properties-filter</code> (<code>0x174</code>)</td>
          <td>application properties: equality, <code>&amp;p:</code> / <code>&amp;s:</code></td>
        </tr>
        <tr>
          <td><code>filter.sql</code></td>
          <td><code>amqp:sql-filter</code> (<code>0x120</code>)</td>
          <td>the AMQP SQL dialect: <code>h.priority</code> (header), <code>p.subject</code> (properties), any other name an application property</td>
        </tr>
        <tr>
          <td><code>filter.noLocal</code></td>
          <td><code>apache.org:no-local-filter:list</code></td>
          <td>leaves out the messages published on the consumer's own connection</td>
        </tr>
      </tbody>
    </table>

    <app-code lang="ts">&#64;Subscribe('orders', &#123; selector: "JSONPATH '$.items[?&#64;.price &gt; 100]'", filter: &#123; properties: &#123; subject: '&amp;p:order.' &#125;, applicationProperties: &#123; region: 'emea' &#125;, sql: "p.subject LIKE 'order.%' AND amount &gt; 100", noLocal: true, &#125;, &#125;) onOrder(order: Order): void &#123; … &#125;</app-code>

    <p>Typos are caught when the class is declared: an unknown option or property, a value of the wrong type, an empty map or expression.</p>

    <h3>What the broker applies — checked</h3>

    <p>A filter the broker ignores would hand the handler <strong>everything</strong>. AMQP has the broker echo, in its attach, the filters it applies; the library compares:</p>

    <ul>
      <li>all echoed — the consumer runs, and logs <code>receiver 'orders' attached, filters applied by the broker: jms-selector, properties-filter</code>;</li>
      <li>one left out — the consumer is stopped with an <code>AmqpFilterError</code>, <code>reason: 'not-applied'</code>, <code>filters</code> naming the missing ones;</li>
      <li>refused (<code>amqp:invalid-field</code>: a syntax error, a wrong type) — stopped the same way, <code>reason: 'refused'</code>, with the broker's <code>condition</code> and <code>description</code>.</li>
    </ul>

    <app-code lang="text">ERROR [BrokerConnection:default] the broker refused the filter sql-filter on 'orders': amqp:invalid-field - invalid SQL filter: invalid selector at 8: expected a value</app-code>

    <h3>Per broker</h3>

    <table>
      <thead>
        <tr>
          <th></th>
          <th>RabbitMQ 4.x</th>
          <th>Artemis</th>
          <th>Qpid Broker-J</th>
          <th>Kalahari</th>
        </tr>
      </thead>
      <tbody>
        <tr>
          <td><code>selector</code></td>
          <td>⚠️ streams only, as an SQL filter</td>
          <td>✅</td>
          <td>✅</td>
          <td>✅ with <code>JSONPATH</code> / <code>XPATH</code></td>
        </tr>
        <tr>
          <td>properties, application properties, SQL</td>
          <td>⚠️ streams only; not an SQL filter beside property filters</td>
          <td>❌ consumer stopped</td>
          <td>❌ consumer stopped</td>
          <td>✅</td>
        </tr>
        <tr>
          <td><code>noLocal</code></td>
          <td>❌ consumer stopped</td>
          <td>⚠️ "local" = same container id</td>
          <td>✅</td>
          <td>✅</td>
        </tr>
      </tbody>
    </table>

    <ul>
      <li><strong>RabbitMQ</strong> filters on stream queues only, and echoes a filter on a quorum queue while ignoring it: the library refuses a selector or a content filter on <code>&#64;Consume</code> there (<code>reason: 'unsupported'</code>). On one link it leaves an SQL filter — the selector is one — out of its attach when property filters come with it.</li>
      <li><strong>Artemis</strong> decides what is local by the connection's container id: the broker <code>name</code>, which every instance of a service shares. No-local there leaves out what any of them publishes.</li>
    </ul>

    <p>Bodies a body selector reads: <a routerLink="/raw-bodies">Raw bodies</a>. Whole matrix: <a routerLink="/broker-support">Broker support</a>.</p>
  `,
})
export class FiltersComponent {}
