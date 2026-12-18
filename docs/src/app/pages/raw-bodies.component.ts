import { Component } from '@angular/core';
import { RouterLink } from '@angular/router';
import { CodeComponent } from '../code/code.component';

@Component({
  selector: 'app-raw-bodies',
  imports: [CodeComponent, RouterLink],
  template: `
    <h2>Raw bodies — text, XML, bytes</h2>

    <p>
      JSON is the default: the <a routerLink="/serialization">codec</a> writes it and parses it back. To
      put a string or bytes on the wire <strong>as they are</strong> — an XML document, a CSV line, an
      image — pick a body <code>format</code>, per message, per destination or per consumer.
    </p>

    <table>
      <thead><tr><th><code>format</code></th><th>On the wire</th><th>The handler gets</th></tr></thead>
      <tbody>
        <tr>
          <td><code>'json'</code> (default)</td>
          <td>the codec's JSON, in an AMQP string</td>
          <td>the decoded value</td>
        </tr>
        <tr>
          <td><code>'text'</code></td>
          <td>the string, as an AMQP string (<code>amqp-value</code>, a JMS <code>TextMessage</code>)</td>
          <td>the string, untouched — from an AMQP string, or from <code>data</code> sections read as UTF-8</td>
        </tr>
        <tr>
          <td><code>'binary'</code></td>
          <td>one <code>data</code> section (a JMS <code>BytesMessage</code>), from a <code>Buffer</code>,
            a <code>Uint8Array</code>, an <code>ArrayBuffer</code> or a string (UTF-8)</td>
          <td>a <code>Buffer</code> — from <code>data</code> sections (joined), AMQP binary, or an AMQP string</td>
        </tr>
      </tbody>
    </table>

    <p>
      Text <strong>in a <code>data</code> section</strong> — what most non-JMS clients send, and what a
      broker reads as XML or JSON by its content type — is <code>'binary'</code> with a
      <code>contentType</code>.
    </p>

    <h3>Sending</h3>

    <app-code lang="ts">// Per message
this.orders.emit(xml, &#123; format: 'text', contentType: 'application/xml' &#125;);
this.images.emit(png, &#123; format: 'binary', contentType: 'image/png' &#125;);

// Per destination — every publish through the handle; a call can still override
&#64;AmqpQueue('invoices', &#123; format: 'text', contentType: 'application/xml' &#125;)
private readonly invoices!: AmqpQueue&lt;string&gt;;

this.amqp.topic&lt;Buffer&gt;('images', &#123; format: 'binary' &#125;);   // AmqpDestinations</app-code>

    <p>
      <code>contentType</code> is a shorthand for <code>properties.content_type</code>, which wins when
      both are set. <code>emit()</code>, <code>emitConfirmed()</code> and <code>send()</code> all take
      <code>format</code> and <code>contentType</code>. A payload that does not fit its format — an
      object sent as <code>'text'</code> — is a programming error: <code>emit()</code> throws,
      <code>emitConfirmed()</code> and <code>send()</code> error their Observable.
    </p>

    <h3>Receiving</h3>

    <app-code lang="ts">&#64;Consume('invoices', &#123; format: 'text' &#125;)
onInvoice(xml: string, &#64;AmqpProperty('content_type') contentType?: string): void &#123; … &#125;

&#64;Subscribe('images')
onImage(&#64;AmqpBody('binary') png: Buffer): void &#123; … &#125;   // overrides the consumer's format</app-code>

    <p>
      A body that cannot be read the way the handler asked — <code>'text'</code> asked of an AMQP map —
      fails the message: the consumer's <a routerLink="/retry-and-dlq">error policy</a> settles it, as
      for a handler that throws.
    </p>

    <div class="callout">
      <strong>JSON in data sections.</strong> The default JSON format reads JSON sent in
      <code>data</code> sections too — how Go, .NET or Python clients usually send it. Until 1.4 such a
      body reached the handler as rhea's section object.
    </div>

    <h3>XML, and a broker that reads it</h3>

    <p>
      Brokers that filter on the body read XML from an AMQP string or from a <code>data</code> section
      with an XML content type — both forms above. With Kalahari, for instance:
    </p>

    <app-code lang="ts">&#64;AmqpTopic('orders')
private readonly orders!: AmqpTopic&lt;object | string&gt;;

// JSON order: the default format
this.orders.emit(&#123; id: 'A1', items: [&#123; price: 450 &#125;] &#125;, &#123; applicationProperties: &#123; region: 'emea' &#125; &#125;);
// XML order: the document as it is
this.orders.emit('&lt;order id="X1"&gt;&lt;item price="450"/&gt;&lt;/order&gt;', &#123;
  format: 'text',
  contentType: 'application/xml',
  applicationProperties: &#123; region: 'emea' &#125;,
&#125;);

&#64;Subscribe('orders', &#123; selector: "region = 'emea' AND XPATH '/order/item[&#64;price &gt; 100]'", format: 'text' &#125;)
onLargeXmlOrder(xml: string): void &#123; … &#125;</app-code>

    <p>See <a routerLink="/filters">Selectors &amp; filters</a>.</p>
  `,
})
export class RawBodiesComponent {}
