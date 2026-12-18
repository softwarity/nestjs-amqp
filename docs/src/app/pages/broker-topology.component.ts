import { Component } from '@angular/core';
import { CodeComponent } from '../code/code.component';

@Component({
  selector: 'app-broker-topology',
  imports: [CodeComponent],
  template: `
    <h2>Broker topology</h2>

    <div class="callout">
      <strong>By design, the topology lives with the broker.</strong> The library opens senders and
      receivers on destinations declared broker-side — in a definitions file, the broker's
      configuration or an IaC script — and does not create them from the application.
    </div>

    <p>Why it is done that way:</p>

    <ul>
      <li><strong>Reviewed and versioned.</strong> Queues, streams, exchanges, dead-letter wiring and
        grants are infrastructure. Kept next to the broker, a change to them is a pull request like any
        other, and every environment runs the same topology.</li>
      <li><strong>One owner.</strong> Declared by each service at startup, the topology would be spread
        over every service, and two versions of one service could disagree on a queue's arguments —
        which most brokers cannot change once the queue exists.</li>
      <li><strong>Least privilege.</strong> A service only needs to send and consume. It never holds the
        rights to create, reconfigure or delete destinations on a shared broker.</li>
    </ul>

    <p>
      In practice, declare each destination before the service starts. One that is missing is reported,
      not papered over: the broker refuses the link with <code>amqp:not-found</code>, the library logs it
      once as an <code>ERROR</code> and does not retry, <code>send()</code> fails at once,
      <code>emit()</code> returns <code>false</code> and <code>emitConfirmed()</code> errors with
      <code>unsent</code>. On Artemis and Kalahari, turn auto-creation off to get a mistyped address
      caught that way (below). The topology manifest, at the end of this page, writes the snippets
      a service needs.
    </p>

    <h3>What you need to declare</h3>

    <table>
      <thead>
        <tr><th>For…</th><th>You need</th></tr>
      </thead>
      <tbody>
        <tr>
          <td>Each <code>&#64;Consume(addr)</code></td>
          <td>A <strong>classic or quorum queue</strong> at <code>addr</code>. Add <code>x-dead-letter-exchange</code> + <code>x-dead-letter-routing-key</code> if you set <code>dlq: true</code>.</td>
        </tr>
        <tr>
          <td>Each <code>&#64;Subscribe(addr)</code> (RabbitMQ)</td>
          <td>A <strong>stream queue</strong> at <code>addr</code> with an appropriate <code>x-max-age</code>.</td>
        </tr>
        <tr>
          <td>Any use of <code>send()</code> (request/reply)</td>
          <td>A <strong>stream queue</strong> at <code>replyStreamAddress</code> (default <code>&lt;appName&gt;.replies</code>). Short <code>x-max-age</code> (e.g. <code>5m</code>) is fine — replies are consumed almost immediately.</td>
        </tr>
        <tr>
          <td>Any consumer with <code>dlq: true</code></td>
          <td>A <strong>DLX</strong> (typically direct) + one or more <strong>DLQs</strong> (typically quorum) bound to it.</td>
        </tr>
      </tbody>
    </table>

    <h2>RabbitMQ 4.x (recommended)</h2>

    <p>
      RabbitMQ 4.x is the recommended broker: native AMQP 1.0 (no plugin needed since 4.0), streams
      (required for <code>&#64;Subscribe</code> and the reply queue), quorum queues, and v2
      addressing on by default.
    </p>

    <h3>definitions.json — the single source of truth</h3>

    <p>
      Mount a JSON definitions file at boot. RabbitMQ loads it once and creates the entities. Subsequent
      runs are idempotent. Below is a complete topology for a service named <code>my-service</code>
      with three work-queues (<code>orders.created</code>, <code>orders.shipped</code>,
      <code>payments.process</code>), one broadcast topic (<code>changes.bulletin</code>), the shared
      reply stream, and a catch-all DLQ.
    </p>

    <app-code lang="json">&#123;
  "rabbit_version": "4.0.0",
  "users": [
    &#123;
      "name": "my-service",
      "password": "change-me",
      "tags": ""
    &#125;
  ],
  "vhosts": [&#123; "name": "/" &#125;],
  "permissions": [
    &#123;
      "user": "my-service",
      "vhost": "/",
      "configure": ".*",
      "write": ".*",
      "read": ".*"
    &#125;
  ],

  "exchanges": [
    &#123;
      "name": "my-service.dlx",
      "vhost": "/",
      "type": "direct",
      "durable": true,
      "auto_delete": false,
      "internal": false,
      "arguments": &#123;&#125;
    &#125;
  ],

  "queues": [
    &#123;
      "name": "orders.created",
      "vhost": "/",
      "durable": true,
      "auto_delete": false,
      "arguments": &#123;
        "x-queue-type": "quorum",
        "x-dead-letter-exchange": "my-service.dlx",
        "x-dead-letter-routing-key": "orders.created"
      &#125;
    &#125;,
    &#123;
      "name": "orders.shipped",
      "vhost": "/",
      "durable": true,
      "auto_delete": false,
      "arguments": &#123;
        "x-queue-type": "quorum",
        "x-dead-letter-exchange": "my-service.dlx",
        "x-dead-letter-routing-key": "orders.shipped"
      &#125;
    &#125;,
    &#123;
      "name": "payments.process",
      "vhost": "/",
      "durable": true,
      "auto_delete": false,
      "arguments": &#123;
        "x-queue-type": "quorum",
        "x-dead-letter-exchange": "my-service.dlx",
        "x-dead-letter-routing-key": "payments.process"
      &#125;
    &#125;,

    &#123;
      "name": "my-service.dlq",
      "vhost": "/",
      "durable": true,
      "auto_delete": false,
      "arguments": &#123;
        "x-queue-type": "quorum"
      &#125;
    &#125;,

    &#123;
      "name": "my-service.replies",
      "vhost": "/",
      "durable": true,
      "auto_delete": false,
      "arguments": &#123;
        "x-queue-type": "stream",
        "x-max-age": "5m"
      &#125;
    &#125;,

    &#123;
      "name": "changes.bulletin",
      "vhost": "/",
      "durable": true,
      "auto_delete": false,
      "arguments": &#123;
        "x-queue-type": "stream",
        "x-max-age": "1h"
      &#125;
    &#125;
  ],

  "bindings": [
    &#123;
      "source": "my-service.dlx",
      "vhost": "/",
      "destination": "my-service.dlq",
      "destination_type": "queue",
      "routing_key": "orders.created",
      "arguments": &#123;&#125;
    &#125;,
    &#123;
      "source": "my-service.dlx",
      "vhost": "/",
      "destination": "my-service.dlq",
      "destination_type": "queue",
      "routing_key": "orders.shipped",
      "arguments": &#123;&#125;
    &#125;,
    &#123;
      "source": "my-service.dlx",
      "vhost": "/",
      "destination": "my-service.dlq",
      "destination_type": "queue",
      "routing_key": "payments.process",
      "arguments": &#123;&#125;
    &#125;
  ]
&#125;</app-code>

    <h3>rabbitmq.conf</h3>

    <p>Tell RabbitMQ to load the definitions on boot:</p>

    <app-code lang="text">management.load_definitions = /etc/rabbitmq/definitions.json

# AMQP 1.0 is enabled by default in 4.x. v2 addressing (/queues/&lt;name&gt;) is also
# default. The library detects RabbitMQ at the AMQP handshake and prepends
# /queues/ to bare addresses automatically — no config needed.
#
# Optional: tune consumer_timeout to be safely above the DLQ-browser hard TTL.
consumer_timeout = 1800000   # 30 min (default)</app-code>

    <h3>docker-compose snippet</h3>

    <app-code lang="text">services:
  rabbitmq:
    image: rabbitmq:4-management
    container_name: rabbitmq
    ports:
      - "5672:5672"       # AMQP 1.0 (and 0.9.1)
      - "15672:15672"     # Management UI
    volumes:
      - ./rabbitmq/definitions.json:/etc/rabbitmq/definitions.json:ro
      - ./rabbitmq/rabbitmq.conf:/etc/rabbitmq/rabbitmq.conf:ro
      - rabbitmq-data:/var/lib/rabbitmq

volumes:
  rabbitmq-data:</app-code>

    <h3>Where to put each piece in your repo</h3>

    <app-code lang="text">my-service/
├─ docker/
│  └─ rabbitmq/
│     ├─ rabbitmq.conf
│     └─ definitions.json   &lt;-- single source of truth
├─ docker-compose.yml
└─ src/
   └─ ...your NestJS app</app-code>

    <p>
      Commit <code>definitions.json</code> alongside your application code. Any change to the topology
      becomes a normal pull request — reviewable, replayable in CI, traceable in <code>git blame</code>.
    </p>

    <div class="callout warn">
      <strong>Don't forget to re-import after a destructive change.</strong> If you change a queue type
      (e.g. classic → quorum, or quorum → stream), RabbitMQ won't let you simply re-declare — the entity
      type is immutable. You need <code>docker compose down -v &amp;&amp; docker compose up -d</code> in
      dev, or in prod: delete the queue first via the Management UI / API, then re-import the
      definitions.
    </div>

    <h3>Kubernetes — Messaging Topology Operator</h3>

    <p>
      RabbitMQ's <a href="https://www.rabbitmq.com/kubernetes/operator/operator-overview">Cluster
      Operator</a> deploys the broker, a <code>RabbitmqCluster</code>. With its
      <a href="https://www.rabbitmq.com/kubernetes/operator/using-topology-operator">Messaging Topology
      Operator</a>, each service then declares its destinations in its own Helm chart: <code>Queue</code>,
      <code>Exchange</code> and <code>Binding</code> resources, plus <code>User</code> and
      <code>Permission</code> for its credentials and grants. <code>emitTopologyManifest</code> writes
      them for you (<code>&lt;broker&gt;.rabbitmq-operator.yaml</code>); an excerpt for the topology above:
    </p>

    <app-code lang="text">{{ rabbitOperator }}</app-code>

    <h2>Apache Artemis</h2>

    <p>
      Artemis (formerly ActiveMQ Artemis, now an Apache project of its own) speaks AMQP 1.0 natively on
      port 5672. The library detects it at the AMQP handshake and uses bare names — no config needed.
      Its images are published as <code>apache/artemis</code>; the integration suite pins
      <code>apache/artemis:2.57.0-alpine</code>.
    </p>

    <h3>Where the configuration goes — <code>broker.properties</code> via <code>etc-override/</code></h3>

    <p>
      On first boot the image's entrypoint runs <code>artemis create</code>, which generates the whole
      instance (<code>broker.xml</code> included), then copies every file of
      <code>/var/lib/artemis-instance/etc-override/</code> into its <code>etc/</code>. Artemis reads
      <code>etc/broker.properties</code> after <code>broker.xml</code> and applies each key on top of it.
      So a <code>broker.properties</code> dropped in <code>etc-override/</code> <strong>adds</strong> to
      the generated configuration instead of replacing it. Mounting a whole <code>broker.xml</code>
      under <code>etc/</code> instead makes the entrypoint believe the instance already exists — it then
      skips <code>artemis create</code> and the broker never starts.
    </p>

    <app-code lang="text">artemis:
  image: apache/artemis:2.57.0-alpine
  environment:
    ARTEMIS_USER: artemis
    ARTEMIS_PASSWORD: artemis
    ANONYMOUS_LOGIN: "false"
  volumes:
    - ./artemis:/var/lib/artemis-instance/etc-override:ro   # broker.properties (+ login.config for TLS)
  healthcheck:
    test: ["CMD-SHELL", "wget -qO- http://localhost:8161/console/ >/dev/null 2>&1 || exit 1"]</app-code>

    <h3>broker.properties — what the integration suite runs</h3>

    <p>
      This is the topology of <code>integration/artemis/broker.properties</code>, every scenario of the
      Artemis integration spec passes against it. Keys holding a dot are quoted.
    </p>

    <app-code lang="text"># Work queues (point-to-point = anycast): one address, one queue of the same name
addressConfigurations."orders.created".routingTypes=ANYCAST
addressConfigurations."orders.created".queueConfigs."orders.created".routingType=ANYCAST
addressConfigurations."my-service.dlq".routingTypes=ANYCAST
addressConfigurations."my-service.dlq".queueConfigs."my-service.dlq".routingType=ANYCAST

# Broadcast (multicast = pub/sub): no queue declared — every receiver that
# attaches gets a subscription queue of its own, so every subscriber sees
# every message. @Subscribe addresses, durable subscriptions...
addressConfigurations."changes.bulletin".routingTypes=MULTICAST
# ...and the reply address of send(): multicast too, so that every instance
# of a service sees every reply and keeps its own by correlation prefix.
addressConfigurations."my-service.replies".routingTypes=MULTICAST

# Dead letters: max-delivery-attempts ABOVE the consumer's maxDelivery, so
# that the library's reject() dead-letters, not the broker giving up first.
addressSettings."orders.created".deadLetterAddress=my-service.dlq
addressSettings."orders.created".maxDeliveryAttempts=5

# No auto-creation: a typo in an address fails the link attach (amqp:not-found)
# instead of creating a queue nobody reads. Subscription queues on multicast
# addresses are still created per subscriber.
addressSettings.#.autoCreateQueues=false
addressSettings.#.autoCreateAddresses=false</app-code>

    <p>The same topology, for a <code>broker.xml</code> you manage yourself:</p>

    <app-code lang="text">&lt;addresses&gt;
  &lt;address name="orders.created"&gt;
    &lt;anycast&gt;&lt;queue name="orders.created"&gt;&lt;durable&gt;true&lt;/durable&gt;&lt;/queue&gt;&lt;/anycast&gt;
  &lt;/address&gt;
  &lt;address name="my-service.dlq"&gt;
    &lt;anycast&gt;&lt;queue name="my-service.dlq"&gt;&lt;durable&gt;true&lt;/durable&gt;&lt;/queue&gt;&lt;/anycast&gt;
  &lt;/address&gt;
  &lt;address name="changes.bulletin"&gt;&lt;multicast/&gt;&lt;/address&gt;
  &lt;address name="my-service.replies"&gt;&lt;multicast/&gt;&lt;/address&gt;
&lt;/addresses&gt;
&lt;address-settings&gt;
  &lt;address-setting match="orders.created"&gt;
    &lt;dead-letter-address&gt;my-service.dlq&lt;/dead-letter-address&gt;
    &lt;max-delivery-attempts&gt;5&lt;/max-delivery-attempts&gt;
  &lt;/address-setting&gt;
  &lt;address-setting match="#"&gt;
    &lt;auto-create-queues&gt;false&lt;/auto-create-queues&gt;
    &lt;auto-create-addresses&gt;false&lt;/auto-create-addresses&gt;
  &lt;/address-setting&gt;
&lt;/address-settings&gt;</app-code>

    <h3>Kubernetes — ArtemisCloud operator</h3>

    <p>
      The <a href="https://arkmq.org/">ArtemisCloud operator</a> deploys the broker and takes the same
      broker properties: each
      line becomes an item of <code>spec.brokerProperties</code> in the broker's resource —
      <code>ActiveMQArtemis</code> in the released operator (2.2), whose <code>ActiveMQArtemisAddress</code>
      resource is deprecated in favour of these properties; <code>BrokerCluster</code>, its successor
      on the operator's main branch, takes the same field. The topology is the broker's, declared once
      for every service. <code>emitTopologyManifest</code> writes the lines a service needs
      (<code>&lt;broker&gt;.artemis.properties</code>).
    </p>

    <app-code lang="text">{{ artemisOperator }}</app-code>

    <h3>TLS and SASL EXTERNAL</h3>

    <p>
      Acceptors are broker properties too. The suite runs two: TLS with SASL PLAIN, and TLS with a
      mandatory client certificate authenticated by SASL EXTERNAL. Artemis reads PEM files directly
      (<code>keyStoreType=PEM</code>), so no Java key store is needed.
    </p>

    <app-code lang="text">acceptorConfigurations.amqps.factoryClassName=org.apache.activemq.artemis.core.remoting.impl.netty.NettyAcceptorFactory
acceptorConfigurations.amqps.params.host=0.0.0.0
acceptorConfigurations.amqps.params.port=5671
acceptorConfigurations.amqps.params.protocols=AMQP
acceptorConfigurations.amqps.params.sslEnabled=true
acceptorConfigurations.amqps.params.keyStoreType=PEM
acceptorConfigurations.amqps.params.keyStorePath=/var/lib/artemis-instance/tls/server.pem   # key + chain

acceptorConfigurations.amqpsext.factoryClassName=org.apache.activemq.artemis.core.remoting.impl.netty.NettyAcceptorFactory
acceptorConfigurations.amqpsext.params.host=0.0.0.0
acceptorConfigurations.amqpsext.params.port=5673
acceptorConfigurations.amqpsext.params.protocols=AMQP
acceptorConfigurations.amqpsext.params.sslEnabled=true
acceptorConfigurations.amqpsext.params.keyStoreType=PEM
acceptorConfigurations.amqpsext.params.keyStorePath=/var/lib/artemis-instance/tls/server.pem
acceptorConfigurations.amqpsext.params.trustStoreType=PEM
acceptorConfigurations.amqpsext.params.trustStorePath=/var/lib/artemis-instance/tls/ca.crt
acceptorConfigurations.amqpsext.params.needClientAuth=true
acceptorConfigurations.amqpsext.params.saslMechanisms=EXTERNAL
acceptorConfigurations.amqpsext.params.securityDomain=cert</app-code>

    <p>
      The <code>cert</code> security domain maps the certificate's subject to a user. JAAS reads a single
      file, so it goes in a <code>login.config</code> placed in <code>etc-override/</code> next to the
      domain the image generates — see <code>integration/artemis/login.config</code>,
      <code>cert-users.properties</code> (<code>integ-client=CN=integ-client</code>) and
      <code>cert-roles.properties</code>.
    </p>

    <h3>Key differences from RabbitMQ</h3>

    <ul>
      <li><strong>No streams.</strong> Broadcast is a <code>multicast</code> address: each receiver gets
        its own subscription queue on attach (handled by the broker — the library opens the receiver as
        usual).</li>
      <li><strong>Reply address.</strong> Multicast as well, which gives <code>send()</code> the same
        property as a RabbitMQ stream: every instance sees every reply and keeps its own. An
        <code>anycast</code> queue would hand each reply to one instance only, and a reply landing on the
        wrong one is dropped while its caller times out.</li>
      <li><strong>Durable subscriptions.</strong> <code>&#64;Subscribe(addr, &#123; durable: 'name' &#125;)</code>
        on a multicast address: Artemis keeps the subscription queue — and keeps filling it — while every
        instance is away.</li>
      <li><strong>Selectors.</strong> <code>&#64;Subscribe(addr, &#123; selector: "region = 'eu'" &#125;)</code>
        is sent as a JMS selector, which Artemis applies on the subscription queue.</li>
      <li><strong>Bare addresses.</strong> No prefix needed — the library detects Artemis and skips
        the <code>/queues/</code> prefix automatically.</li>
      <li><strong>DLQ semantics.</strong> Artemis tracks delivery attempts itself
        (<code>max-delivery-attempts</code>). Keep it above the consumer's <code>maxDelivery</code>, so
        that the library's retry policy decides.</li>
    </ul>

    <h2>Apache Qpid Broker-J</h2>

    <p>
      Qpid Broker-J speaks AMQP 1.0 natively. Topology lives in the virtual host's
      <code>config.json</code> (or the web console at port 8080 for browse/declare) and nothing is
      created on demand. The library detects Qpid and uses bare names automatically.
    </p>

    <p>
      Qpid has no stream queue, but a receiver attaching to an <strong>exchange</strong> gets a queue of
      its own bound to it. Declare <code>&#64;Subscribe</code> addresses and the reply address as
      <code>fanout</code> exchanges: fan-out, multi-instance <code>send()</code>, durable subscriptions
      and selectors then work as on Artemis — all verified by the integration suite
      (<code>integration/qpid/default.json</code>).
    </p>

    <app-code lang="json">&#123;
  "queues": [
    &#123; "name": "orders.created", "type": "standard", "durable": true,
      "alternateBinding": &#123; "destination": "my-service.dlq" &#125;, "maximumDeliveryAttempts": 3 &#125;,
    &#123; "name": "my-service.dlq", "type": "standard", "durable": true &#125;
  ],
  "exchanges": [
    &#123; "name": "changes.bulletin", "type": "fanout", "durable": true &#125;,
    &#123; "name": "my-service.replies", "type": "fanout", "durable": true &#125;
  ]
&#125;</app-code>

    <p>
      Dead letters on Qpid: it answers a <code>rejected</code> outcome by redelivering the message, so
      it is the queue's own <code>maximumDeliveryAttempts</code> — set to the consumer's
      <code>maxDelivery</code> — that routes it to the alternate binding.
    </p>

    <h2>Kalahari</h2>

    <p>
      <a href="https://softwarity.github.io/kalahari/en/#/concepts">Kalahari</a> speaks AMQP 1.0
      natively and follows the Artemis model: an <strong>anycast</strong> address with its queue for
      <code>&#64;Consume</code>, a <strong>multicast</strong> address for <code>&#64;Subscribe</code> and the
      reply address of <code>send()</code>. The library uses bare names, no config needed. The topology
      lives in <code>kalahari.toml</code>, read from <code>/etc/kalahari/</code>; on Kubernetes each
      service can declare its own with the Kalahari operator (below).
    </p>

    <h3>kalahari.toml</h3>

    <p>
      The same topology as the RabbitMQ and Artemis examples above, with the service's user and its
      grants. The integration suite runs on <code>integration/kalahari/kalahari.toml</code>.
    </p>

    <app-code lang="text">{{ kalahariToml }}</app-code>

    <div class="callout warn">
      <strong>Turn auto-creation off.</strong> Like Artemis, Kalahari creates an address it does not
      know by default (<code>auto_create_addresses</code> and <code>auto_create_queues</code> are
      <code>true</code>): a publish to a mistyped address comes back <code>accepted</code> and the
      message is lost. The <code>match = "#"</code> block above turns it off, and the attach then fails
      with <code>amqp:not-found</code> (<code>emitConfirmed()</code> errors with <code>unsent</code>),
      like RabbitMQ and Qpid. Both behaviours were checked against Kalahari with the integration
      suite's missing-destination scenario. Subscription queues on multicast addresses are still
      created per subscriber, under the <code>create_non_durable_queue</code> grant.
    </div>

    <h3>docker-compose snippet</h3>

    <app-code lang="text">{{ kalahariCompose }}</app-code>

    <h3>Kubernetes — each service declares its own destinations</h3>

    <p>
      The <a href="https://softwarity.github.io/kalahari-operator/">Kalahari operator</a> deploys the
      broker — a <code>KalahariCluster</code>, one node or a Raft cluster of three and more — and writes
      the <code>KalahariBroker</code> of the same name that <code>brokerRef</code> names; it also
      connects to a broker deployed otherwise, through a <code>KalahariBroker</code> you write. A
      service's Helm chart then declares what it uses next to its Deployment: a
      <code>KalahariAddress</code> per destination, a <code>KalahariUser</code> whose generated
      credentials land in a Secret, and a <code>KalahariPermission</code> with its grants. The operator
      applies them through the broker's admin API, and removes them with the resources.
      <code>emitTopologyManifest</code> writes them for you (<code>&lt;broker&gt;.kalahari-operator.yaml</code>),
      as it writes the <code>kalahari.toml</code> lines (<code>&lt;broker&gt;.kalahari.toml</code>).
    </p>

    <app-code lang="text">{{ kalahariOperator }}</app-code>

    <p>
      The Secret (<code>&lt;release&gt;-kalahari</code>) carries <code>username</code>,
      <code>password</code>, <code>host</code>, <code>amqpPort</code> and a ready
      <code>amqpUrl</code>; mount it with <code>envFrom</code> and hand <code>amqpUrl</code> to
      <code>AmqpModule.forRoot(&#123; url &#125;)</code>. The catch-all <code>match = "#"</code> that turns
      auto-creation off belongs to the broker's own <code>kalahari.toml</code> (its ConfigMap), not to
      a service's chart.
    </p>

    <h3>Key differences from Artemis</h3>

    <ul>
      <li><strong>AMQP filters applied.</strong> <code>filter: &#123; properties, applicationProperties, sql &#125;</code>
        is applied and echoed back on any receiver, together with a selector — where Artemis and Qpid
        leave the AMQP filter expressions out and the library stops the consumer.</li>
      <li><strong>Selectors on the body.</strong> A JMS selector can also test the body with
        <code>JSONPATH '…'</code> (RFC 9535) and <code>XPATH '…'</code>, e.g.
        <code>region = 'emea' AND JSONPATH '$.items[?&#64;.price &gt; 100]'</code>.</li>
      <li><strong>No-local per connection.</strong> <code>filter: &#123; noLocal: true &#125;</code> leaves out
        the messages of the consumer's own connection only. Artemis goes by container id, which all the
        instances of a service share.</li>
      <li><strong>Grants add up.</strong> Every <code>[[security]]</code> block that matches an address
        grants its permissions; there is no deny rule. Without any block, every authenticated user may
        do everything (Kalahari logs a warning).</li>
      <li><strong>DLQ semantics</strong> as on Artemis: keep <code>max_delivery_attempts</code> above
        the consumer's <code>maxDelivery</code>.</li>
    </ul>

    <h2>Topology verification at boot — optional pattern</h2>

    <p>
      Some teams want a sanity check that the broker is in the expected state. Since this library
      doesn't call the Management API, you can implement it yourself:
    </p>

    <ul>
      <li><strong>RabbitMQ</strong> — hit <code>GET /api/queues/%2F/&lt;queue&gt;</code> on the
        Management API and assert HTTP 200 in a healthcheck.</li>
      <li><strong>Artemis</strong> — JMX or the Jolokia REST endpoint.</li>
    </ul>

    <p>
      This is opt-in: nothing in this library does it for you. The reasoning is that production
      deployments should fail loudly at infra provisioning time (Terraform plan, Helm upgrade,
      definitions import) — not silently at app startup.
    </p>

    <h2>Auto-generated topology manifest — opt-in</h2>

    <p>
      The library can write <strong>broker-side ready snippets</strong> of the topology your service
      expects — <strong>one file per broker format and Kubernetes operator</strong>, all at boot, <strong>without ever
      connecting to a broker</strong>. Useful when bootstrapping a new service offline, when onboarding
      an operator, or as a living source of truth in a PR description ("here's what I need declared
      broker-side").
    </p>

    <p>Opt in per broker:</p>

    <app-code lang="ts">AmqpModule.forRoot(&#123;
  url: 'amqp://localhost:5672',
  username: 'guest', password: 'guest',
  emitTopologyManifest: true,   // ← enables the manifest
&#125;);</app-code>

    <p>
      At <code>onModuleInit</code> (right after the consumer-explorer has wired every
      <code>&#64;Consume</code> / <code>&#64;Subscribe</code>), the library writes one file per known
      target to <code>os.tmpdir() / amqp-topology / &lt;brokerName&gt;.&lt;target&gt;.&lt;ext&gt;</code>.
      Each file is a ready-to-merge snippet for its target broker — pick the one matching your stack.
      Works <strong>even when <code>enabled: false</code> or the broker is unreachable</strong>: the
      generation is purely static, derived from your decorators and options.
    </p>

    <app-code lang="text">[AmqpConsumerExplorer] broker 'default': 4 consumer(s)
[AmqpConsumerExplorer]   - &#64;Consume orders.create -&gt; OrdersListener.onCreate
[AmqpConsumerExplorer]   - &#64;Consume payments.process -&gt; PaymentListener.onPayment
[AmqpConsumerExplorer]   - &#64;Consume orders.ship -&gt; OrdersListener.onShip
[AmqpConsumerExplorer]   - &#64;Subscribe changes.bulletin -&gt; BulletinPublisher.onChanged
[AmqpConsumerExplorer] broker 'default': topology manifests written:
[AmqpConsumerExplorer]   - /tmp/amqp-topology/default.rabbitmq.json
[AmqpConsumerExplorer]   - /tmp/amqp-topology/default.rabbitmq-operator.yaml
[AmqpConsumerExplorer]   - /tmp/amqp-topology/default.artemis.xml
[AmqpConsumerExplorer]   - /tmp/amqp-topology/default.artemis.properties
[AmqpConsumerExplorer]   - /tmp/amqp-topology/default.qpid.json
[AmqpConsumerExplorer]   - /tmp/amqp-topology/default.kalahari.toml
[AmqpConsumerExplorer]   - /tmp/amqp-topology/default.kalahari-operator.yaml</app-code>

    <p>What goes into each manifest:</p>
    <ul>
      <li>One queue per <code>&#64;Consume(addr)</code> (quorum on RabbitMQ, anycast on Artemis and Kalahari, …)</li>
      <li>One stream / topic per <code>&#64;Subscribe(addr)</code> (stream on RabbitMQ, multicast on Artemis and Kalahari, fanout exchange on Qpid)</li>
      <li>The <code>replyStreamAddress</code> if declared (used by <code>send()</code>) — a broadcast destination too: stream, multicast address, fanout exchange</li>
      <li>The <code>defaultDlqAddress</code> if declared, and the dead-letter wiring of every consumer queue to it — set up front, so that turning <code>dlq: true</code> on later needs no broker-side change</li>
      <li>For the Kalahari operator, the service's <code>KalahariUser</code> and its <code>KalahariPermission</code>; in <code>kalahari.toml</code>, the matching grants, commented out</li>
    </ul>

    <table>
      <thead><tr><th>Brand</th><th>Format</th><th>Example file</th></tr></thead>
      <tbody>
        <tr><td>RabbitMQ</td><td><code>definitions.json</code> snippet (queues + exchanges + bindings)</td><td><code>default.rabbitmq.json</code></td></tr>
        <tr><td>Artemis</td><td><code>broker.xml</code> snippet (<code>&lt;addresses&gt;</code> + <code>&lt;address-settings&gt;</code>)</td><td><code>default.artemis.xml</code></td></tr>
        <tr><td>RabbitMQ on Kubernetes</td><td>Messaging Topology Operator resources (<code>Queue</code>, <code>Exchange</code>, <code>Binding</code>)</td><td><code>default.rabbitmq-operator.yaml</code></td></tr>
        <tr><td>Artemis</td><td><code>broker.properties</code> lines — also the <code>spec.brokerProperties</code> of the ArtemisCloud operator's broker resource</td><td><code>default.artemis.properties</code></td></tr>
        <tr><td>Qpid Broker-J</td><td><code>config.json</code> snippet</td><td><code>default.qpid.json</code></td></tr>
        <tr><td>Kalahari</td><td><code>kalahari.toml</code> snippet (<code>[[addresses]]</code> + <code>[[address_settings]]</code>)</td><td><code>default.kalahari.toml</code></td></tr>
        <tr><td>Kalahari on Kubernetes</td><td>Kalahari operator resources (<code>KalahariAddress</code>, <code>KalahariUser</code>, <code>KalahariPermission</code>)</td><td><code>default.kalahari-operator.yaml</code></td></tr>
      </tbody>
    </table>

    <p>
      When the option is <code>false</code> or omitted (the default), the library logs a one-line hint
      at boot so the feature stays discoverable:
    </p>

    <app-code lang="text">[AmqpConsumerExplorer] broker 'default': set \`emitTopologyManifest: true\` to get
       ready-to-merge topology snippets written to os.tmpdir() at boot</app-code>

    <div class="callout">
      <strong>Side effect.</strong> When enabled, seven files are written at every boot. Pick the option
      per broker — useful to enable in dev only, switch off in prod.
    </div>

    <div class="callout warn">
      <strong>Snippets to merge.</strong> The manifest says what your service expects; the topology
      itself stays where it is declared — your broker configuration or IaC. The manifest is meant to
      be merged into your existing <code>definitions.json</code> / <code>broker.xml</code> / IaC
      scripts, not run as-is in prod.
    </div>
  `,
})
export class BrokerTopologyComponent {
  protected readonly rabbitOperator = `# templates/rabbitmq.yaml in the service's chart (written by emitTopologyManifest)
apiVersion: rabbitmq.com/v1beta1
kind: Queue
metadata:
  name: orders-created
spec:
  name: "orders.created"
  type: quorum
  durable: true
  arguments:
    x-dead-letter-exchange: "my-service.dlx"
    x-dead-letter-routing-key: "orders.created"
  rabbitmqClusterReference:
    name: rabbitmq                 # your RabbitmqCluster
---
apiVersion: rabbitmq.com/v1beta1
kind: Binding
metadata:
  name: my-service-dlq-orders-created
spec:
  source: "my-service.dlx"
  destination: "my-service.dlq"
  destinationType: queue
  routingKey: "orders.created"
  rabbitmqClusterReference:
    name: rabbitmq
---
apiVersion: rabbitmq.com/v1beta1
kind: Queue
metadata:
  name: changes-bulletin
spec:
  name: "changes.bulletin"
  type: stream
  durable: true
  arguments:
    x-max-age: "1h"
  rabbitmqClusterReference:
    name: rabbitmq
# ...the DLX Exchange, the DLQ and the reply stream the same way.`;

  protected readonly artemisOperator = `apiVersion: broker.amq.io/v1beta1
kind: ActiveMQArtemis
metadata:
  name: artemis
spec:
  brokerProperties:
    - addressConfigurations."orders.created".routingTypes=ANYCAST
    - addressConfigurations."orders.created".queueConfigs."orders.created".routingType=ANYCAST
    - addressConfigurations."my-service.dlq".routingTypes=ANYCAST
    - addressConfigurations."my-service.dlq".queueConfigs."my-service.dlq".routingType=ANYCAST
    - addressConfigurations."changes.bulletin".routingTypes=MULTICAST
    - addressConfigurations."my-service.replies".routingTypes=MULTICAST
    - addressSettings."orders.created".deadLetterAddress=my-service.dlq
    - addressSettings."orders.created".maxDeliveryAttempts=5
    - addressSettings.#.autoCreateQueues=false
    - addressSettings.#.autoCreateAddresses=false`;

  protected readonly kalahariToml = `[[listeners]]
name = "amqp"
bind = "0.0.0.0:5672"
sasl_mechanisms = ["PLAIN"]
tls = { cert = "/etc/kalahari/tls/server.crt", key = "/etc/kalahari/tls/server.key" }
# Without TLS, PLAIN is refused unless allow_plain_without_tls = true.

# --- User and grants -------------------------------------------------------
[[users]]
name = "my-service"
# echo -n 'the password' | kalahari hash-password   (or password = "…" in clear)
password_hash = ["SCRAM-SHA-256$4096:…", "SCRAM-SHA-512$4096:…"]
roles = ["my-service"]

[[security]]                      # work queue: publish and consume
match = "orders.created"
send = ["my-service"]
consume = ["my-service"]

[[security]]                      # dead letters: read by the DLQ browser
match = "my-service.dlq"
consume = ["my-service"]
browse = ["my-service"]

[[security]]                      # broadcast and replies: a subscription per receiver
match = "changes.bulletin"
send = ["my-service"]
consume = ["my-service"]
create_non_durable_queue = ["my-service"]
# create_durable_queue = ["my-service"]   # for @Subscribe(…, { durable: 'name' })

[[security]]
match = "my-service.replies"
send = ["my-service"]
consume = ["my-service"]
create_non_durable_queue = ["my-service"]

# --- Work queues (anycast: a queue named like the address) -----------------
[[addresses]]
name = "orders.created"
routing = ["anycast"]

[[addresses]]
name = "my-service.dlq"
routing = ["anycast"]

# --- Broadcast (multicast: every receiver gets a subscription of its own) ---
[[addresses]]
name = "changes.bulletin"
routing = ["multicast"]

[[addresses]]
name = "my-service.replies"     # send()'s reply address: every instance sees every reply
routing = ["multicast"]

# --- Dead letters: attempts ABOVE the consumer's maxDelivery ----------------
[[address_settings]]
match = "orders.created"
dead_letter_address = "my-service.dlq"
max_delivery_attempts = 5
# expiry_address = "my-service.expired"   # where expired messages go, if you use a TTL

# --- No auto-creation: a mistyped address fails with amqp:not-found ---------
[[address_settings]]
match = "#"
auto_create_addresses = false
auto_create_queues = false`;

  protected readonly kalahariCompose = `services:
  kalahari:
    image: softwarity/kalahari
    ports:
      - "5672:5672"       # AMQP 1.0
      - "8161:8161"       # web console and admin API
    volumes:
      - ./kalahari:/etc/kalahari:ro          # kalahari.toml (+ tls/)
      - kalahari-data:/var/lib/kalahari

volumes:
  kalahari-data:`;

  protected readonly kalahariOperator = `# templates/kalahari.yaml in the service's chart
apiVersion: kalahari.softwarity.io/v1alpha1
kind: KalahariAddress
metadata: { name: {{ .Release.Name }}-orders }
spec:
  brokerRef: { name: kalahari, namespace: messaging }
  address: orders.created
  routing: [anycast]
  queues:
    - { name: orders.created }
  settings:
    deadLetterAddress: my-service.dlq
    maxDeliveryAttempts: 5
---
apiVersion: kalahari.softwarity.io/v1alpha1
kind: KalahariAddress
metadata: { name: {{ .Release.Name }}-bulletin }
spec:
  brokerRef: { name: kalahari, namespace: messaging }
  address: changes.bulletin
  routing: [multicast]
# my-service.dlq (anycast) and my-service.replies (multicast): declared the same way
---
apiVersion: kalahari.softwarity.io/v1alpha1
kind: KalahariUser
metadata: { name: {{ .Release.Name }} }
spec:
  brokerRef: { name: kalahari, namespace: messaging }
  username: my-service          # credentials in the Secret {{ .Release.Name }}-kalahari
---
apiVersion: kalahari.softwarity.io/v1alpha1
kind: KalahariPermission
metadata: { name: {{ .Release.Name }} }
spec:
  brokerRef: { name: kalahari, namespace: messaging }
  users: [{{ .Release.Name }}]
  rules:
    - addresses: [orders.created]
      permissions: [send, consume]
    - addresses: [changes.bulletin]
      permissions: [send, consume, createNonDurableQueue]`;
}
