import * as os from 'node:os';
import * as path from 'node:path';
import * as fs from 'node:fs';
import type { BrokerBrand } from './broker-connection';

/**
 * Topology manifest generator — emits a broker-side ready snippet listing the
 * resources this service expects to find on its broker.
 *
 * The library never declares topology at runtime; the manifest is a hint for
 * the operator: "to make this service work, declare these queues / exchanges
 * / bindings broker-side". One file per broker and per target, in the format
 * that target consumes natively: RabbitMQ `definitions.json` and Messaging
 * Topology Operator YAML, Artemis `broker.xml` and `broker.properties` (also
 * the `spec.brokerProperties` of the ArtemisCloud broker resource), Qpid
 * JSON, Kalahari `kalahari.toml` and Kalahari operator YAML, a generic text
 * fallback.
 *
 * Opt-in via `BrokerOptions.emitTopologyManifest = true`. When disabled, the
 * library logs a one-line hint at boot so the feature stays discoverable.
 */

/** One destination this service consumes from. Drives the queue declaration
 *  and the DLX wiring (when the broker has a default DLQ address configured). */
export interface ExpectedDestination {
  /** `'queue'` = classic / quorum (work-queue, point-to-point);
   *  `'stream'` = stream-backed broadcast (broker-specific support). */
  readonly kind: 'queue' | 'stream';
  readonly address: string;
  /** Whether this destination's consumer enables `dlq: true` — only affects
   *  the **runtime** behaviour (reject vs accept on terminal failure). The
   *  topology manifest wires DLX on every queue when the broker has a
   *  `defaultDlqAddress` regardless of this flag, so enabling `dlq: true`
   *  later at the call site doesn't require recreating the broker queue
   *  (queue arguments are immutable on most brokers). */
  readonly dlq: boolean;
}

/** What a manifest is written for: a broker's own configuration format, or
 *  the Kubernetes operator that declares its topology. */
export type ManifestTarget =
  | Exclude<BrokerBrand, 'unknown'>
  | 'rabbitmq-operator'
  | 'artemis-properties'
  | 'kalahari'
  | 'kalahari-operator'
  | 'unknown';

/** Everything a generator needs to emit a target-specific manifest. */
export interface TopologyManifest {
  readonly brokerName: string;
  readonly brand: ManifestTarget;
  readonly destinations: ReadonlyArray<ExpectedDestination>;
  readonly replyStreamAddress?: string;
  readonly defaultDlqAddress?: string;
}

/** Per-target manifest generator. Output is a string (file content). */
export interface TopologyManifestGenerator {
  /** Middle part of the file name: `<brokerName>.<stem>.<extension>`. */
  readonly stem: string;
  /** File extension, no leading dot. */
  readonly extension: string;
  generate(manifest: TopologyManifest): string;
}

/** Metadata embedded in every generated file. Lives under the `_meta` JSON
 *  key for brokers that consume JSON, or as a comment for XML/text formats.
 *  Lets operators identify the file's origin and target without guessing. */
function metaBlock(brokerName: string, brand: string): Record<string, string> {
  return {
    generated_by: '@softwarity/nestjs-amqp',
    broker_name: brokerName,
    target_brand: brand,
    note: 'Topology snippet — merge with your existing broker config (add vhosts/users/permissions for standalone loading).',
  };
}

// ---------------------------------------------------------------------------
// RabbitMQ 4.x — definitions.json snippet
// ---------------------------------------------------------------------------

class RabbitMqGenerator implements TopologyManifestGenerator {
  readonly stem = 'rabbitmq';
  readonly extension = 'json';

  generate(m: TopologyManifest): string {
    const queues: object[] = [];
    const exchanges: object[] = [];
    const bindings: object[] = [];

    // DLX wiring is defensive — set up on every consumer queue when the broker
    // declares a `defaultDlqAddress`, regardless of whether any consumer
    // currently uses `dlq: true`. Queue arguments are immutable on RabbitMQ;
    // wiring DLX up front avoids a broker-side recreate when the application
    // later flips a `dlq: true`.
    const dlxName = m.defaultDlqAddress ? `${m.brokerName}.dlx` : undefined;
    if (dlxName && m.defaultDlqAddress) {
      exchanges.push({
        name: dlxName,
        vhost: '/',
        type: 'direct',
        durable: true,
        auto_delete: false,
        internal: false,
        arguments: {},
      });
      queues.push({
        name: m.defaultDlqAddress,
        vhost: '/',
        durable: true,
        auto_delete: false,
        arguments: { 'x-queue-type': 'quorum' },
      });
    }

    for (const d of m.destinations) {
      if (d.kind === 'queue') {
        const args: Record<string, unknown> = { 'x-queue-type': 'quorum' };
        if (dlxName && m.defaultDlqAddress) {
          args['x-dead-letter-exchange'] = dlxName;
          args['x-dead-letter-routing-key'] = d.address;
          bindings.push({
            source: dlxName,
            vhost: '/',
            destination: m.defaultDlqAddress,
            destination_type: 'queue',
            routing_key: d.address,
            arguments: {},
          });
        }
        queues.push({
          name: d.address,
          vhost: '/',
          durable: true,
          auto_delete: false,
          arguments: args,
        });
      } else {
        queues.push({
          name: d.address,
          vhost: '/',
          durable: true,
          auto_delete: false,
          arguments: { 'x-queue-type': 'stream', 'x-max-age': '1h' },
        });
      }
    }

    if (m.replyStreamAddress) {
      queues.push({
        name: m.replyStreamAddress,
        vhost: '/',
        durable: true,
        auto_delete: false,
        arguments: { 'x-queue-type': 'stream', 'x-max-age': '5m' },
      });
    }

    return (
      JSON.stringify(
        {
          _meta: metaBlock(m.brokerName, 'rabbitmq'),
          exchanges,
          queues,
          bindings,
        },
        null,
        2,
      ) + '\n'
    );
  }
}

// ---------------------------------------------------------------------------
// ActiveMQ Artemis — broker.xml snippet
// ---------------------------------------------------------------------------

class ArtemisGenerator implements TopologyManifestGenerator {
  readonly stem = 'artemis';
  readonly extension = 'xml';

  generate(m: TopologyManifest): string {
    const addresses: string[] = [];
    const settings: string[] = [];

    for (const d of m.destinations) {
      if (d.kind === 'queue') {
        addresses.push(
          `    <address name="${d.address}">\n      <anycast><queue name="${d.address}"><durable>true</durable></queue></anycast>\n    </address>`,
        );
        // Defensive DLA wiring — same rationale as the RabbitMQ generator:
        // applies to every consumer queue when defaultDlqAddress is set, so
        // flipping `dlq: true` later doesn't require a broker-side change.
        if (m.defaultDlqAddress) {
          settings.push(
            `    <address-setting match="${d.address}">\n      <dead-letter-address>${m.defaultDlqAddress}</dead-letter-address>\n      <max-delivery-attempts>5</max-delivery-attempts>\n    </address-setting>`,
          );
        }
      } else {
        addresses.push(`    <address name="${d.address}">\n      <multicast/>\n    </address>`);
      }
    }

    if (m.defaultDlqAddress) {
      addresses.push(
        `    <address name="${m.defaultDlqAddress}">\n      <anycast><queue name="${m.defaultDlqAddress}"><durable>true</durable></queue></anycast>\n    </address>`,
      );
    }
    if (m.replyStreamAddress) {
      // Multicast, like the @Subscribe destinations: every instance's reply
      // receiver gets its own subscription queue and sees every reply, then
      // keeps its own by correlation prefix — what a RabbitMQ stream gives.
      // An anycast queue would hand each reply to ONE instance, and a reply
      // landing on the wrong one is dropped while its caller times out.
      addresses.push(`    <address name="${m.replyStreamAddress}">\n      <multicast/>\n    </address>`);
    }

    const header =
      `<!-- Generated by @softwarity/nestjs-amqp for broker '${m.brokerName}' (target: artemis). -->\n` +
      `<!-- Merge the <addresses> + <address-settings> into the <core> section of your broker.xml. -->\n`;
    return (
      header +
      `<configuration>\n  <core>\n    <addresses>\n${addresses.join('\n')}\n    </addresses>\n` +
      (settings.length > 0 ? `    <address-settings>\n${settings.join('\n')}\n    </address-settings>\n` : '') +
      `  </core>\n</configuration>\n`
    );
  }
}

// ---------------------------------------------------------------------------
// Apache Qpid Broker-J — config.json snippet
// ---------------------------------------------------------------------------

class QpidGenerator implements TopologyManifestGenerator {
  readonly stem = 'qpid';
  readonly extension = 'json';

  generate(m: TopologyManifest): string {
    const queues = m.destinations
      .filter((d) => d.kind === 'queue')
      .map((d) => ({ name: d.address, type: 'standard', durable: true }));
    // Broadcast destinations are fanout exchanges: Qpid Broker-J has no stream
    // queue, but a receiver attaching to an exchange gets a queue of its own
    // bound to it — so each subscriber sees every message, and a durable
    // subscription keeps its queue while the subscriber is away. Same for the
    // reply address: every instance sees every reply.
    const exchanges = m.destinations.filter((d) => d.kind === 'stream').map((d) => ({ name: d.address, type: 'fanout', durable: true }));
    if (m.defaultDlqAddress) {
      queues.push({ name: m.defaultDlqAddress, type: 'standard', durable: true });
    }
    if (m.replyStreamAddress) {
      exchanges.push({ name: m.replyStreamAddress, type: 'fanout', durable: true });
    }
    return JSON.stringify({ _meta: metaBlock(m.brokerName, 'qpid'), queues, exchanges }, null, 2) + '\n';
  }
}

// ---------------------------------------------------------------------------
// Shared helpers for the YAML / TOML / properties generators
// ---------------------------------------------------------------------------

/** A double-quoted string, valid as YAML and as a TOML basic string. */
const quoted = (value: string): string => JSON.stringify(value);

/** A Kubernetes object name (RFC 1123 label) derived from an address. */
export function k8sName(value: string): string {
  const name = value
    .toLowerCase()
    .replace(/[^a-z0-9-]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 63)
    .replace(/-+$/, '');
  return name || 'destination';
}

/** The destinations a manifest declares, grouped the way every broker sees
 *  them: work queues (point-to-point) and broadcast addresses (`@Subscribe`
 *  destinations and the reply address of `send()`). */
function grouped(m: TopologyManifest): { queues: string[]; broadcast: string[]; topics: string[] } {
  const queues = m.destinations.filter((d) => d.kind === 'queue').map((d) => d.address);
  const topics = m.destinations.filter((d) => d.kind === 'stream').map((d) => d.address);
  const broadcast = m.replyStreamAddress ? [...topics, m.replyStreamAddress] : [...topics];
  return { queues, broadcast, topics };
}

// ---------------------------------------------------------------------------
// RabbitMQ Messaging Topology Operator — Kubernetes resources
// ---------------------------------------------------------------------------

class RabbitMqOperatorGenerator implements TopologyManifestGenerator {
  readonly stem = 'rabbitmq-operator';
  readonly extension = 'yaml';

  generate(m: TopologyManifest): string {
    const docs: string[] = [];
    const cluster = `  rabbitmqClusterReference:\n    name: rabbitmq                 # your RabbitmqCluster`;
    const resource = (kind: string, name: string, spec: string[]): string =>
      [`apiVersion: rabbitmq.com/v1beta1`, `kind: ${kind}`, `metadata:`, `  name: ${name}`, `spec:`, ...spec, cluster].join('\n');

    // Same wiring as the definitions.json generator: a DLX on every consumer
    // queue when the broker declares a defaultDlqAddress.
    const dlx = m.defaultDlqAddress ? `${m.brokerName}.dlx` : undefined;
    if (dlx && m.defaultDlqAddress) {
      docs.push(resource('Exchange', k8sName(dlx), [`  name: ${quoted(dlx)}`, `  type: direct`, `  durable: true`]));
      docs.push(resource('Queue', k8sName(m.defaultDlqAddress), [`  name: ${quoted(m.defaultDlqAddress)}`, `  type: quorum`, `  durable: true`]));
    }
    const { queues, topics } = grouped(m);
    for (const address of queues) {
      const spec = [`  name: ${quoted(address)}`, `  type: quorum`, `  durable: true`];
      if (dlx) spec.push(`  arguments:`, `    x-dead-letter-exchange: ${quoted(dlx)}`, `    x-dead-letter-routing-key: ${quoted(address)}`);
      docs.push(resource('Queue', k8sName(address), spec));
      if (dlx && m.defaultDlqAddress) {
        docs.push(
          resource('Binding', k8sName(`${m.defaultDlqAddress}-${address}`), [
            `  source: ${quoted(dlx)}`,
            `  destination: ${quoted(m.defaultDlqAddress)}`,
            `  destinationType: queue`,
            `  routingKey: ${quoted(address)}`,
          ]),
        );
      }
    }
    const streams: Array<[string, string]> = topics.map((t) => [t, '1h']);
    if (m.replyStreamAddress) streams.push([m.replyStreamAddress, '5m']);
    for (const [address, maxAge] of streams) {
      docs.push(
        resource('Queue', k8sName(address), [
          `  name: ${quoted(address)}`,
          `  type: stream`,
          `  durable: true`,
          `  arguments:`,
          `    x-max-age: ${quoted(maxAge)}`,
        ]),
      );
    }
    const header =
      `# Generated by @softwarity/nestjs-amqp for broker '${m.brokerName}' (target: RabbitMQ Messaging Topology Operator).\n` +
      `# kubectl apply -f this file, or put it in the service's Helm chart. Add the service's User and\n` +
      `# Permission resources (rabbitmq.com/v1beta1) for its credentials and grants.\n`;
    return header + docs.join('\n---\n') + '\n';
  }
}

// ---------------------------------------------------------------------------
// ActiveMQ Artemis — broker.properties (also ArtemisCloud spec.brokerProperties)
// ---------------------------------------------------------------------------

class ArtemisPropertiesGenerator implements TopologyManifestGenerator {
  readonly stem = 'artemis';
  readonly extension = 'properties';

  generate(m: TopologyManifest): string {
    const lines: string[] = [
      `# Generated by @softwarity/nestjs-amqp for broker '${m.brokerName}' (target: artemis).`,
      `# Drop into etc-override/broker.properties, or give each line as an item of the`,
      `# spec.brokerProperties of the broker resource of the ArtemisCloud operator`,
      `# (ActiveMQArtemis, or BrokerCluster, its successor).`,
    ];
    const { queues, broadcast } = grouped(m);
    const anycast = m.defaultDlqAddress ? [...queues, m.defaultDlqAddress] : queues;
    for (const address of anycast) {
      lines.push(
        `addressConfigurations."${address}".routingTypes=ANYCAST`,
        `addressConfigurations."${address}".queueConfigs."${address}".routingType=ANYCAST`,
      );
    }
    for (const address of broadcast) lines.push(`addressConfigurations."${address}".routingTypes=MULTICAST`);
    if (m.defaultDlqAddress) {
      for (const address of queues) {
        lines.push(`addressSettings."${address}".deadLetterAddress=${m.defaultDlqAddress}`, `addressSettings."${address}".maxDeliveryAttempts=5`);
      }
    }
    lines.push(
      `# Once per broker, so that a mistyped address fails with amqp:not-found instead of being created:`,
      `# addressSettings.#.autoCreateQueues=false`,
      `# addressSettings.#.autoCreateAddresses=false`,
    );
    return lines.join('\n') + '\n';
  }
}

// ---------------------------------------------------------------------------
// Kalahari — kalahari.toml
// ---------------------------------------------------------------------------

class KalahariGenerator implements TopologyManifestGenerator {
  readonly stem = 'kalahari';
  readonly extension = 'toml';

  generate(m: TopologyManifest): string {
    const out: string[] = [
      `# Generated by @softwarity/nestjs-amqp for broker '${m.brokerName}' (target: kalahari).`,
      `# Merge into kalahari.toml. The grants at the end are commented out: once any [[security]]`,
      `# block exists, users get only what the blocks grant.`,
    ];
    const { queues, broadcast } = grouped(m);
    const anycast = m.defaultDlqAddress ? [...queues, m.defaultDlqAddress] : queues;
    for (const address of anycast) out.push('', `[[addresses]]`, `name = ${quoted(address)}`, `routing = ["anycast"]`);
    for (const address of broadcast) out.push('', `[[addresses]]`, `name = ${quoted(address)}`, `routing = ["multicast"]`);
    if (m.defaultDlqAddress) {
      for (const address of queues) {
        out.push('', `[[address_settings]]`, `match = ${quoted(address)}`, `dead_letter_address = ${quoted(m.defaultDlqAddress)}`, `max_delivery_attempts = 5`);
      }
    }
    out.push(
      '',
      `# Once per broker, so that a mistyped address fails with amqp:not-found instead of being created:`,
      `# [[address_settings]]`,
      `# match = "#"`,
      `# auto_create_addresses = false`,
      `# auto_create_queues = false`,
    );
    const role = quoted(m.brokerName);
    const grant = (address: string, permissions: string[]): void => {
      out.push('', `# [[security]]`, `# match = ${quoted(address)}`, ...permissions.map((p) => `# ${p} = [${role}]`));
    };
    for (const address of queues) grant(address, ['send', 'consume']);
    if (m.defaultDlqAddress) grant(m.defaultDlqAddress, ['consume', 'browse']);
    for (const address of broadcast) grant(address, ['send', 'consume', 'create_non_durable_queue']);
    return out.join('\n') + '\n';
  }
}

// ---------------------------------------------------------------------------
// Kalahari operator — Kubernetes resources
// ---------------------------------------------------------------------------

class KalahariOperatorGenerator implements TopologyManifestGenerator {
  readonly stem = 'kalahari-operator';
  readonly extension = 'yaml';

  generate(m: TopologyManifest): string {
    const docs: string[] = [];
    const broker = `  brokerRef:\n    name: kalahari                 # your KalahariBroker (a KalahariCluster writes one of its name)`;
    const resource = (kind: string, name: string, spec: string[]): string =>
      [`apiVersion: kalahari.softwarity.io/v1alpha1`, `kind: ${kind}`, `metadata:`, `  name: ${name}`, `spec:`, broker, ...spec].join('\n');
    const { queues, broadcast, topics } = grouped(m);
    for (const address of queues) {
      const spec = [`  address: ${quoted(address)}`, `  routing: [anycast]`];
      if (m.defaultDlqAddress) spec.push(`  settings:`, `    deadLetterAddress: ${quoted(m.defaultDlqAddress)}`, `    maxDeliveryAttempts: 5`);
      docs.push(resource('KalahariAddress', k8sName(address), spec));
    }
    if (m.defaultDlqAddress) {
      docs.push(resource('KalahariAddress', k8sName(m.defaultDlqAddress), [`  address: ${quoted(m.defaultDlqAddress)}`, `  routing: [anycast]`]));
    }
    for (const address of broadcast) {
      // A topic is declared by its publisher's chart and its subscribers'
      // alike: `shared` lets several resources declare it together.
      const shared = topics.includes(address) ? [`  shared: true`] : [];
      docs.push(resource('KalahariAddress', k8sName(address), [`  address: ${quoted(address)}`, `  routing: [multicast]`, ...shared]));
    }
    const user = k8sName(m.brokerName);
    docs.push(resource('KalahariUser', user, [`  # credentials land in the Secret ${user}-kalahari (amqpUrl, username, password…)`]));
    const rules: string[] = [];
    const rule = (addresses: string[], permissions: string[]): void => {
      if (addresses.length === 0) return;
      rules.push(`    - addresses: [${addresses.map(quoted).join(', ')}]`, `      permissions: [${permissions.join(', ')}]`);
    };
    rule(queues, ['send', 'consume']);
    rule(m.defaultDlqAddress ? [m.defaultDlqAddress] : [], ['consume', 'browse']);
    rule(broadcast, ['send', 'consume', 'createNonDurableQueue']);
    if (rules.length > 0) docs.push(resource('KalahariPermission', user, [`  users: [${user}]`, `  rules:`, ...rules]));
    const header =
      `# Generated by @softwarity/nestjs-amqp for broker '${m.brokerName}' (target: Kalahari operator).\n` +
      `# kubectl apply -f this file, or put it in the service's Helm chart.\n`;
    return header + docs.join('\n---\n') + '\n';
  }
}

// ---------------------------------------------------------------------------
// Generic / unknown brand — plain text checklist
// ---------------------------------------------------------------------------

class GenericGenerator implements TopologyManifestGenerator {
  readonly stem = 'unknown';
  readonly extension = 'txt';

  generate(m: TopologyManifest): string {
    const lines: string[] = [
      `Expected topology for broker '${m.brokerName}' (brand: ${m.brand})`,
      `Generated by @softwarity/nestjs-amqp.`,
      ``,
      `The library does not declare topology at runtime. Make sure the following`,
      `resources exist on your broker before this service starts:`,
      ``,
      `Queues (work-queue / point-to-point):`,
    ];
    const queues = m.destinations.filter((d) => d.kind === 'queue');
    if (queues.length === 0) lines.push(`  (none)`);
    else for (const d of queues) lines.push(`  - ${d.address}${d.dlq ? '  [DLX required for dlq:true]' : ''}`);
    lines.push(``, `Streams / topics (broadcast):`);
    const streams = m.destinations.filter((d) => d.kind === 'stream');
    if (streams.length === 0) lines.push(`  (none)`);
    else for (const d of streams) lines.push(`  - ${d.address}`);
    lines.push(``, `Infrastructure:`);
    if (m.replyStreamAddress) lines.push(`  - reply stream: ${m.replyStreamAddress}`);
    if (m.defaultDlqAddress) lines.push(`  - default DLQ: ${m.defaultDlqAddress}`);
    return lines.join('\n') + '\n';
  }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/** Every target the manifest emitter writes a file for. Order is stable so
 *  the boot log is consistent. */
export const ALL_MANIFEST_TARGETS: ReadonlyArray<ManifestTarget> = [
  'rabbitmq',
  'rabbitmq-operator',
  'artemis',
  'artemis-properties',
  'qpid',
  'kalahari',
  'kalahari-operator',
];

/** Pick the generator for a target. Falls back to `GenericGenerator` for
 *  unknown peers. */
export function pickGenerator(target: ManifestTarget): TopologyManifestGenerator {
  switch (target) {
    case 'rabbitmq':
      return new RabbitMqGenerator();
    case 'rabbitmq-operator':
      return new RabbitMqOperatorGenerator();
    case 'artemis':
      return new ArtemisGenerator();
    case 'artemis-properties':
      return new ArtemisPropertiesGenerator();
    case 'qpid':
      return new QpidGenerator();
    case 'kalahari':
      return new KalahariGenerator();
    case 'kalahari-operator':
      return new KalahariOperatorGenerator();
    default:
      return new GenericGenerator();
  }
}

/** Build the manifest content and write it to disk. Returns the absolute
 *  path written. Throws if `mkdir` or `writeFile` fails — caller logs the
 *  error. */
export function writeTopologyManifest(manifest: TopologyManifest): string {
  const generator = pickGenerator(manifest.brand);
  const content = generator.generate(manifest);
  const dir = path.join(os.tmpdir(), 'amqp-topology');
  fs.mkdirSync(dir, { recursive: true });
  const file = path.join(dir, `${manifest.brokerName}.${generator.stem}.${generator.extension}`);
  fs.writeFileSync(file, content, 'utf-8');
  return file;
}

/**
 * Write one manifest file per target for the given broker. Useful at boot
 * time when the peer isn't connected yet (or `enabled: false`): the operator
 * gets ready-to-merge snippets for every supported broker and operator, and
 * picks the one matching their setup. Returns the list of absolute paths
 * written (in `ALL_MANIFEST_TARGETS` order). Throws on the first I/O failure;
 * caller logs the error.
 */
export function writeTopologyManifestForAllBrands(manifest: Omit<TopologyManifest, 'brand'>): string[] {
  return ALL_MANIFEST_TARGETS.map((brand) => writeTopologyManifest({ ...manifest, brand }));
}
