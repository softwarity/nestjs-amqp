import { parseAllDocuments } from 'yaml';
import { parse as parseToml } from 'smol-toml';
import { ALL_MANIFEST_TARGETS, k8sName, pickGenerator, type TopologyManifest } from '../src/topology-manifest';

/** The Kubernetes resources of a multi-document YAML file. */
function resources(out: string): Array<{ apiVersion: string; kind: string; metadata: { name: string }; spec: Record<string, unknown> }> {
  return parseAllDocuments(out).map((d) => {
    expect(d.errors).toEqual([]);
    return d.toJS();
  });
}

const baseManifest: TopologyManifest = {
  brokerName: 'main',
  brand: 'rabbitmq',
  destinations: [
    { kind: 'queue', address: 'orders.create', dlq: false },
    { kind: 'queue', address: 'payments.process', dlq: true },
    { kind: 'stream', address: 'changes.bulletin', dlq: false },
  ],
  replyStreamAddress: 'main.replies',
  defaultDlqAddress: 'main.dlq',
};

describe('topology manifest generators', () => {
  describe('ALL_MANIFEST_TARGETS', () => {
    it('lists each broker format and each Kubernetes operator', () => {
      expect([...ALL_MANIFEST_TARGETS].sort()).toEqual([
        'artemis',
        'artemis-properties',
        'kalahari',
        'kalahari-operator',
        'qpid',
        'rabbitmq',
        'rabbitmq-operator',
      ]);
    });

    it('gives every target a file name of its own', () => {
      const names = ALL_MANIFEST_TARGETS.map((t) => `${pickGenerator(t).stem}.${pickGenerator(t).extension}`);
      expect(new Set(names).size).toBe(names.length);
    });
  });

  describe('k8sName', () => {
    it('turns an address into an RFC 1123 name', () => {
      expect(k8sName('orders.created')).toBe('orders-created');
      expect(k8sName('/Queues/Ünïcode__x.')).toBe('queues-n-code-x');
      expect(k8sName('a'.repeat(80))).toHaveLength(63);
      expect(k8sName('...')).toBe('destination');
    });
  });

  describe('RabbitMQ', () => {
    const gen = pickGenerator('rabbitmq');

    it('uses the .json extension', () => {
      expect(gen.extension).toBe('json');
    });

    it('outputs valid JSON (no `//` header)', () => {
      const out = gen.generate(baseManifest);
      expect(() => JSON.parse(out)).not.toThrow();
    });

    it('embeds a _meta block identifying generator + target', () => {
      const parsed = JSON.parse(gen.generate(baseManifest));
      expect(parsed._meta).toMatchObject({
        generated_by: '@softwarity/nestjs-amqp',
        broker_name: 'main',
        target_brand: 'rabbitmq',
      });
    });

    it('emits quorum queues for @Consume destinations', () => {
      const out = gen.generate(baseManifest);
      expect(out).toContain('"name": "orders.create"');
      expect(out).toContain('"x-queue-type": "quorum"');
    });

    it('emits stream queues for @Subscribe destinations', () => {
      const out = gen.generate(baseManifest);
      expect(out).toContain('"name": "changes.bulletin"');
      expect(out).toContain('"x-queue-type": "stream"');
    });

    it('wires DLX + bindings on EVERY consumer queue when defaultDlqAddress is set', () => {
      const parsed = JSON.parse(gen.generate(baseManifest));
      const consumers: Array<{ name: string; arguments: Record<string, unknown> }> = parsed.queues.filter(
        (q: { arguments: Record<string, unknown> }) =>
          q.arguments['x-queue-type'] === 'quorum' && q.arguments['x-dead-letter-exchange'],
      );
      // Both consumer queues (orders.create + payments.process) carry DLX
      // wiring, regardless of dlq:true on the @Consume.
      expect(consumers.map((q) => q.name).sort()).toEqual(['orders.create', 'payments.process']);
      for (const q of consumers) {
        expect(q.arguments['x-dead-letter-exchange']).toBe('main.dlx');
        expect(q.arguments['x-dead-letter-routing-key']).toBe(q.name);
      }
      // One binding per consumer queue
      expect(parsed.bindings).toHaveLength(2);
      expect(parsed.bindings.map((b: { routing_key: string }) => b.routing_key).sort()).toEqual([
        'orders.create',
        'payments.process',
      ]);
    });

    it('declares the DLX exchange and the holding DLQ', () => {
      const parsed = JSON.parse(gen.generate(baseManifest));
      expect(parsed.exchanges.map((e: { name: string }) => e.name)).toContain('main.dlx');
      expect(parsed.queues.map((q: { name: string }) => q.name)).toContain('main.dlq');
    });

    it('emits the reply stream when replyStreamAddress is set', () => {
      const out = gen.generate(baseManifest);
      expect(out).toContain('"name": "main.replies"');
    });

    it('skips DLX setup when no defaultDlqAddress', () => {
      const parsed = JSON.parse(gen.generate({ ...baseManifest, defaultDlqAddress: undefined }));
      expect(parsed.exchanges).toEqual([]);
      expect(parsed.bindings).toEqual([]);
      // No queue carries DLX wiring either
      for (const q of parsed.queues as Array<{ arguments: Record<string, unknown> }>) {
        expect(q.arguments['x-dead-letter-exchange']).toBeUndefined();
      }
    });
  });

  describe('Artemis', () => {
    const gen = pickGenerator('artemis');

    it('uses the .xml extension', () => {
      expect(gen.extension).toBe('xml');
    });

    it('emits anycast addresses for queues', () => {
      const out = gen.generate(baseManifest);
      expect(out).toContain('<address name="orders.create">');
      expect(out).toContain('<anycast>');
    });

    it('emits multicast addresses for streams', () => {
      const out = gen.generate(baseManifest);
      expect(out).toContain('<address name="changes.bulletin">');
      expect(out).toContain('<multicast/>');
    });

    it('emits the reply address as multicast, so every instance sees every reply', () => {
      const out = gen.generate(baseManifest);
      expect(out).toContain('<address name="main.replies">\n      <multicast/>\n    </address>');
      expect(out).not.toContain('<queue name="main.replies">');
    });

    it('emits dead-letter-address on EVERY consumer queue when defaultDlqAddress is set', () => {
      const out = gen.generate(baseManifest);
      expect(out).toContain('<address-setting match="orders.create">');
      expect(out).toContain('<address-setting match="payments.process">');
      // Both reference the same DLA
      const occurrences = out.match(/<dead-letter-address>main\.dlq<\/dead-letter-address>/g) ?? [];
      expect(occurrences.length).toBe(2);
    });
  });

  describe('Qpid', () => {
    const gen = pickGenerator('qpid');

    it('uses the .json extension', () => {
      expect(gen.extension).toBe('json');
    });

    it('outputs valid JSON with a _meta block', () => {
      const parsed = JSON.parse(gen.generate(baseManifest));
      expect(parsed._meta).toMatchObject({ generated_by: '@softwarity/nestjs-amqp', target_brand: 'qpid' });
    });

    it('emits standard queues', () => {
      const parsed = JSON.parse(gen.generate(baseManifest));
      const names = parsed.queues.map((q: { name: string; type: string }) => ({ name: q.name, type: q.type }));
      expect(names).toContainEqual({ name: 'orders.create', type: 'standard' });
    });

    it('emits a fanout exchange for each @Subscribe destination and for the reply address', () => {
      const parsed = JSON.parse(gen.generate(baseManifest));
      expect(parsed.exchanges).toEqual([
        { name: 'changes.bulletin', type: 'fanout', durable: true },
        { name: 'main.replies', type: 'fanout', durable: true },
      ]);
      const queueNames = parsed.queues.map((q: { name: string }) => q.name);
      expect(queueNames).not.toContain('changes.bulletin');
      expect(queueNames).not.toContain('main.replies');
      expect(queueNames).toContain('main.dlq');
    });
  });

  describe('Generic / unknown', () => {
    const gen = pickGenerator('unknown');

    it('uses the .txt extension', () => {
      expect(gen.extension).toBe('txt');
    });

    it('lists queues, streams, and infrastructure', () => {
      const out = gen.generate({ ...baseManifest, brand: 'unknown' });
      expect(out).toContain('Queues (work-queue / point-to-point):');
      expect(out).toContain('orders.create');
      expect(out).toContain('payments.process  [DLX required');
      expect(out).toContain('Streams / topics (broadcast):');
      expect(out).toContain('changes.bulletin');
      expect(out).toContain('reply stream: main.replies');
      expect(out).toContain('default DLQ: main.dlq');
    });

    it('handles empty destinations gracefully', () => {
      const out = gen.generate({ brokerName: 'x', brand: 'unknown', destinations: [] });
      expect(out).toContain('(none)');
    });
  });

  describe('RabbitMQ Messaging Topology Operator', () => {
    const gen = pickGenerator('rabbitmq-operator');
    const docs = resources(gen.generate({ ...baseManifest, brand: 'rabbitmq-operator' }));
    const byKind = (kind: string) => docs.filter((d) => d.kind === kind);

    it('writes rabbitmq.com/v1beta1 resources, each on the RabbitmqCluster', () => {
      expect(gen.extension).toBe('yaml');
      for (const d of docs) {
        expect(d.apiVersion).toBe('rabbitmq.com/v1beta1');
        expect(d.spec['rabbitmqClusterReference']).toEqual({ name: 'rabbitmq' });
      }
    });

    it('declares the same topology as definitions.json: quorum queues with DLX, streams, DLX and DLQ', () => {
      const queues = Object.fromEntries(byKind('Queue').map((q) => [q.spec['name'], q.spec]));
      expect(queues['orders.create']).toMatchObject({
        type: 'quorum',
        durable: true,
        arguments: { 'x-dead-letter-exchange': 'main.dlx', 'x-dead-letter-routing-key': 'orders.create' },
      });
      expect(queues['changes.bulletin']).toMatchObject({ type: 'stream', arguments: { 'x-max-age': '1h' } });
      expect(queues['main.replies']).toMatchObject({ type: 'stream', arguments: { 'x-max-age': '5m' } });
      expect(queues['main.dlq']).toMatchObject({ type: 'quorum' });
      expect(byKind('Exchange').map((e) => e.spec)).toEqual([
        expect.objectContaining({ name: 'main.dlx', type: 'direct', durable: true }),
      ]);
      expect(byKind('Binding').map((b) => b.spec['routingKey']).sort()).toEqual(['orders.create', 'payments.process']);
    });

    it('names every resource as Kubernetes requires, without two of a kind sharing a name', () => {
      for (const kind of ['Queue', 'Exchange', 'Binding']) {
        const names = byKind(kind).map((d) => d.metadata.name);
        for (const n of names) expect(n).toMatch(/^[a-z0-9]([-a-z0-9]*[a-z0-9])?$/);
        expect(new Set(names).size).toBe(names.length);
      }
    });

    it('leaves out the dead-letter wiring without a defaultDlqAddress', () => {
      const out = gen.generate({ ...baseManifest, brand: 'rabbitmq-operator', defaultDlqAddress: undefined });
      const d = resources(out);
      expect(d.map((r) => r.kind)).not.toContain('Exchange');
      expect(d.map((r) => r.kind)).not.toContain('Binding');
      expect(out).not.toContain('x-dead-letter-exchange');
    });
  });

  describe('Artemis broker.properties', () => {
    const gen = pickGenerator('artemis-properties');
    const out = gen.generate({ ...baseManifest, brand: 'artemis-properties' });

    it('is written as <broker>.artemis.properties, beside the broker.xml snippet', () => {
      expect(gen.stem).toBe('artemis');
      expect(gen.extension).toBe('properties');
    });

    it('declares anycast queues, multicast topics and replies, and the dead-letter settings', () => {
      expect(out).toContain('addressConfigurations."orders.create".routingTypes=ANYCAST');
      expect(out).toContain('addressConfigurations."orders.create".queueConfigs."orders.create".routingType=ANYCAST');
      expect(out).toContain('addressConfigurations."main.dlq".routingTypes=ANYCAST');
      expect(out).toContain('addressConfigurations."changes.bulletin".routingTypes=MULTICAST');
      expect(out).toContain('addressConfigurations."main.replies".routingTypes=MULTICAST');
      expect(out).toContain('addressSettings."payments.process".deadLetterAddress=main.dlq');
      expect(out).toContain('addressSettings."payments.process".maxDeliveryAttempts=5');
    });

    it('mentions the ArtemisCloud operator and keeps auto-creation as a commented hint', () => {
      expect(out).toContain('spec.brokerProperties');
      expect(out).toContain('# addressSettings.#.autoCreateQueues=false');
      // Every line is a comment or a key=value property.
      for (const line of out.trim().split('\n')) expect(line).toMatch(/^(#.*|[^=\s]+=\S+)$/);
    });
  });

  describe('Kalahari kalahari.toml', () => {
    const gen = pickGenerator('kalahari');
    const out = gen.generate({ ...baseManifest, brand: 'kalahari' });
    const toml = parseToml(out) as {
      addresses: Array<{ name: string; routing: string[] }>;
      address_settings: Array<Record<string, unknown>>;
      security?: unknown;
    };

    it('is valid TOML', () => {
      expect(gen.extension).toBe('toml');
      expect(toml.addresses.length).toBeGreaterThan(0);
    });

    it('declares anycast queues and DLQ, multicast topics and replies', () => {
      const routing = Object.fromEntries(toml.addresses.map((a) => [a.name, a.routing]));
      expect(routing).toEqual({
        'orders.create': ['anycast'],
        'payments.process': ['anycast'],
        'main.dlq': ['anycast'],
        'changes.bulletin': ['multicast'],
        'main.replies': ['multicast'],
      });
    });

    it('dead-letters every consumer queue to the DLQ', () => {
      expect(toml.address_settings).toEqual([
        { match: 'orders.create', dead_letter_address: 'main.dlq', max_delivery_attempts: 5 },
        { match: 'payments.process', dead_letter_address: 'main.dlq', max_delivery_attempts: 5 },
      ]);
    });

    it('leaves the grants and auto-creation commented out, so merging changes no one else\'s rights', () => {
      expect(toml.security).toBeUndefined();
      expect(out).toContain('# [[security]]');
      expect(out).toContain('# create_non_durable_queue = ["main"]');
      expect(out).toContain('# auto_create_addresses = false');
    });
  });

  describe('Kalahari operator', () => {
    const gen = pickGenerator('kalahari-operator');
    const docs = resources(gen.generate({ ...baseManifest, brand: 'kalahari-operator' }));
    const addresses = Object.fromEntries(docs.filter((d) => d.kind === 'KalahariAddress').map((d) => [d.spec['address'], d.spec]));

    it('writes kalahari.softwarity.io/v1alpha1 resources, each on the KalahariBroker', () => {
      expect(gen.extension).toBe('yaml');
      for (const d of docs) {
        expect(d.apiVersion).toBe('kalahari.softwarity.io/v1alpha1');
        expect(d.spec['brokerRef']).toEqual({ name: 'kalahari' });
        expect(d.metadata.name).toMatch(/^[a-z0-9]([-a-z0-9]*[a-z0-9])?$/);
      }
    });

    it('declares the addresses, a topic as shared, and the dead letters', () => {
      expect(addresses['orders.create']).toMatchObject({ routing: ['anycast'], settings: { deadLetterAddress: 'main.dlq', maxDeliveryAttempts: 5 } });
      expect(addresses['main.dlq']).toMatchObject({ routing: ['anycast'] });
      expect(addresses['changes.bulletin']).toMatchObject({ routing: ['multicast'], shared: true });
      expect(addresses['main.replies']).toMatchObject({ routing: ['multicast'] });
      expect(addresses['main.replies']!['shared']).toBeUndefined();
    });

    it('adds the service user and its grants', () => {
      expect(docs.find((d) => d.kind === 'KalahariUser')?.metadata.name).toBe('main');
      const permission = docs.find((d) => d.kind === 'KalahariPermission')!;
      expect(permission.spec['users']).toEqual(['main']);
      expect(permission.spec['rules']).toEqual([
        { addresses: ['orders.create', 'payments.process'], permissions: ['send', 'consume'] },
        { addresses: ['main.dlq'], permissions: ['consume', 'browse'] },
        { addresses: ['changes.bulletin', 'main.replies'], permissions: ['send', 'consume', 'createNonDurableQueue'] },
      ]);
    });
  });
});
