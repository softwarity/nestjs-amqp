import type { ModuleMetadata, Type } from '@nestjs/common';
import type { AmqpBodyCodec } from './body-codec';

/**
 * TLS settings for an `amqps://` broker. Handed as-is to Node's
 * `tls.connect()` (through rhea), so every value takes the forms Node
 * accepts: PEM strings or Buffers, arrays for several CAs.
 *
 * Without `ca`, the broker certificate is checked against Node's bundled
 * root CAs — what a public broker needs. A private PKI needs its CA here.
 */
export interface AmqpTlsOptions {
  /** CA certificate(s) the broker's certificate must chain to. */
  readonly ca?: string | Buffer | ReadonlyArray<string | Buffer>;
  /** Client certificate (PEM) — presented when the broker asks for one, and
   *  the identity itself with `saslMechanism: 'EXTERNAL'`. */
  readonly cert?: string | Buffer;
  /** Private key of `cert` (PEM). */
  readonly key?: string | Buffer;
  /** Passphrase of `key`, when it is encrypted. */
  readonly passphrase?: string;
  /** Name checked against the broker certificate, when it differs from the
   *  URL host (an IP address, a load balancer, a tunnel). */
  readonly servername?: string;
  /** Default `true`. `false` accepts any broker certificate — for a local
   *  experiment only: it removes the protection TLS is there for. */
  readonly rejectUnauthorized?: boolean;
}

/**
 * How the connection authenticates.
 *
 *   - `'PLAIN'` — username and password (options or URL). The default
 *     whenever credentials are given.
 *   - `'EXTERNAL'` — the TLS client certificate is the credential; the
 *     broker maps its subject to a user. Requires `amqps://` and `tls.cert` +
 *     `tls.key`, and no username / password.
 *
 * With neither credentials nor a mechanism, no SASL exchange happens at all
 * (unchanged behaviour).
 */
export type AmqpSaslMechanism = 'PLAIN' | 'EXTERNAL';

/**
 * Per-broker connection settings + library behaviour. All fields except
 * `name` and `url` are optional. Conservative defaults: infinite reconnects,
 * 60s idle timeout, 30s send timeout, JSON body codec, broker enabled.
 *
 * `AmqpModule.forRoot(...)` accepts either a single `BrokerOptions` (the 90%
 * single-broker case) or an array of them (multi-broker). Each broker is
 * independent: its own connection, its own reply stream, its own DLQ, its
 * own body codec, its own retry timings. Decorators reference brokers by
 * their `name`.
 *
 * If you only have one broker, the `brokerName` argument on
 * `@AmqpQueue` / `@AmqpTopic` / `@Consume` / `@Subscribe` is
 * optional — the lone broker is resolved automatically.
 */
export interface BrokerOptions {
  /** Unique logical identifier referenced by decorators and the DLQ admin
   *  path. Required, non-empty, must be unique across all brokers. */
  readonly name: string;

  /** Broker URL (`amqp://` or `amqps://`). Required. */
  readonly url: string;

  /** Kill switch for this broker. `false` → loaded but inactive (no
   *  connection, consumers not wired, `send()` errors, `emit()` returns
   *  `false`). Useful for local dev without a running broker, or to disable
   *  one broker in a multi-broker setup. Default: `true`. */
  readonly enabled?: boolean;

  /** SASL PLAIN username. */
  readonly username?: string;

  /** SASL PLAIN password. */
  readonly password?: string;

  /**
   * TLS settings — CA, client certificate, … Only valid with an `amqps://`
   * URL (whose default port is 5671). An `amqps://` URL without `tls` still
   * connects over TLS, trusting Node's root CAs.
   */
  readonly tls?: AmqpTlsOptions;

  /**
   * SASL mechanism. Default: `'PLAIN'` when a username is given (option or
   * URL), none otherwise. Set `'EXTERNAL'` to authenticate with the TLS
   * client certificate. See {@link AmqpSaslMechanism}.
   */
  readonly saslMechanism?: AmqpSaslMechanism;

  /** Reconnect attempts; `-1` = forever (rhea exponential backoff). Default `-1`. */
  readonly reconnectLimit?: number;

  /** First retry delay in ms; doubles up to max. Default `100`. */
  readonly initialReconnectDelayMs?: number;

  /** Ceiling for the exponential backoff in ms. Default `30000`. */
  readonly maxReconnectDelayMs?: number;

  /** Heartbeat / idle detection in ms. Default `60000`. */
  readonly idleTimeoutMs?: number;

  /** Default reply timeout for `send()` in ms. Default `30000`. */
  readonly defaultSendTimeoutMs?: number;

  /**
   * Guard delay for `emitConfirmed()` in ms — how long to wait for the
   * broker's delivery verdict (and, before that, for the link to get
   * credit). Defaults to `defaultSendTimeoutMs`, so a single knob still
   * covers both by default. Set it lower than the reply timeout when you
   * want a publisher to give up quickly: a delivery verdict is a broker
   * round-trip, not an application round-trip. Ignored by `emit()`.
   */
  readonly confirmTimeoutMs?: number;

  /**
   * Address of the shared reply stream used by request/reply (`send()`) on
   * this broker. **Must be pre-declared broker-side as a broadcast
   * destination** — every instance of the service sees every reply and keeps
   * its own: a stream queue on RabbitMQ, a multicast address on Artemis, a
   * fanout exchange on Qpid Broker-J. A plain queue only works with a single
   * instance.
   * Optional — if absent, `send()` on this broker throws
   * `AmqpConnectionError` (only `emit()` and consumers remain available).
   */
  readonly replyStreamAddress?: string;

  /**
   * Default DLQ address — used by the optional `DlqBrowserService` to
   * pre-fill the admin UI and as a convention indicator at boot. The
   * consumer never publishes to this address itself: when a `@Consume`
   * with `{ dlq: true }` exhausts its retries the lib calls
   * `delivery.reject()` and the broker routes via its own DLX configuration.
   * Optional — declare it only if you've set up a DLQ broker-side.
   */
  readonly defaultDlqAddress?: string;

  /**
   * Custom wire codec for messages on this broker. Default: JSON with `Date`
   * round-trip and ObjectId duck-typing on encode. Provide your own
   * implementation for msgpack, protobuf, mongoose ObjectId rehydration, etc.
   * Per-broker so a primary broker can speak JSON while an analytics broker
   * speaks msgpack.
   */
  readonly bodyCodec?: AmqpBodyCodec;

  /**
   * Emit broker-side topology manifests at boot, without connecting: one
   * ready-to-merge snippet per target in `os.tmpdir()/amqp-topology/<name>.<target>.<ext>`,
   * listing every queue / stream / DLX / DLQ this service expects to find
   * broker-side — RabbitMQ `definitions.json` and Messaging Topology Operator
   * YAML, Artemis `broker.xml` and `broker.properties`, Qpid JSON, Kalahari
   * `kalahari.toml` and Kalahari operator YAML.
   *
   * Default `false`. When disabled, the broker logs a one-line hint at boot
   * so the feature stays discoverable.
   */
  readonly emitTopologyManifest?: boolean;
}

/** Resolved broker options — every default has been filled. Internal use. */
export interface ResolvedBrokerOptions {
  readonly name: string;
  readonly url: string;
  readonly enabled: boolean;
  readonly username?: string;
  readonly password?: string;
  readonly tls?: AmqpTlsOptions;
  readonly saslMechanism?: AmqpSaslMechanism;
  readonly reconnectLimit: number;
  readonly initialReconnectDelayMs: number;
  readonly maxReconnectDelayMs: number;
  readonly idleTimeoutMs: number;
  readonly defaultSendTimeoutMs: number;
  readonly confirmTimeoutMs: number;
  readonly replyStreamAddress?: string;
  readonly defaultDlqAddress?: string;
  readonly bodyCodec?: AmqpBodyCodec;
  readonly emitTopologyManifest: boolean;
}

/** Resolved root options — defaults applied, brokers indexed by name. */
export interface ResolvedAmqpModuleOptions {
  readonly brokers: ReadonlyMap<string, ResolvedBrokerOptions>;
  /** Insertion order preserved — index 0 is the "first" broker, used as the
   *  default by single-broker decorators and by the DLQ admin URL fallback. */
  readonly brokerOrder: ReadonlyArray<string>;
}

/**
 * Single-broker form of {@link BrokerOptions} — the `name` field is omitted
 * because it isn't referenced by anything in the single-broker case (the
 * lone broker is resolved automatically by decorators and the locator). The
 * library internally uses the name `'default'`.
 *
 * If you want a custom broker name (visible as the AMQP container ID on the
 * broker's management UI, and used in the DLQ admin URL), switch to the
 * multi-broker form by wrapping in an array — even with a single entry:
 * `AmqpModule.forRoot([{ name: 'my-svc', url, ... }])`.
 */
export type SingleBrokerOptions = Omit<BrokerOptions, 'name'>;

/** Factory contract for `AmqpModule.forRootAsync({ useClass })`. Returns one
 *  or several broker configurations (same shape as the static `forRoot` arg). */
export interface AmqpOptionsFactory {
  createAmqpOptions():
    | Promise<SingleBrokerOptions | BrokerOptions[]>
    | SingleBrokerOptions
    | BrokerOptions[];
}

/** Options for `AmqpModule.forRootAsync(...)`. Mirrors the NestJS standard
 *  pattern (useFactory / useClass / useExisting). The factory returns one or
 *  several broker configurations — same shape as the static `forRoot` arg. */
export interface AmqpModuleAsyncOptions extends Pick<ModuleMetadata, 'imports'> {
  readonly useExisting?: Type<AmqpOptionsFactory>;
  readonly useClass?: Type<AmqpOptionsFactory>;
  readonly useFactory?: (
    ...args: any[]
  ) =>
    | Promise<SingleBrokerOptions | BrokerOptions[]>
    | SingleBrokerOptions
    | BrokerOptions[];
  readonly inject?: any[];
}

/** Injection token for the resolved root options. */
export const AMQP_MODULE_OPTIONS = Symbol('AMQP_MODULE_OPTIONS');

/** Internal default broker name used when `forRoot` receives a single broker
 *  config (the `name` field is omitted in that form). */
const DEFAULT_BROKER_NAME = 'default';

/**
 * Normalise + apply defaults. Accepts a single broker (`name`-less, the 90%
 * case → internally renamed to `'default'`) or an array of `BrokerOptions`
 * (multi-broker, names required). Throws if:
 *   - input is an empty array
 *   - any broker (in the array form) has an empty `name` or `url`
 *   - two brokers share the same `name`
 *   - the single broker has an empty `url`
 *   - `tls` is set on a URL that isn't `amqps://`
 *   - `saslMechanism` contradicts the rest (see {@link AmqpSaslMechanism})
 */
export function resolveAmqpOptions(opts: SingleBrokerOptions | BrokerOptions[]): ResolvedAmqpModuleOptions {
  const list: BrokerOptions[] = Array.isArray(opts) ? opts : [{ name: DEFAULT_BROKER_NAME, ...opts }];
  if (list.length === 0) {
    throw new Error('AmqpModule: at least one broker must be configured');
  }
  const byName = new Map<string, ResolvedBrokerOptions>();
  const order: string[] = [];
  for (const broker of list) {
    if (!broker.name || broker.name.trim().length === 0) {
      throw new Error('AmqpModule: every broker requires a non-empty `name`');
    }
    if (!broker.url || broker.url.trim().length === 0) {
      throw new Error(`AmqpModule: broker '${broker.name}' requires a non-empty \`url\``);
    }
    validateTransport(broker);
    if (byName.has(broker.name)) {
      throw new Error(`AmqpModule: duplicate broker name '${broker.name}' — names must be unique`);
    }
    const resolved: ResolvedBrokerOptions = {
      name: broker.name,
      url: broker.url,
      enabled: broker.enabled ?? true,
      username: broker.username,
      password: broker.password,
      tls: broker.tls,
      saslMechanism: broker.saslMechanism,
      reconnectLimit: broker.reconnectLimit ?? -1,
      initialReconnectDelayMs: broker.initialReconnectDelayMs ?? 100,
      maxReconnectDelayMs: broker.maxReconnectDelayMs ?? 30000,
      idleTimeoutMs: broker.idleTimeoutMs ?? 60000,
      defaultSendTimeoutMs: broker.defaultSendTimeoutMs ?? 30000,
      confirmTimeoutMs: broker.confirmTimeoutMs ?? broker.defaultSendTimeoutMs ?? 30000,
      replyStreamAddress: broker.replyStreamAddress,
      defaultDlqAddress: broker.defaultDlqAddress,
      bodyCodec: broker.bodyCodec,
      emitTopologyManifest: broker.emitTopologyManifest ?? false,
    };
    byName.set(broker.name, resolved);
    order.push(broker.name);
  }
  return {
    brokers: byName,
    brokerOrder: order,
  };
}

/**
 * Refuse, at boot, a transport configuration that could only fail later — or,
 * worse, quietly do something else: TLS options on a plain connection would
 * be ignored, and EXTERNAL next to a password would let rhea offer PLAIN too.
 */
function validateTransport(broker: BrokerOptions): void {
  const where = `AmqpModule: broker '${broker.name}'`;
  let url: URL;
  try {
    url = new URL(broker.url);
  } catch {
    throw new Error(`${where}: \`url\` is not a valid URL ('${broker.url}')`);
  }
  const secure = url.protocol === 'amqps:';
  if (broker.tls && !secure) {
    throw new Error(`${where}: \`tls\` options need an amqps:// URL (got ${url.protocol}//) — they would be ignored`);
  }
  const hasUser = Boolean(broker.username ?? (url.username || undefined));
  const hasPassword = Boolean(broker.password ?? (url.password || undefined));
  switch (broker.saslMechanism) {
    case undefined:
      return;
    case 'PLAIN':
      if (!hasUser) throw new Error(`${where}: saslMechanism 'PLAIN' needs a username (option or URL)`);
      return;
    case 'EXTERNAL':
      if (!secure) throw new Error(`${where}: saslMechanism 'EXTERNAL' needs an amqps:// URL — the identity is the TLS client certificate`);
      if (!broker.tls?.cert || !broker.tls.key) {
        throw new Error(`${where}: saslMechanism 'EXTERNAL' needs a client certificate — set tls.cert and tls.key`);
      }
      if (hasUser || hasPassword) {
        throw new Error(`${where}: saslMechanism 'EXTERNAL' takes the identity from the client certificate — remove the username / password (options and URL)`);
      }
      return;
    default:
      throw new Error(`${where}: unknown saslMechanism '${String(broker.saslMechanism)}' (expected 'PLAIN' or 'EXTERNAL')`);
  }
}
