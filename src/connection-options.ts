import type { ConnectionOptions } from 'rhea';
import type { ResolvedBrokerOptions } from './amqp.options';

/** IANA ports: AMQP over TCP, AMQP over TLS. */
const AMQP_PORT = 5672;
const AMQPS_PORT = 5671;

/**
 * Translate one broker's resolved options into what `rhea.connect()` takes.
 * Pure — no I/O — so every combination of URL, credentials, TLS and SASL
 * mechanism can be checked without a broker.
 *
 *   - `amqps://` selects the TLS transport, port 5671 unless the URL says
 *     otherwise. The `tls` options go at the top level: rhea passes the whole
 *     object to Node's `tls.connect()`.
 *   - Credentials embedded in the URL (`amqp://user:pass@host`) take effect
 *     only when explicit `username` / `password` options are unset — a single
 *     connection string is a common 12-factor pattern.
 *   - `saslMechanism: 'EXTERNAL'` sends no username / password at all: with
 *     one, rhea would offer PLAIN as well, and the identity would no longer be
 *     the certificate's alone. `resolveAmqpOptions` already refuses that mix;
 *     dropping them here is the second lock.
 */
export function toRheaConnectOptions(options: ResolvedBrokerOptions): ConnectionOptions {
  const url = new URL(options.url);
  const secure = url.protocol === 'amqps:';
  const external = options.saslMechanism === 'EXTERNAL';
  const urlUser = url.username ? decodeURIComponent(url.username) : undefined;
  const urlPass = url.password ? decodeURIComponent(url.password) : undefined;
  const tls = options.tls;
  return {
    host: url.hostname || 'localhost',
    port: url.port ? Number(url.port) : secure ? AMQPS_PORT : AMQP_PORT,
    transport: secure ? 'tls' : 'tcp',
    ...(!external && {
      username: options.username ?? urlUser,
      password: options.password ?? urlPass,
    }),
    ...(external && { enable_sasl_external: true }),
    ...(secure &&
      tls && {
        ...(tls.ca !== undefined && { ca: tls.ca }),
        ...(tls.cert !== undefined && { cert: tls.cert }),
        ...(tls.key !== undefined && { key: tls.key }),
        ...(tls.passphrase !== undefined && { passphrase: tls.passphrase }),
        ...(tls.servername !== undefined && { servername: tls.servername }),
        ...(tls.rejectUnauthorized !== undefined && { rejectUnauthorized: tls.rejectUnauthorized }),
      }),
    container_id: options.name,
    idle_time_out: options.idleTimeoutMs,
    reconnect: true,
    reconnect_limit: options.reconnectLimit,
    initial_reconnect_delay: options.initialReconnectDelayMs,
    max_reconnect_delay: options.maxReconnectDelayMs,
  };
}
