import { resolveAmqpOptions, type SingleBrokerOptions } from '../src/amqp.options';
import { toRheaConnectOptions } from '../src/connection-options';

function connectOptionsFor(opts: SingleBrokerOptions): ReturnType<typeof toRheaConnectOptions> {
  return toRheaConnectOptions(resolveAmqpOptions(opts).brokers.get('default')!);
}

describe('toRheaConnectOptions', () => {
  const cert = 'CLIENT CERT';
  const key = 'CLIENT KEY';

  it('plain TCP on 5672 by default', () => {
    const o = connectOptionsFor({ url: 'amqp://broker' });
    expect(o).toMatchObject({ host: 'broker', port: 5672, transport: 'tcp' });
  });

  it('TLS on 5671 by default for amqps:// — the IANA port, not 5672', () => {
    const o = connectOptionsFor({ url: 'amqps://broker' });
    expect(o).toMatchObject({ host: 'broker', port: 5671, transport: 'tls' });
  });

  it('keeps an explicit port', () => {
    expect(connectOptionsFor({ url: 'amqps://broker:5685' }).port).toBe(5685);
  });

  it('hands the tls options to rhea at the top level, where tls.connect() reads them', () => {
    const o = connectOptionsFor({
      url: 'amqps://broker',
      tls: { ca: 'CA', cert, key, passphrase: 'pw', servername: 'broker.internal', rejectUnauthorized: false },
    });
    expect(o).toMatchObject({ ca: 'CA', cert, key, passphrase: 'pw', servername: 'broker.internal', rejectUnauthorized: false });
  });

  it('adds no TLS key that was not set', () => {
    const o = connectOptionsFor({ url: 'amqps://broker', tls: { ca: 'CA' } });
    for (const absent of ['cert', 'key', 'passphrase', 'servername', 'rejectUnauthorized']) {
      expect(o).not.toHaveProperty(absent);
    }
  });

  it('takes credentials from the URL when no option overrides them (decoded)', () => {
    const o = connectOptionsFor({ url: 'amqp://us%40er:p%3Ass@broker' });
    expect(o).toMatchObject({ username: 'us@er', password: 'p:ss' });
    const overridden = connectOptionsFor({ url: 'amqp://u:p@broker', username: 'opt-user', password: 'opt-pass' });
    expect(overridden).toMatchObject({ username: 'opt-user', password: 'opt-pass' });
  });

  it('EXTERNAL: offers SASL EXTERNAL and sends no username / password at all', () => {
    const o = connectOptionsFor({ url: 'amqps://broker', saslMechanism: 'EXTERNAL', tls: { ca: 'CA', cert, key } });
    expect(o.enable_sasl_external).toBe(true);
    expect(o).not.toHaveProperty('username');
    expect(o).not.toHaveProperty('password');
    // rhea only offers EXTERNAL when the socket is TLS and a certificate is set.
    expect(o).toMatchObject({ transport: 'tls', cert, key });
  });

  it('without EXTERNAL, never offers it', () => {
    expect(connectOptionsFor({ url: 'amqps://u:p@broker', tls: { cert, key } })).not.toHaveProperty('enable_sasl_external');
  });

  it('keeps the connection behaviour options', () => {
    const r = resolveAmqpOptions([{ name: 'svc', url: 'amqp://broker', reconnectLimit: 3, idleTimeoutMs: 5000 }]);
    const o = toRheaConnectOptions(r.brokers.get('svc')!);
    expect(o).toMatchObject({ container_id: 'svc', reconnect: true, reconnect_limit: 3, idle_time_out: 5000 });
  });
});
