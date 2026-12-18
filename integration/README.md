# Integration tests

End-to-end tests that exercise the library against **real broker containers** — RabbitMQ 4.x, Apache Artemis, Apache Qpid Broker-J, and Kalahari when an image is supplied. Run separately from the unit suite to keep `npm test` fast and Docker-free.

## Prerequisites

- Docker + Compose v2 (`docker compose ...`)
- `openssl`, for the test PKI (generated, never committed)
- The library deps (`npm ci` at the repo root)

## Ports used (host side)

To avoid conflicting with a local broker on the standard ports, the compose
file maps the test brokers to non-default host ports:

| Broker | AMQP | AMQP over TLS (PLAIN) | AMQP over TLS (client cert + EXTERNAL) | Mgmt UI |
|---|---|---|---|---|
| RabbitMQ | `5674` | `5684` | `5684` (same listener) | http://localhost:15674 |
| Artemis  | `5675` | `5685` | `5695` | http://localhost:8161 |
| Qpid     | `5676` | `5686` | `5696` | http://localhost:8163 |
| Kalahari | `5677` | — | — | — |

Override per-spec via the `AMQP_<BROKER>_URL`, `AMQP_<BROKER>_TLS_URL` and `AMQP_<BROKER>_EXTERNAL_URL` env vars (`<BROKER>` = `RABBITMQ`, `ARTEMIS`, `QPID`).

## One-shot run

```bash
npm run test:integration
```

Jest generates the test PKI, then spawns Docker via the `globalSetup`/`globalTeardown` hooks. The containers are torn down even if tests fail.

## Iterating on a single spec

To skip the docker compose lifecycle (e.g. when iterating in your IDE):

```bash
# In a separate shell, generate the PKI and start the brokers manually:
integration/tls/generate.sh
docker compose -f integration/docker-compose.yml up -d --wait

# Run jest with the lifecycle disabled:
SKIP_BROKER_SETUP=1 KEEP_BROKERS=1 npm run test:integration -- integration/specs/artemis.spec.ts
```

## What's covered

Each broker spec runs the same scenarios, 21 on RabbitMQ, Artemis and Qpid:

1. `emit` + `@Consume` round-trip
2. `send` + return value (request/reply via the shared reply destination)
3. `@Subscribe` fan-out — two subscribers, both get the message
4. Retry on throw — succeeds on a later attempt (`maxDelivery > 1`)
4b. Retry exhausted — exactly `maxDelivery` attempts, then nothing
5. DLQ on permanent failure — message routed to the broker DLQ after exactly `maxDelivery` attempts
6. Body codec — `Date` round-trip
7. `AmqpDestinations` runtime lookup
8. `emitConfirmed` — accepted, and the consumer gets it
9. / 10. Trace context across the broker, and a missing destination surfacing as `unsent`
11. `send()` across two instances — every reply reaches the instance that asked
12. Durable subscription — what is published while the subscriber is away is delivered when it returns
13. Selector — the subscriber only gets the messages its application properties match
14. Large message — 4 MiB round-trip, intact
15. TLS — `amqps://` with the test CA, SASL PLAIN
16. SASL EXTERNAL — the client certificate is the identity; 16b, a certificate the CA did not sign gets no connection

17. Raw bodies — XML as an AMQP string and in a data section, every byte value in a data section, JSON in a data section read by the default format
18. AMQP filters — properties, application properties, SQL, a selector beside filters, and on Kalahari `JSONPATH` / `XPATH` selectors: each subscriber gets exactly the messages its filters match (RabbitMQ, Kalahari)
19. No-local — an instance does not hear its own broadcasts (Artemis, Qpid, Kalahari)
20. A filter the broker does not apply stops the consumer with an `AmqpFilterError`; on Kalahari, one it refuses (`amqp:invalid-field`) too

Scenarios 11 to 16b are written once, in `fixtures/external-scenarios.ts`, and 17 to 20 in `fixtures/raw-and-filters.ts`; each runs against every broker that implements it.

## Kalahari

Kalahari's spec is skipped unless `AMQP_KALAHARI_URL` is set, and this repository's CI does not run it: Kalahari's own CI does. To run it here, name a Kalahari image (e.g. one built from the Kalahari repository), then:

```bash
KALAHARI_IMAGE=kalahari docker compose -f integration/docker-compose.yml --profile kalahari up -d --wait kalahari
AMQP_KALAHARI_URL=amqp://app:app@localhost:5677 SKIP_BROKER_SETUP=1 KEEP_BROKERS=1 \
  npm run test:integration -- integration/specs/kalahari.spec.ts
```

The `kalahari` service sits behind a compose profile: a plain `docker compose up` leaves it out. Its topology is `kalahari/kalahari.toml`.

Kalahari's own CI also runs `artemis.spec.ts` against Kalahari, with `AMQP_ARTEMIS_URL` pointing at it. There, set `AMQP_ARTEMIS_APPLIES_FILTERS=1`: Kalahari applies application-properties filters, which Artemis does not. Test 20 then checks the other way round: the filter is echoed back, and only matching messages arrive.

A separate `multi-broker.spec.ts` boots RabbitMQ and Artemis in one process and verifies cross-broker isolation, brand detection, and the strict broker-name requirement.

## Topology

- **RabbitMQ** — `rabbitmq/definitions.json` loaded at boot by the management plugin (queues, streams, DLX, bindings, the certificate user). `rabbitmq.conf` adds the TLS listener and SASL EXTERNAL (plugin `rabbitmq_auth_mechanism_ssl`, enabled in `enabled_plugins`).
- **Artemis** — `artemis/broker.properties`, dropped into the image's `etc-override/` folder: the entrypoint copies it into the instance right after its first-boot `artemis create`, and Artemis applies it on top of the generated `broker.xml`. Anycast queues, multicast addresses for broadcast and replies, a dead-letter address, auto-creation off, two TLS acceptors. `login.config` + `cert-*.properties` add the JAAS domain of the EXTERNAL acceptor. (Mounting a whole `broker.xml` instead makes the entrypoint skip the instance creation.)
- **Kalahari** — `kalahari/kalahari.toml`, mounted in place of the image's default configuration: anycast addresses for the work queues, multicast ones for broadcast, replies and the filter scenarios.
- **Qpid** — `qpid/config.json` (ports, TLS key/trust stores, the External authentication provider) and `qpid/default.json` (queues, and fanout exchanges for every broadcast destination), copied by the image from `work-override/`. Qpid creates nothing on its own.
- **TLS** — `tls/generate.sh` writes a test CA, a server certificate, a client certificate (`CN=integ-client`) and a self-signed "rogue" one to `tls/generated/` (git-ignored). Idempotent; re-generated when the server certificate is about to expire.

We don't dogfood `emitTopologyManifest` here — keeping the test orchestration independent of the feature under test.

## CI

One workflow per broker (`.github/workflows/integration-{rabbitmq,artemis,qpid,multi-broker}.yml`) runs on every push: it generates the PKI, starts the containers, then runs the spec with the lifecycle disabled.
