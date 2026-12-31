# Contributing

Thanks for considering a contribution to `@softwarity/nestjs-amqp`.

## Local setup

```bash
git clone https://github.com/softwarity/nestjs-amqp.git
cd nestjs-amqp
npm ci
npm test
npm run build
```

The test suites need **Node.js ≥ 24.9**: NestJS 12 ships as ESM only, and Jest loads it through its `require(esm)` support (the `test` scripts pass `--experimental-vm-modules` for you).

## Running against a real broker

Start RabbitMQ 4.x locally (it ships AMQP 1.0 natively, no plugin needed):

```bash
docker run -d --name rabbitmq -p 5672:5672 -p 15672:15672 \
  rabbitmq:4-management
```

Declare the queues you intend to use (a stream for replies, work queues for your handlers) either via the Management UI (http://localhost:15672, `guest`/`guest`) or by mounting a `definitions.json`.

## Code style

- TypeScript strict mode, 2-space indent, single quotes, trailing commas.
- Comments explain *why*, not *what*. Don't restate the code.
- `npm run lint` must pass with 0 errors.
- `npm test` must pass.

## Releasing

Releases go through the [`softwarity/release-flow`](https://github.com/softwarity/release-flow) action. Never bump the version or write a version heading by hand.

1. Describe every change under `## NEXT RELEASE` in `RELEASE_NOTES.md`.
2. Push to `main`. The *Unit tests* workflow lints, tests, builds and packs the package, then waits on the job **Release (approve to publish)**.
3. Once the broker workflows are green too, approve that job (**Review deployments**). An empty comment is a `patch`; write `minor` or `major` otherwise.
4. The job bumps `package.json`, renames `## NEXT RELEASE` to the new version, reopens an empty one, tags `vX.Y.Z`, publishes to npm the very package that was tested, and creates the GitHub Release from those notes.

Not approving costs nothing. A commit whose message contains `[skip release]` offers no release.

### No npm token

npm trusts this repository's `unit-tests.yml`, in the `release` environment (npmjs.com → package → Settings → Trusted publishing). There is no secret to renew.
