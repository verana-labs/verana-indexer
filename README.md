# Verana Indexer

The **Verana Indexer** indexes a Verana (VPR) chain and serves its state over HTTP and WebSocket APIs for wallets, applications and the Verifiable Trust resolver.

The branch is being ported to the Indexer v5 specification. The v4 domain layer was removed and is rebuilt milestone by milestone; what remains is the service skeleton, configuration, test infrastructure and a few reusable helpers.

## Overview

Small Node applications written in TypeScript on the [Moleculer](https://moleculer.services/) framework, backed by PostgreSQL and Redis.

- `src/moleculer.config.ts`, `src/base` – broker configuration and service base class
- `src/services/api` – HTTP gateway (health route only for now), CORS settings, WebSocket server base
- `src/knexfile.ts`, `src/common` – database configuration, environment loading, generic helpers
- `src/scripts` – migration runner, build helper, log capture

## Setup

Requires Node 22 or newer and pnpm 10.

```bash
pnpm i
cp .env.example .env
pnpm run docker:dev
```

`pnpm run docker:dev` starts PostgreSQL and Redis with Docker, runs the migrations and starts the services with hot reload. Make sure the ports are free. `pnpm run up`, `stop` and `down` manage only the `psql` and `redis` services of `docker/docker-compose.yml`.

The Verana message codecs in `src/gen` are generated from the node's protos by `scripts/gen-codecs.sh <node-src-dir>` (needs `buf` and network); `src/gen/SOURCE` names the node commit. Run it again when the node pin moves.

## Configuration

The application is configured through environment variables; `.env.example` lists them all. A `.env` file in the working directory is read first, then `.env.example` fills any gap.

**Network:** `CHAIN_ID`, `RPC_ENDPOINT`, `LCD_ENDPOINT`.

**Database:** `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`, and the pool and timeout knobs `POSTGRES_POOL_MAX`, `POSTGRES_STATEMENT_TIMEOUT`, `POSTGRES_QUERY_TIMEOUT`, `DB_QUERY_TIMEOUT_MS`, `POSTGRES_CONNECTION_TIMEOUT`, `POSTGRES_POOL_ACQUIRE_TIMEOUT`, `POSTGRES_POOL_CREATE_TIMEOUT`, `POSTGRES_POOL_DESTROY_TIMEOUT`.

**Redis:** `TRANSPORTER` (service bus) and `CACHER`, for example `redis://127.0.0.1:6379`.

**Runtime:**
- `SERVICEDIR` / `SERVICES` – which service files Moleculer loads (`dist/src/services` and `**/*.service.js` in production, `src/services/` and `**/*.service.ts` in development)
- `PORT` – API gateway port (default `3001`)
- `CORS_ENABLED`, `CORS_ORIGINS`, `CORS_METHODS` – CORS answered by the gateway
- `WS_MAX_BUFFERED_BYTES`, `WS_BACKPRESSURE_WINDOW_MS` – a subscriber whose send buffer stays over the byte limit (default 8 MiB) for the window (default 10000) is closed with 1011
- `WS_MAX_CONNECTIONS` – subscription connections; new peers over the limit are closed with 1013 (default 10000)
- `MOLECULER_NAMESPACE`, `NAMESPACE`, `NODEID`, `REDIS_DB_NUMBER` – isolation between indexers sharing a Redis
- `LOGLEVEL`, `LOGGERTYPE`, `LOG_TO_CONSOLE`, `LOG_TO_FILE`, `LOG_FILE_PATH` and the other `LOGGER*` keys – logging
- `MIGRATION_MODE=lightweight` – minimal pool sizes for migrations; `src/scripts/migrate-if-needed.ts` sets it
- Moleculer knobs (`REQUEST_TIMEOUT`, `RETRYPOLICY`, `BREAKER_ENABLED`, `BULKHEAD_ENABLED`, `METRICS_*`, `TRACING_*`, ...) – see the [Moleculer configuration reference](https://moleculer.services/docs/0.14/configuration.html)

## Tests

Jest runs three projects with one worker:

```bash
pnpm run test:unit     # no database
pnpm run test:db       # needs PostgreSQL
pnpm run test:replay   # recorded-chain replays (none yet)
```

The `db` project connects through `TEST_DB_HOST`, `TEST_DB_PORT`, `TEST_DB_USER`, `TEST_DB_PASSWORD` and `TEST_DB_NAME`; unset values fall back to `localhost` and the `POSTGRES_*` settings, with `POSTGRES_DB_TEST` as the database. The database is created when it is missing. When any of `TEST_DB_HOST`, `TEST_DB_PORT`, `TEST_DB_NAME` or `TEST_DB_USER` is set, the database counts as externally configured: no Docker service is started and the suite fails fast if PostgreSQL is unreachable. When none is set and PostgreSQL is unreachable, the suite starts `psql` (and `redis`, unless `TEST_REDIS_URL` is set) from `docker/docker-compose.yml`, and refuses if a container with the same fixed name belongs to another compose project.

## Checks

```bash
pnpm run check-types
pnpm run check-format
pnpm run build
```

## Deployment

The Docker image is built from `docker/Dockerfile`; the Helm chart is in `charts/` (see `charts/README.md`). For a different network adjust `CHAIN_ID`, `RPC_ENDPOINT`, `LCD_ENDPOINT` and the database credentials.
