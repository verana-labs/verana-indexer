# Verana Indexer

The **Verana Indexer** indexes a Verana (VPR) chain from its genesis and serves its state, with its history, over HTTP and WebSocket APIs for wallets, applications and other services. It implements the Indexer v5 specification ([verana-labs/verana-spec](https://github.com/verana-labs/verana-spec), `v5/verana-indexer`).

The Verifiable Trust resolver (Resolve, List Changes, List Indexed DIDs, List Presented Credentials and their WebSocket) and the TRQP endpoint are part of this version.

## What it indexes

For every block from the genesis height the indexer reads the block and its results from a CometBFT node, decodes the messages and events and applies them, in block order, to PostgreSQL:

- the state of every VPR module at every height: corporations, groups and the council, governance frameworks, ecosystems, credential schemas, verifiable services, accreditations, participants and delegations, digests, trust deposits, exchange rates and records, distribution, and the module parameters;
- an activity item for every change of an entity, with its history, and the events the specification names;
- statistics, and a snapshot of the indexer state.

State is versioned by block height, so every Get and List method answers for a past height. A genesis is seeded before the first block, for a first genesis and an exported one alike; an exported genesis starts a new segment of the same index.

## Overview

Two Moleculer services on Node.js, written in TypeScript, backed by PostgreSQL and Redis:

- `applier` (`src/services/core`) – reads blocks from the node (`src/core/fetch`), splits and applies them through the module handlers (`src/core`, `src/modules`) and follows the chain tip
- `api` (`src/services/api`, `src/api`) – the read API: `/v5/<module>/...` routes, `/v5/verifiable-trust/*`, `/v5/trqp/*`, `/v5/indexer/*` (status, version, block height, params, events, changes, history, snapshot) and the WebSockets `/v5/indexer/subscribe` and `/v5/verifiable-trust/subscribe`. A few fields are read from the node's REST at the height asked (see Node requirements)
- `src/migrations` – the schema, a baseline migration and those that follow; `src/scripts/migrate-if-needed.ts` runs them
- `src/gen` – message codecs generated from the node's protos by `scripts/gen-codecs.sh <node-src-dir>` (needs `buf` and network); `src/gen/SOURCE` names the node commit. Run it again when the node pin moves

## Node requirements

The indexer reads, for every block from the genesis `initial_height`, the block and its block results. The node it reads MUST hold both: `min-retain-blocks = 0` in `app.toml` and `discard_abci_responses = false` in the `[storage]` section of `config.toml`. A node started from a state-sync snapshot holds no earlier block and cannot serve a sync from genesis. Queries of current state cannot replace the blocks: an entry the chain deleted, and the attributes of past events, exist only there.

The fields the indexer proxies from the node for past blocks need the state of those blocks too, so the node behind `NODE_REST_URL` must be an archive node (`pruning = "nothing"`).

Endpoints used:

| Endpoint | Use |
| -------- | --- |
| CometBFT RPC `status` | chain id, latest and earliest height |
| CometBFT RPC `genesis`, `genesis_chunked` | the genesis document, unless `GENESIS_FILE` is set |
| CometBFT RPC `block`, `block_results` | every block and its results, in HTTP batches |
| Node REST `/cosmos/base/tendermint/v1beta1/node_info`, `/blocks/latest` | node version and height for the status routes |
| Node REST `/ac/v1/beneficiaries`, `/de/v1/authz/get`, `/de/v1/sponsorship/get`, `/vs/v1/get`, `/poa/v1/council`, `/td/v1/params`, `/cosmos/feegrant/v1beta1/allowance/{granter}/{grantee}` | chain-proxied fields, queried at the height of the request (`x-cosmos-block-height`) |

The REST endpoints are optional: without `NODE_REST_URL` the proxied fields are left out.

## Setup

Requires Node 22 or newer, pnpm 10 and Docker (for PostgreSQL and Redis in development).

```bash
pnpm i
cp .env.example .env
```

`.env.example` holds the settings of a build. To run the sources, set these three in `.env`:

```bash
NODE_ENV=development
SERVICEDIR=src/services/
SERVICES=**/*.service.ts
```

```bash
pnpm run docker:dev
```

`pnpm run docker:dev` starts PostgreSQL and Redis with Docker, runs the migrations and starts both services with hot reload. Make sure the ports are free. `pnpm run up`, `stop` and `down` manage only the `psql` and `redis` services of `docker/docker-compose.yml`.

Set `CHAIN_RPC` in `.env` to the RPC of the node to index; without it the default of `.env.example` applies, the Verana testnet RPC.

Production:

```bash
pnpm run build && pnpm run migrate && pnpm start
```

Docker image and stack:

```bash
docker build -f docker/Dockerfile -t verana-indexer:dev .
docker compose -f docker/docker-compose-full.yml --env-file docker/docker.env up -d
```

`docker/docker.env` holds the defaults of the image (it is the uncommented part of `.env.example`); `CHAIN_RPC` (or `RPC_ENDPOINT`, which wins over the compose default), `NODE_REST_URL` and `PREVIOUS_CHAIN_RPC` can be set in the environment of the compose command; `docker.env` sets no `CHAIN_RPC`, so that an explicit `RPC_ENDPOINT` is not shadowed. The Helm chart is in `charts/` (see `charts/README.md`).

To replay recordings of a chain into an empty database: `pnpm exec tsx src/scripts/replay_cli.ts <recording.jsonl.gz>...`.

## Configuration

Everything is set through environment variables. `.env.example` lists them all with their defaults. A `.env` file in the working directory is read first, then `.env.example` fills any gap, so a value set in `.env.example` is the default of every run.

**Chain**

| Variable | Meaning | Default |
| -------- | ------- | ------- |
| `CHAIN_RPC` | CometBFT RPC of the node; `RPC_ENDPOINT` is used when it is not set | `https://rpc.testnet.verana.network/` (`.env.example`) |
| `PREVIOUS_CHAIN_RPC` | RPC of the node of the chain before an exported genesis, read once up to its last block | none |
| `GENESIS_FILE` | genesis file read instead of the node's genesis | none |
| `NODE_REST_URL` | REST of the node for the chain-proxied fields | none |
| `NODE_REST_URLS` | JSON object of earlier chain ids to their REST URLs | none |
| `PROXY_CONCURRENCY` | node calls of the API in flight at once, a whole number of at least 1 | `32` |
| `BLOCK_INTERVAL_MS` | expected block interval of the chain, announced as `block_interval_ms`; subscribers take twice it as the liveness timeout and the status route takes three times it (at least 30 s) as the heartbeat age limit | `6000` |
| `NODE_POLL_INTERVAL_MS` | how often the applier reads the node for a new block, and the wait of the API's fallback poll and of the subscription retries | `1000` |
| `APPLY_COMMIT_BLOCKS`, `APPLY_COMMIT_MS` | a commit closes after this many blocks or milliseconds | `500`, `2000` |
| `PREFETCH_BYTES` | bytes of fetched blocks held ahead of the applier | `67108864` |
| `PARTITION_STEP` | block height range of one partition of the block tables; fixed once the tables exist | `1000000` |

**Resolver**

| Variable | Meaning | Default |
| -------- | ------- | ------- |
| `ECS_WHITELIST` | Entries of the WL-ECS list, comma or space separated, each `ID@TIME`: a decimal id of the indexed VPR (not a DID) and the time the operator listed it (`dateTimeStamp`, a value with no offset is UTC). An entry with no time or an invalid one is void, as is one whose Ecosystem does not exist or was created after the time. An item whose id is not an id stops the start; each change of the entries is kept as a version that is in force from the next block, and the ids in force are shown by Get Indexer Status | empty |
| `RESOLVER_ALLOW_PRIVATE` | local test network only: fetch from private addresses, and look names up as the system does, hosts file included; a public network must leave it off, and its names are asked at the name servers of the system | `false` |
| `RESOLVER_ALLOW_PRIVATE_HOSTS` | the same for the hosts it names only, comma separated; a leading dot covers every name below it | empty |
| `RESOLVER_FETCH_CONCURRENCY`, `RESOLVER_FETCH_PER_HOST` | slots for fetches, in all and per host; a fetch gives its slot to the next one after 250 ms and goes on, up to 8 fetches in flight per slot | `64`, `16` |

**API**

| Variable | Meaning | Default |
| -------- | ------- | ------- |
| `PORT` | HTTP and WebSocket port | `3001` |
| `API_REQUEST_TIMEOUT_MS` | per-request deadline; past it the answer is 503 | `10000` |
| `API_RETRY_AFTER_SECONDS` | `Retry-After` of a 503 | `5` |
| `API_MAX_BODY_BYTES` | POST bodies larger than this are 413 | `8388608` |
| `API_READ_POOL_MAX` | connections of the read pool of the API, one per request in flight | `32` |
| `WS_MAX_BUFFERED_BYTES`, `WS_BACKPRESSURE_WINDOW_MS` | a subscriber whose send buffer stays over the byte limit for the window is closed with 1011 | `8388608`, `10000` |
| `WS_MAX_MESSAGE_BYTES` | WebSocket frames larger than this close the connection with 1009 | `8388608` |
| `WS_MAX_CONNECTIONS` | subscription connections; new peers over the limit are closed with 1013 | `10000` |
| `CORS_ENABLED`, `CORS_ORIGINS`, `CORS_METHODS` | CORS answered by the gateway; an origin can hold `*`, as in `https://*.verana.network`; set `CORS_ENABLED=false` when a proxy in front adds the headers | `true`, `*`, `GET,POST,OPTIONS` |

**Database and Redis**

| Variable | Meaning | Default |
| -------- | ------- | ------- |
| `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | the database | `localhost`, none, none, none, `verana_testnet1` |
| `POSTGRES_POOL_MAX` | pool of the services | `100` |
| `POSTGRES_STATEMENT_TIMEOUT`, `POSTGRES_QUERY_TIMEOUT` | milliseconds | `600000` |
| `POSTGRES_CONNECTION_TIMEOUT`, `POSTGRES_POOL_ACQUIRE_TIMEOUT`, `POSTGRES_POOL_CREATE_TIMEOUT`, `POSTGRES_POOL_DESTROY_TIMEOUT` | pool timeouts, milliseconds | `60000`, `60000`, `30000`, `5000` |
| `POSTGRES_IDLE_IN_TRANSACTION_TIMEOUT_MS` | idle-in-transaction timeout of a connection | `30000` |
| `DB_QUERY_TIMEOUT_MS`, `HEAVY_BROKER_CALL_TIMEOUT_MS` | timeouts of heavy queries and calls | `120000`, `600000` |
| `MIGRATION_MODE=lightweight` | minimal pool sizes; `src/scripts/migrate-if-needed.ts` sets it | unset |
| `TRANSPORTER`, `CACHER` | Redis URLs of the service bus and the cache, e.g. `redis://127.0.0.1:6379` | none |

**Runtime and logging**

| Variable | Meaning | Default |
| -------- | ------- | ------- |
| `NODE_ENV` | `production` for a build, which starts with no other value; `development` or `test` run the sources | `production` |
| `SERVICEDIR`, `SERVICES` | service files Moleculer loads (`dist/src/services` and `**/*.service.js` in production, `src/services/` and `**/*.service.ts` in development) | none |
| `NAMESPACE`, `NODEID` | Moleculer namespace and node id prefix; give each indexer on a shared Redis its own namespace | none |
| `LOGLEVEL`, `LOGGERTYPE`, `LOGGERCOLORS`, `LOGGERMODULECOLORS`, `LOGGERFORMATTER`, `LOGGERAUTOPADDING` | console logging | `info`, `Console`, `true`, `false`, `full`, `false` |
| `LOG_TO_CONSOLE`, `LOG_TO_FILE`, `LOG_FILE_PATH`, `LOG_DIR`, `ERROR_LOG_FILE` | log capture of `src/scripts/global-log-capture.mjs` | `true`, `false`, `logs/errors.log` |
| `METRICS_ENABLED`, `METRICS_TYPE`, `METRICS_PORT`, `METRICS_PATH` | Moleculer metrics (`.env.example` turns them off) | `1`, `Prometheus`, `3030`, `/metrics` |
| `TRACING_ENABLED`, `TRACING_TYPE`, `TRACING_ZIPKIN_URL`, `TRACING_COLORS`, `TRACING_WIDTH`, `TRACING_GUAGEWIDTH` | Moleculer tracing | `false`, `Console`, `http://zipkin:9411`, `true`, `100`, `40` |
| `GITHUB_RUN_NUMBER`, `BUILD_NUMBER`, `CI_PIPELINE_IID` | the first one set is the build number of the version string | none |
| `SERIALIZER`, `REQUEST_TIMEOUT`, `RETRYPOLICY`, `RETRIES`, `RETRYDELAY`, `RETRYMAXDELAY`, `RETRYFACTOR`, `MAXCALLLEVEL`, `HEARTBEATINTERVAL`, `HEARTBEATTIMEOUT`, `CTXPARAMSCLONING`, `TRACKING_ENABLED`, `TRACKINGSHUTDOWNTIME`, `BALANCER_ENABLED`, `STRATEGY`, `PREFERLOCAL`, `BREAKER_ENABLED`, `BREAKERTHRESHOLD`, `BREAKERMINREQCOUNT`, `WINDOWTIME`, `HALFOPENTIME`, `BULKHEAD_ENABLED`, `CONCURRENCY`, `MAXQUEUESIZE` | Moleculer broker settings, see the [configuration reference](https://moleculer.services/docs/0.14/configuration.html) | see `.env.example` |

The test suites read `POSTGRES_DB_TEST`, `TEST_DB_HOST`, `TEST_DB_PORT`, `TEST_DB_USER`, `TEST_DB_PASSWORD`, `TEST_DB_NAME` and `TEST_REDIS_URL`.

## Tests

Jest runs four projects with one worker:

```bash
pnpm run test:unit     # no database
pnpm run test:db       # needs PostgreSQL
pnpm run test:spec     # the specification, over recorded chains and the API, needs PostgreSQL
pnpm run test:replay   # replays of recordings of a real chain
```

The `db` and `spec` projects connect through `TEST_DB_HOST`, `TEST_DB_PORT`, `TEST_DB_USER`, `TEST_DB_PASSWORD` and `TEST_DB_NAME`; unset values fall back to `localhost` and the `POSTGRES_*` settings, with `POSTGRES_DB_TEST` as the database. The database is created when it is missing. When any of `TEST_DB_HOST`, `TEST_DB_PORT`, `TEST_DB_NAME` or `TEST_DB_USER` is set, the database counts as externally configured: no Docker service is started and the suite fails fast if PostgreSQL is unreachable. When none is set and PostgreSQL is unreachable, the suite starts `psql` (and `redis`, unless `TEST_REDIS_URL` is set) from `docker/docker-compose.yml`, and refuses if a container with the same fixed name belongs to another compose project.

CI (`.github/workflows/test.yml`) runs the projects in parallel jobs, each with its own PostgreSQL and Redis: `unit`, `db` in 3 shards, `spec` in 10 and `replay` in 8 (`jest --selectProjects <project> --shard=<i>/<n>`). A job checks that every `*.spec.ts` file belongs to a project, and the `test` job passes only when every shard does. When a project grows, raise its shard count in the matrix.

## Checks

```bash
pnpm run check-types
pnpm run check-format
pnpm run build
```

## Deployment

The Docker image is built from `docker/Dockerfile`; the Helm chart is in `charts/` (see `charts/README.md`). For a different network set `CHAIN_RPC`, `NODE_REST_URL` and the database credentials.

A node upgrade that adds an event to one of the twelve VPR modules needs an indexer release that handles it first. An event of those modules that this release does not know stops crawling at its block: Get Indexer Status shows `is_crawling` false, `stopped_reason` `fail-stop` and `last_error` `block <height>: unknown event <module>/<type>`, the API keeps answering, and a restart stops at the same block. The way forward is a release that handles the event.

When the network restarts from an exported genesis under another chain id, the running indexer stops at its first block with `chain id mismatch`. Set `PREVIOUS_CHAIN_RPC` to a node of the earlier chain if its last blocks are not indexed yet, and `NODE_REST_URLS` to serve the chain-proxied fields of its blocks, then restart the indexer: it goes on in the same database.
