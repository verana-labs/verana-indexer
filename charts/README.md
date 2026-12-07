# Verana Indexer Helm Chart

This Helm chart deploys **Verana Indexer** application with a StatefulSet, supporting private and public ingress, persistent storage, and configurable environment variables. It is designed to be flexible, supporting PostgreSQL and Redis integrations.

## Features

* Deploys Verana Indexer with configurable replicas
* Supports private and public ingress with TLS certificates via cert-manager
* Persistent storage using PersistentVolumeClaim with customizable storage class and size
* Configurable environment variables for indexer ports, endpoints, and external services
* Optional PostgreSQL and Redis support
* Customizable deployment color label for easy versioning or environment differentiation

## Kubernetes Resources

* **Service:** Exposes a public API TCP port as well as the ones for redis and db (if enabled)
* **Public route:** an Ingress (ingress-nginx) or an HTTPRoute (Gateway API), picked with `ingress.type`
* **PersistentVolumeClaim:** One for PostgreSQL data (`database.storage.size`, created when `database.enabled`) and one 1Gi volume for Redis (created when `redis.enabled`).
* **StatefulSet:** Runs Verana Indexer container(s) with configurable replicas.

## Configuration

### General

| Parameter                      | Description                                 | Default       |
| ------------------------------ | ------------------------------------------- | ------------- |
| `name`                         | Application name                            | `idx`    |
| `namespace`                    | Kubernetes namespace                        | `default`     |
| `replicas`                     | Number of indexer pods                      | `1`           |
| `domain`                       | Domain for ingress hosts                    | `example.com` |

### Ports

| Parameter     | Description                              | Default |
| ------------- | ---------------------------------------- | ------- |
| `apiPort`   | Port for public API | `3001`  |

### Indexer Configuration

| Parameter                  | Description                                      | Default                          |
| -------------------------- | ------------------------------------------------ | -------------------------------- |
| `extraEnv`                 | Additional environment variables for indexer     | `[]`                            |

### Database Configuration (Optional)

| Parameter                    | Description                                                         | Default             |
| ---------------------------- | ------------------------------------------------------------------- | ------------------- |
| `database.enabled`           | Run PostgreSQL as a sidecar. Set `false` to use an external instance | `true`             |
| `database.host`              | PostgreSQL host. Keep `localhost` with the sidecar                  | `localhost`         |
| `database.port`              | PostgreSQL port. Keep `5432` with the sidecar                       | `5432`              |
| `database.user`              | PostgreSQL username                                                 | `verana_testnet1`   |
| `database.pwd`               | PostgreSQL password (plain text). If set, takes precedence over `pwdSecret`. Leave empty to use `pwdSecret`. | `pass` |
| `database.pwdSecret.name`    | Name of the Kubernetes Secret containing the DB password            | `""`                |
| `database.pwdSecret.key`     | Key inside the Secret for the DB password                           | `""`                |
| `database.db`                | PostgreSQL database name                                            | `verana_testnet1`   |

**Password via Kubernetes Secret:**

```yaml
database:
  pwd: ""              # leave empty to use the secret below
  pwdSecret:
    name: my-db-secret
    key: password
```

### Redis Configuration (Optional)

| Parameter                  | Description                                      | Default                          |
| -------------------------- | ------------------------------------------------ | -------------------------------- |
| `redis.enabled`            | Run Redis as a sidecar. Set `false` to use an external instance | `true`           |
| `redis.host`               | Redis host. Keep `localhost` with the sidecar    | `localhost`                      |
| `redis.port`               | Redis port. Keep `6379` with the sidecar         | `6379`                           |
| `redis.db`                 | Logical DB index                                 | `""` (0)                         |
| `redis.username`           | Redis ACL username                               | `""`                             |
| `redis.password`           | Redis password (plain text, percent-encoded). Takes precedence over `passwordSecret` | `""` |
| `redis.passwordSecret.name`| Name of the Kubernetes Secret with the Redis password | `""`                        |
| `redis.passwordSecret.key` | Key inside the Secret                            | `""`                             |

**External PostgreSQL and Redis:**

```yaml
database:
  enabled: false
  host: pg.example.internal
  port: 5432
  user: indexer
  db: verana
  pwd: ""
  pwdSecret:
    name: my-db-secret
    key: password
redis:
  enabled: false
  host: redis.example.internal
  port: 6379
  passwordSecret:
    name: my-redis-secret
    key: password
```

With `enabled: false` the chart creates no sidecar, PVC or Service port for that component, and the reindex Job connects to the same external host. TLS connections (`rediss://`, PostgreSQL `sslmode`) are not supported by the indexer.

On a fresh start and on reindex the indexer runs `FLUSHDB` on its Redis DB, so an external Redis must give it a logical DB (`redis.db`) that no other application uses.

### Persistent Storage

| Parameter                           | Description                                          | Default              |
| ----------------------------------- | ---------------------------------------------------- | -------------------- |
| `database.storage.size`             | Size of the PostgreSQL data volume                   | `20Gi`               |
| `database.storage.storageClassName` | Storage class for the PostgreSQL data volume         | `csi-cinder-classic` |

The Redis PVC is fixed at 1Gi; the indexer container needs no persistent volume.
See [Storage sizing](#storage-sizing) for how to pick `database.storage.size`.

### Ingress

| Parameter                      | Description                                 | Default       |
| ------------------------------ | ------------------------------------------- | ------------- |
| `ingress.public.enableCors`    | Enable CORS for public ingress              | `true`        |
| `ingress.type`                 | `ingress` for ingress-nginx, `gateway` for an HTTPRoute | `ingress` |
| `ingress.gateway.name`         | Gateway that accepts the route (type `gateway`) | `""`      |
| `ingress.gateway.namespace`    | Namespace of the Gateway, when it is another one | `""`     |
| `ingress.gateway.sectionName`  | HTTPS listener of the Gateway; empty attaches the route to every one | `""`   |

With type `gateway` the Gateway listener terminates TLS and holds the certificate, so `ingress.tlsSecret` and the CORS annotation take no part; the indexer answers CORS itself (see [CORS](#cors)), so browser clients work with both types. Leave `ingress.gateway.sectionName` empty only when the Gateway has a single HTTPS listener: a `parentRef` without it attaches the route to every listener, so a plain HTTP one would serve the app with no redirect.

### CORS

The indexer answers CORS itself, so it works behind an Ingress, an HTTPRoute or no proxy at all.

| Parameter       | Description                                                            | Default            |
| --------------- | ---------------------------------------------------------------------- | ------------------ |
| `cors.enabled`  | Let the indexer send CORS headers and answer preflight requests        | `true`             |
| `cors.origins`  | Allowed origins, comma separated. `*` allows every origin              | `*`                |
| `cors.methods`  | Allowed methods, comma separated                                       | `GET,POST,OPTIONS` |

Set `cors.enabled: false` when the proxy in front already adds the CORS headers, so they are not sent twice.

### Extra Environment Variables

Add any valid Kubernetes env entry to the Verana Indexer container with `extraEnv`. Supports plain values, `secretKeyRef`, `configMapKeyRef`, or any other `valueFrom` source:

```yaml
extraEnv:
  - name: MY_VAR
    value: "my-value"
  - name: MY_SECRET
    valueFrom:
      secretKeyRef:
        name: my-secret
        key: my-key
  - name: MY_CONFIGMAP_VAR
    valueFrom:
      configMapKeyRef:
        name: my-configmap
        key: my-key
```

---

### Resources

Configurable CPU/Memory requests and limits for Verana Indexer container and, if enabled, for PostgreSQL and Redis. Defaults are conservative and can be adjusted after observing real usage.

#### Indexer container

| Parameter                   | Description                    | Default |
| --------------------------- | ------------------------------ | ------- |
| `resources.requests.cpu`    | Minimum reserved CPU           | `100m`  |
| `resources.requests.memory` | Minimum reserved memory        | `256Mi` |
| `resources.limits.cpu`      | Maximum allowed CPU            | `500m`  |
| `resources.limits.memory`   | Maximum allowed memory         | `512Mi` |

#### PostgreSQL (optional)

> Applies only when `database.enabled: true`.

| Parameter                                  | Description              | Default |
| ------------------------------------------ | ------------------------ | ------- |
| `database.resources.requests.cpu`          | Minimum reserved CPU     | `150m`  |
| `database.resources.requests.memory`       | Minimum reserved memory  | `256Mi` |
| `database.resources.limits.cpu`            | Maximum allowed CPU      | `400m`  |
| `database.resources.limits.memory`         | Maximum allowed memory   | `512Mi` |

#### Redis (optional)

> Applies only when `redis.enabled: true`.

| Parameter                             | Description               | Default |
| ------------------------------------- | ------------------------- | ------- |
| `redis.resources.requests.cpu`        | Minimum reserved CPU      | `25m`   |
| `redis.resources.requests.memory`     | Minimum reserved memory   | `64Mi`  |
| `redis.resources.limits.cpu`          | Maximum allowed CPU       | `100m`  |
| `redis.resources.limits.memory`       | Maximum allowed memory    | `128Mi` |

#### Quick Helm overrides

```bash
helm upgrade --install idx ./verana-indexer-chart \
  -n your-namespace \
  --set resources.requests.cpu=100m \
  --set resources.requests.memory=256Mi \
  --set resources.limits.cpu=500m \
  --set resources.limits.memory=512Mi
```

## Storage sizing

The indexer keeps the full chain history and never prunes. Growth comes almost entirely
from block production; transactions and business objects are marginal at current volumes.

Measured with this indexer on verana-node v0.10.2 (3 validators, 5-6s block time):

| What | Cost |
| ---- | ---- |
| Block, even empty | ~3.1 KiB |
| Transaction | ~20-25 KiB |
| Business object (ecosystem, credential schema, participant, corporation, DID) | ~1-3 KiB |

That is **~1.4 GiB/month** of steady growth, plus **~3.1 GiB per million blocks** the
chain has already produced when the indexer first syncs (it always indexes from block 1;
testnet at ~4.9M blocks needs ~15 GiB up front).

The `20Gi` default fits roughly the first year of a fresh chain. For longer lifetimes or
older chains, expand the PVC over time: Kubernetes can grow a PVC in place but never
shrink it.

`DB_STORAGE_MAX_MB` (via `extraEnv`) makes the indexer stop crawling when the database
exceeds that size; set it below the PVC size (e.g. `17408` for 20Gi), since the image
default of `20480` equals the full volume.

## Reindexing

When you need to re-process all blocks from the beginning (e.g., after schema changes or data fixes), use the built-in reindex support instead of manually changing commands.

### How it works

1. A **pre-upgrade Helm hook Job** runs `pnpm reindex:prepare`, which:
   - Empties every table that is rebuilt from blocks (transactions, events, module tables) and restarts their ID sequences
   - Resets all service checkpoints to 0
   - Leaves the schema unchanged and runs no migrations
   - Preserves the `block` table (blocks are NOT re-fetched from RPC)
2. The Job connects to the DB via the K8s Service name (not localhost)
3. After the Job succeeds, the StatefulSet rolls out normally
4. `pnpm start` picks up from the reset checkpoints and re-processes all blocks

### Configuration

| Parameter                          | Description                              | Default |
| ---------------------------------- | ---------------------------------------- | ------- |
| `reindex.enabled`                  | Enable the pre-upgrade reindex Job       | `false` |
| `reindex.resources.requests.cpu`   | CPU request for the Job                  | `100m`  |
| `reindex.resources.requests.memory`| Memory request for the Job               | `256Mi` |
| `reindex.resources.limits.cpu`     | CPU limit for the Job                    | `500m`  |
| `reindex.resources.limits.memory`  | Memory limit for the Job                 | `512Mi` |
| `reindex.backoffLimit`             | Number of retries before marking failed  | `3`     |
| `reindex.activeDeadlineSeconds`    | Timeout for the Job                      | `600`   |

### Usage

**Trigger a reindex:**

```bash
helm upgrade --set reindex.enabled=true <release> <chart> -n <namespace>
```

**After the upgrade completes, disable reindex for future upgrades:**

```bash
helm upgrade --set reindex.enabled=false <release> <chart> -n <namespace>
```

> **Important:** If you leave `reindex.enabled=true`, every subsequent `helm upgrade` will re-run the reindex Job. Always set it back to `false` after the reindex completes.

### Local development

For local development (outside K8s), you can still use the original commands:

```bash
# Full reindex with auto-restart (local dev)
pnpm reindex:dev

# Or just the DB reset step (no service startup)
pnpm reindex:prepare:dev
```

---

## Usage

1. Update values in your `values.yaml` file as needed.
2. Install or upgrade the chart using Helm:

```bash
helm upgrade --install idx ./verana-indexer-chart -n your-namespace -f values.yaml
```

3. Monitor pods and ingress resources to ensure deployment success.

4. To uninstall and remove the deployment:

```bash
helm uninstall idx -n your-namespace
```

This will delete all resources created by the chart in the specified namespace.