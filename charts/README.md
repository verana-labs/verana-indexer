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
| `replicas`                     | Number of indexer pods                      | `1`           |
| `global.domain`                | Domain for ingress hosts                    | `testnet.verana.network` |

### Ports

| Parameter     | Description                              | Default |
| ------------- | ---------------------------------------- | ------- |
| `apiPort`   | Port of the API (`PORT`): HTTP and the WebSockets `/v5/indexer/subscribe` and `/v5/verifiable-trust/subscribe` | `3001`  |

### Indexer Configuration

| Parameter                  | Description                                      | Default                          |
| -------------------------- | ------------------------------------------------ | -------------------------------- |
| `nodeOptions`              | `NODE_OPTIONS` of the indexer container (heap about 75% of the memory limit) | `--max-old-space-size=3072 --max-semi-space-size=64` |
| `extraEnv`                 | Additional environment variables for indexer     | `[]`                            |

### Chain

The indexer reads one chain through a node. Without `chain.rpc` the image falls back to the `CHAIN_RPC` default of its `.env.example`, `https://rpc.testnet.verana.network/`, and syncs that network.

| Parameter            | Description                                                                 | Default |
| -------------------- | --------------------------------------------------------------------------- | ------- |
| `chain.rpc`          | CometBFT RPC of the node (`CHAIN_RPC`)                                      | `""`    |
| `chain.previousRpc`  | RPC of the node of the chain before an exported genesis (`PREVIOUS_CHAIN_RPC`) | `""` |
| `chain.genesisFile`  | Genesis file in the container, read instead of the node's genesis (`GENESIS_FILE`) | `""` |
| `chain.restUrl`      | REST of the node, for the chain-proxied fields (`NODE_REST_URL`)            | `""`    |
| `chain.restUrls`     | JSON object of earlier chain ids to their REST URLs (`NODE_REST_URLS`)      | `""`    |
| `chain.blockIntervalMs` | Expected block interval in milliseconds, announced to clients (`BLOCK_INTERVAL_MS`) | `6000` |

The node must hold every block and its results from the genesis height: `min-retain-blocks = 0` in `app.toml` and `discard_abci_responses = false` in the `[storage]` section of `config.toml`, and not a state-sync start. The chain-proxied fields of past blocks also need the state of those blocks (`pruning = "nothing"`, an archive node). Any other indexer setting (`API_*`, `WS_*`, `APPLY_*`, `NODE_POLL_INTERVAL_MS`, ...) goes through `extraEnv`; the root README lists them.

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

With `enabled: false` the chart creates no sidecar, PVC or Service port for that component. TLS connections (`rediss://`, PostgreSQL `sslmode`) are not supported by the indexer.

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
| `ingress.public.enableCors`    | Let ingress-nginx answer CORS in place of the indexer: for every origin, whatever `cors.origins` says, and without the `At-Block-Height` header | `false` |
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
| `cors.origins`  | Allowed origins, comma separated. `*` allows every origin, `https://*.verana.network` every subdomain | `*` |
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
| `resources.requests.cpu`    | Minimum reserved CPU           | `250m`  |
| `resources.requests.memory` | Minimum reserved memory        | `512Mi` |
| `resources.limits.cpu`      | Maximum allowed CPU            | `2`     |
| `resources.limits.memory`   | Maximum allowed memory         | `4Gi`   |

#### PostgreSQL (optional)

> Applies only when `database.enabled: true`.

| Parameter                                  | Description              | Default |
| ------------------------------------------ | ------------------------ | ------- |
| `database.resources.requests.cpu`          | Minimum reserved CPU     | `100m`  |
| `database.resources.requests.memory`       | Minimum reserved memory  | `256Mi` |
| `database.resources.limits.cpu`            | Maximum allowed CPU      | `500m`  |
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
  --set resources.requests.cpu=250m \
  --set resources.requests.memory=512Mi \
  --set resources.limits.cpu=2 \
  --set resources.limits.memory=4Gi
```

## Storage sizing

The indexer keeps the full history and never prunes: every block with its transactions, every version of every entity, and an activity item for every change. The database grows with block production and with chain activity, so size `database.storage.size` from the chain you index and watch the volume after the first sync. Kubernetes can grow a PVC in place but never shrink it, so start modest and expand.

## Upgrading from v4

v5 cannot read a v4 database: it starts from an empty one. An upgrade keeps the PostgreSQL volume, so the indexer container then restarts in a loop with `this database holds a v4 indexer`.

To keep the v4 data, create an empty database next to it and set `database.db` to its name:

```bash
kubectl -n your-namespace exec idx-0 -c postgres -- createdb -U verana_testnet1 verana_v5
helm upgrade idx ./verana-indexer-chart -n your-namespace -f values.yaml
```

If the pod was already restarting in a loop, delete it once after the upgrade (`kubectl -n your-namespace delete pod idx-0`): Kubernetes does not replace a pod that never became ready.

To delete the v4 data instead, delete the volume and let the upgrade create a new one:

```bash
kubectl -n your-namespace delete statefulset idx --cascade=foreground
kubectl -n your-namespace delete pvc idx-pg-pv-main
helm upgrade idx ./verana-indexer-chart -n your-namespace -f values.yaml
```

`idx` is the release name and the value of `name`, and `verana_testnet1` is the value of `database.user`. With an external database (`database.enabled: false`), create an empty one there and set `database.db` to its name. Do not upgrade with `--reuse-values`: the v5 templates need values that a v4 release does not have.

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