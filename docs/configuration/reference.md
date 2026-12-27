---
title: "Configuration Key Reference"
description: "Condensed reference of all verified configuration keys, system properties, and environment variables"
---

# Configuration Key Reference

Role and shared options are declared in `org.pangrova.config.constants`. Domain-specific options such as OTLP sampling are validated by their owners. Boolean configuration options accept `true` and `false` case-insensitively. An invalid value fails with the option name.

## YAML Keys — Coordinator (`coordinator.yml`)

| Key | Default | Description |
|-----|---------|-------------|
| `coordinator.id` | `"coordinator-1"` | Unique coordinator identifier |
| `coordinator.host` | `"0.0.0.0"` | HTTP bind address |
| `coordinator.port` | `8080` | HTTP listen port |
| `coordinator.role` | `"COMBINED"` | `QUERY` / `MAINTENANCE` / `COMBINED` |
| `coordinator.ha.enabled` | `false` | Declared in `CoordinatorOptions`; not read by the current bootstrap |
| `coordinator.ha.ddl-leader-routing` | `false` | Route DDL only to the leader |
| `coordinator.query.timeout` | `"5m"` | Query execution timeout |
| `coordinator.query.placement-provider` | `load-balanced` | Installed worker placement strategy ID |
| `coordinator.query.max-concurrent` | `100` | Max concurrent queries |
| `coordinator.task.spill.max-bytes` | `8589934592` | Per-task spill ceiling. The shipped `coordinator.yml` sets this to zero. Native physical writes require a positive value and a Worker-local spill directory. |
| `coordinator.shuffle.mode` | `NATIVE` | `REMOTE` uses the external shuffle service |
| `coordinator.shuffle.endpoints` | `""` | Comma-separated `host:port`; required for `REMOTE` |
| `coordinator.worker.heartbeat-timeout` | `"30s"` | Worker liveness timeout |
| `coordinator.worker.max-retry` | `3` | Task dispatch retries per worker |
| `metadata.enabled` | `true` | Enable the metadata module |
| `metadata.jdbc-url` | — | Metadata catalog JDBC store |
| `metadata.cache.l1-max-size` | `10000` | L1 metadata cache entries |
| `metadata.cache.l1-ttl` | `"60s"` | L1 metadata cache TTL |
| `meta.client.*` | — | Coordinator Meta hard membership, authoritative Worker discovery and dedicated AuthenticationIssuer/QueryJournalProvider TLS material; see [Coordinator Meta mode](coordinator.md#meta-mode) |
| `meta.client.coordinator.enrollment-ready-directory` | — | Required directory for the [Coordinator enrollment signal](coordinator.md#meta-mode) in Meta mode |
| `meta.query-journal-provider.storage.*` | — | Exact versioned QueryJournalProvider object route for immutable accepted query journal events in Meta mode; see [Coordinator Meta mode](coordinator.md#meta-mode) |
| `meta.catalog-config-provider.storage.*` | — | Exact versioned catalog config provider route for verified Meta baseline descriptors; see [Coordinator Meta mode](coordinator.md#meta-mode) |
| `meta.source-frame-provider.storage.*` | — | Exact versioned source frame provider route for original SourceAuthority task selection; see [Coordinator Meta mode](coordinator.md#meta-mode) |

## YAML Keys — Worker (`worker.yml`)

| Key | Default | Description |
|-----|---------|-------------|
| `worker.host` | `"0.0.0.0"` | HTTP bind address |
| `worker.port` | `8081` | HTTP listen port |
| `worker.advertised-host` | — | Hostname advertised to the coordinator |
| `worker.id` | `"worker-1"` | Unique worker identifier |
| `worker.coordinator-url` | — | Coordinator URL to register with |
| `meta.client.*` | — | Typed mTLS MetaServer connection and exact initial route; see [Worker Meta hard membership](worker.md#meta-hard-membership) |
| `worker.heartbeat-interval` | `"10s"` | Heartbeat interval |
| `worker.transport.port` | `0` | Arrow Flight port (`0` = auto-assign) |
| `worker.transport.tls.enabled` | `false` | Require mutual TLS for Native data transport; required in distributed production |
| `worker.transport.tls.certificate-chain-path` | `""` | Worker PEM certificate chain |
| `worker.transport.tls.private-key-path` | `""` | Worker PEM private key |
| `worker.transport.tls.root-ca-path` | `""` | Peer-verification PEM root CA |
| `worker.transport.tls.identity` | `""` | Advertised certificate DNS identity |
| `worker.copy.task-tls-port` | `0` | Dedicated mTLS COPY task-control port; `0` disables it, and a fixed port enables it for distributed deployment |
| `worker.task.result-retention-seconds` | `300` | Terminal task retention; earlier result authority expiry or resource drain still applies |
| `worker.memory.budget-bytes` | 512 MB | Native engine memory budget |
| `worker.memory.system-reserved-bytes` | 64 MB | System overhead reserve |
| `worker.memory.node-bytes` | 1 GB | Node memory pool capacity |
| `worker.memory.pressure-threshold-{low,medium,high,critical}` | 50 / 70 / 85 / 95 | Memory pressure levels (%) |
| `worker.threads.query` / `io` / `scheduler` | 4 / 2 / 1 | Thread pool sizes |
| `worker.spill.directory` | `data/worker-spill` | Spill directory; empty disables spill |
| `worker.shuffle.mode` | `NATIVE` | `NATIVE` or `REMOTE`; must match the Coordinator |
| `worker.native.path` | — | Declared, not applied by current packaged loader |
| `worker.native.workdir` | — | Declared; JVM temporary directory used |
| `worker.native.delete-after-load` | `true` | Declared; deletion scheduled on JVM exit |
| `worker.native.cache.enabled` | `false` | Enable Velox async data cache |
| `worker.native.cache.memory-bytes` | 8 GB | Target within the shared Velox allocator |
| `worker.native.cache.ssd-path` | `""` | SSD cache directory |
| `worker.native.cache.ssd-bytes` | 0 | Disabled at zero. Positive capacity requires a dedicated absolute directory and whole 64 MiB regions per shard |
| `worker.native.cache.ssd-shards` | `8` | SSD cache shards |
| `worker.native.cache.checkpoint-interval-bytes` | 1 GB | SSD cache index checkpoint interval |
| `worker.registration.max-attempts` | `5` | Registration attempts |
| `worker.registration.initial-backoff` / `max-backoff` | `"1s"` / `"30s"` | Registration retry backoff |
| `worker.cdc.enabled` | `true` | Enable CDC processing |
| `worker.cdc.kafka.bootstrap-servers` | — | Kafka bootstrap servers for Worker-JVM CDC ingestion; absent leaves the JVM CDC backend unconfigured |
| `worker.cdc.kafka.properties.*` | — | Additional Kafka consumer properties; topic/group/auto-commit remain Worker-pinned |
| `worker.internal-auth-secret` | — | Shared `X-Internal-Auth` secret |
| `worker.ai.authorization.*` | fail closed | AI model/capability/permission allowlists and invocation ceilings; see [Worker configuration](worker.md#workerai) |
| `worker.ai.models.<id>.*` | — | Exact versioned provider/model descriptor; no implicit model or credential fallback |
| `worker.file.*` | — | Shared governed FILE storage (`s3`, `local`, or `oss`), external capability secret and independent Stage transfer policy |
| `worker.ai.file.*` | — | AI FILE function input limits and HTTPS-import policy; no storage provider selection |

## Feature Flags (shared)

| Key | Default | Description |
|-----|---------|-------------|
| `governance.enabled` | `true` | Governance module |
| `resilience.enabled` | `true` | Resilience module |
| `streaming.enabled` | `true` | Streaming module |
| `tenant.enabled` | `false` | Multi-tenant module; requires authenticated security (not NOOP) |
| `embedding.enabled` | `false` | SQL embedding model catalog backed by durable metadata |
| `indexing.enabled` | `false` | Indexing module |
| `operations.enabled` | `true` | Operations module |
| `observability.enabled` | `true` | Observability module |
| `security.enabled` | `false` | Security module (requires `security.auth.type`) |
| `security.auth.type` | — | `OAUTH2` / `LDAP` / `NOOP` (dev) |

## JVM System Properties

Coordinator:

| Property | Default | Description |
|----------|---------|-------------|
| `pangrova.coordination.lease.backend` | `jdbc` | Lease backend: `jdbc` / `zookeeper` |
| `pangrova.coordination.lease.zookeeper.connectString` | — | ZK ensemble (zookeeper backend) |
| `pangrova.coordination.lease.zookeeper.basePath` | `/pangrova/leases` | ZK lease parent znode |
| `pangrova.http.max-requests-per-minute` | `100` | HTTP request rate limit |
| `pangrova.index.basePath` | — | Legacy process-level fallback for `indexing.base-path`; prefer YAML/`PANGROVA_INDEX_BASE_PATH` |

`indexing.base-path` is required when `indexing.enabled=true`; see
[Coordinator configuration](coordinator.md#feature-flags).

## External Shuffle Service

`bin/pangrova-shuffle.sh` reads a separate strict YAML file (default
`$PANGROVA_CONF_DIR/shuffle.yml`) with `server`, `database`, `object-storage`, `security`,
and optional `limits` sections. It does not merge `coordinator.yml` or `worker.yml` and does
not accept the `PANGROVA_*` dot-path overrides. Unknown keys fail startup. See
[External Shuffle Service](shuffle-service.md) for every key, default, and validation rule.

## Environment Variables

Launch scripts (`bin/`):

| Variable | Description |
|----------|-------------|
| `PANGROVA_HOME` | Installation root |
| `PANGROVA_CONF_DIR` | Config directory (default: `$PANGROVA_HOME/etc`) |
| `PANGROVA_LOG_DIR` | Log directory |
| `PANGROVA_JAVA_OPTS` | Replaces configured JVM options; Coordinator/Worker launchers still append required module-access and logging properties |
| `PANGROVA_ROLE` | Logback log role and filename override; it does not select the process role |
| `PANGROVA_COORDINATOR_URL` | Coordinator URL for worker scripts |

Config overrides: `PANGROVA_*` variables map to dot-separated keys
(e.g. `PANGROVA_COORDINATOR_PORT=9090` → `coordinator.port`). Hyphenated keys
require explicit YAML environment placeholders. See
[Configuration model](index.md) for the full mapping rules and priority order.

**See Also:** [Configuration model](index.md), [Coordinator](coordinator.md),
[Worker](worker.md), [Connector](connectors.md)
