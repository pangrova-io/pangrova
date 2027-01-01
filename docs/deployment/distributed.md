---
title: "Distributed Deployment"
description: "Distributed cluster setup and deployment qualification requirements"
sidebar_position: 2
---

# Distributed Deployment

This guide describes distributed cluster setup on bare-metal servers or VMs with
object storage. Completing setup does not establish production readiness or validated
HA/recovery. Complete the [Production Checklist](production-checklist.md) with
workload and failure-test evidence before accepting a deployment.

---

## Architecture Overview

Clients connect to a load balancer in front of query-serving Coordinators. Each
Coordinator owns its admitted query executions; Workers execute the scheduled
Native tasks and exchange data over Arrow Flight. All application processes use
MetaServer for internal metadata, membership and durable execution ownership.
Workers read and write the qualified object-storage route. A COMBINED Coordinator
may hold a separate Meta control lease for leader-only DDL when that mode is
configured; this does not make the query-serving Coordinators a primary/standby pair.

**Example topology for evaluation**: 2 query-serving Coordinators, 3 Workers,
3 MetaServer voters and object storage. Choose 3 or 5 MetaServer voters on
independent failure domains for HA acceptance, as documented in the
[MetaServer host guide](meta-server-bare-metal.md). One voter is for isolated
development or explicitly non-HA edge use. Several processes on one host do not
prove machine-level HA. This example is not a qualified minimum production configuration.

---

## Prerequisites

| Component | Requirement |
|-----------|-------------|
| OS | Linux x86_64 (kernel ≥ 5.15, recommended 6.1 LTS) |
| JDK | 17 or later (OpenJDK, Temurin, Corretto all supported) |
| MetaServer | Verified release, durable voter state and configured root route; see [host prerequisites](meta-server-bare-metal.md) |
| Object Storage | S3 / OSS / MinIO with read/write access |
| Network | Coordinator/Worker endpoints on configured ports (normally 8080, 8081, 9090), plus the required MetaServer routes documented in the host guide |
| NTP | Clock drift < 100ms across all nodes |

### Hardware Sizing

| Role | CPU | RAM | Disk | Count |
|------|-----|-----|------|-------|
| Coordinator | 8+ cores | 32–64 GB | 100 GB SSD (OS + logs) | 2–3 |
| Worker | 16–64 cores | 64–256 GB | 500 GB NVMe (spill + cache) | 3+ |
| MetaServer voter | Size against measured load and recovery | See [host guide](meta-server-bare-metal.md) | Independent durable state per voter | 3 or 5 for HA acceptance; 1 non-HA |

---

## Step 1 — Prepare All Nodes

Run on **every** Coordinator and Worker node:

### 1.1 Create Service User

```bash
groupadd -r pangrova
useradd -r -g pangrova -s /sbin/nologin -d /opt/pangrova pangrova
```

### 1.2 Install JDK 17

```bash
# Amazon Corretto example (all platforms)
curl -LO https://corretto.aws/downloads/latest/amazon-corretto-17-x64-linux-jdk.tar.gz
tar -xzf amazon-corretto-17-x64-linux-jdk.tar.gz -C /usr/lib/jvm/
ln -sf /usr/lib/jvm/amazon-corretto-17.* /usr/lib/jvm/java-17

# Verify
/usr/lib/jvm/java-17/bin/java -version
```

### 1.3 OS Tuning

```bash
cat > /etc/sysctl.d/99-pangrova.conf << 'EOF'
vm.swappiness=1
net.core.rmem_max=134217728
net.core.wmem_max=134217728
net.ipv4.tcp_rmem=4096 87380 134217728
net.ipv4.tcp_wmem=4096 65536 134217728
net.core.somaxconn=65535
net.ipv4.tcp_tw_reuse=1
net.core.netdev_max_backlog=250000
EOF
sysctl --system

cat > /etc/security/limits.d/99-pangrova.conf << 'EOF'
pangrova soft nofile 1048576
pangrova hard nofile 1048576
pangrova soft nproc 65536
pangrova hard nproc 65536
EOF
```

### 1.4 Install a Matching Host Distribution or Build from Source {#install-host-distribution}

The release pipeline assembles architecture-qualified host archives named
`pangrova-<tag-version>-<classifier>.tar.gz` for `linux-x86_64`,
`linux-aarch_64`, `osx-x86_64` and `osx-aarch_64`. Use these assets only when
a verified release containing them has actually been published. Choose the same
release and the matching classifier for every node. Check the archive digest
against the release `SHA256SUMS`, then extract it into a clean directory and check
its internal file manifest:

```bash
# Example Linux x86_64 archive; set VERSION to the actual published version.
CLASSIFIER=linux-x86_64
ARCHIVE="pangrova-${VERSION}-${CLASSIFIER}.tar.gz"
grep -F "  ${ARCHIVE}" SHA256SUMS | sha256sum -c -
tar -xzf "$ARCHIVE"
cd "pangrova-${VERSION}-${CLASSIFIER}"
sha256sum -c SHA256SUMS
bin/pangrova-coordinator.sh --help
bin/pangrova-worker.sh --help
```

On macOS use `shasum -a 256 -c` for SHA-256 verification. Install the directory
as `/opt/pangrova` and make its log directory writable (or set
`PANGROVA_LOG_DIR`). The archive contains ordered role classpaths, CLI and
Shuffle executables, launchers, default configuration and a source provenance
record. No Maven repository or source checkout is required for launch.

The Coordinator classpath includes the generation metadata codec for table declarations
and the security codec for revalidating durable authorization scopes.

The pipeline runs complete reusable CI before packaging. macOS archives
reuse the exact tested same-run Native classifier and raw library. Linux builds
each architecture on a matching native runner. The pipeline verifies the runner
architecture before the pinned production Docker build and ABI checks.
Each extracted platform archive
checks the packaged Java entry points. Separate JVMs invoke the Worker Native
loader using the Worker and Standalone classpaths because Standalone starts an
embedded Worker. The Coordinator classpath excludes the Native classifier.
The raw library and classifier resource must be byte-identical. These checks
verify packaging and loading. MetaServer integration and cross-platform deployment
tests remain necessary for the Linux binaries. SHA-256 manifests are
integrity receipts, not signed attestations. Perform the remaining production
gates, including real SQL, object storage, failover and upgrade/rollback, for the
actual candidate. A manual Release workflow dispatch assembles and retains the
verified artifacts without publishing them; only a tag push may publish.

If no compatible release archive is available, use
[Build from Source](../getting-started/quickstart.md#build-from-source) for the
official pinned Iceberg dependency, Native runtime and Maven packages at one source revision.
Keep the source checkout, module `target/` outputs and Maven runtime dependencies
available to the service user. Copying just the JARs or a native library is not
sufficient. For container-based evaluation, see
[Docker Deployment](docker.md#docker--build-image-from-source).

```bash
# Create directories
mkdir -p /var/log/pangrova /mnt/spill/pangrova /etc/pangrova/tls /etc/pangrova/catalog
chown -R pangrova:pangrova /var/log/pangrova /mnt/spill/pangrova /etc/pangrova
```

---

## Step 2 — Deploy MetaServer

Pangrova requires MetaServer as its sole internal metadata authority; do not
create an internal PostgreSQL database or configure a JDBC state store.

Follow [Rust MetaServer on bare metal](meta-server-bare-metal.md) to choose the
voter topology, install the verified release, stage each voter's durable state
and complete the documented probes. Use the
[MetaServer release verification guide](meta-server-release.md) and the
[MetaServer runbook](../operations/meta-server-runbook.md) for the release and
operational gates. Confirm the selected route is reachable from each Coordinator
and Worker. Supply the exact documented application process configuration in
[Coordinator Meta mode](../configuration/coordinator.md#meta-mode) and
[Worker configuration](../configuration/worker.md); do not substitute a JDBC
connection string for those settings.

Service probes and single-host process evidence are not sufficient for full
application migration, machine-level HA or production acceptance.

---

## Step 3 — Configure Object Storage

Choose your storage backend and configure accordingly. For a managed Iceberg
catalog, use the verified Meta catalog owner and `type: meta` with the qualified
warehouse and literal storage route. Follow the
[Meta-managed Iceberg catalog](../getting-started/connectors/iceberg.md#meta-managed-catalog)
and [Catalog management guide](../getting-started/catalogs/catalog-management.md).
Do not include `uri` or `jdbc.*` settings in the managed catalog.

The shipped S3 and MinIO catalog examples below instead select an optional
external JDBC-backed Iceberg catalog. The database in those examples belongs
to that external catalog, not Pangrova's internal metadata. An external
catalog retains its own commit authority and needs independent data-path
qualification; these examples do not establish that qualification.

### Option A: AWS S3

```bash
# /etc/pangrova/pangrova-env.sh (on all nodes)
export AWS_REGION="us-east-1"
export AWS_ACCESS_KEY_ID="AKIAIOSFODNN7EXAMPLE"
export AWS_SECRET_ACCESS_KEY="<your-secret-key>"
```

Only if selecting an external JDBC-backed Iceberg catalog, prepare its example
configuration:

```bash
cp /opt/pangrova/etc/catalog/s3-iceberg.yml /etc/pangrova/catalog/lakehouse.yml
```

Edit `/etc/pangrova/catalog/lakehouse.yml`:

```yaml
# Optional external Iceberg JDBC catalog, not Pangrova's internal metadata.
# Use the same literal storage routing for Coordinator and Native Worker.
# Use secret references only for credentials; set literal warehouse/endpoint/region.
connector: iceberg
properties:
  type: jdbc
  uri: "jdbc:postgresql://postgres:5432/pangrova_iceberg"
  jdbc.user: "${ENV:ICEBERG_JDBC_USER}"
  jdbc.password: "${ENV:ICEBERG_JDBC_PASSWORD}"
  jdbc.schema-version: "V1"
  warehouse: "s3://my-lakehouse-bucket/warehouse"
  native.storage.s3.endpoint: "https://s3.us-east-1.amazonaws.com"
  native.storage.s3.region: "us-east-1"
  native.storage.s3.path-style-access: "false"
  native.storage.s3.tls-enabled: "true"
  native.storage.s3.access-key: "${ENV:AWS_ACCESS_KEY_ID}"
  native.storage.s3.secret-key: "${ENV:AWS_SECRET_ACCESS_KEY}"
  # Optional temporary credential:
  # native.storage.s3.security-token: "${ENV:AWS_SESSION_TOKEN}"
```

Scoped Iceberg S3 requires explicit catalog credentials; an ambient IAM role
does not establish immutable Native storage authority.

### Option B: Alibaba Cloud OSS

A managed Iceberg catalog can open its SDK metadata with an explicit
`type=meta`, a verified Meta catalog authority, a canonical `oss://` warehouse
and the matching `native.storage.oss.*` settings. The SDK rejects a mixed
S3 route, JDBC connection settings or a custom FileIO on this path.
Meta owns the namespace and head pointer. Iceberg owns the metadata files.

This SDK path does not qualify Native Iceberg reads or writes on OSS, or
exact-version Training Dataset artifacts. Native OSS locations are rejected rather than
translated into S3 by the Worker, including metadata and prefetch. Provider
connectivity alone does not establish Native SQL read/write acceptance.

### Option C: MinIO (Self-Hosted)

```bash
# /etc/pangrova/pangrova-env.sh (on all nodes)
export MINIO_ACCESS_KEY="pangrova-user"
export MINIO_SECRET_KEY="<your-secret-key>"
```

Only if selecting an external JDBC-backed Iceberg catalog, prepare its example
configuration:

```bash
cp /opt/pangrova/etc/catalog/minio-iceberg.yml /etc/pangrova/catalog/lakehouse.yml
```

Edit `/etc/pangrova/catalog/lakehouse.yml`:

```yaml
# Optional external Iceberg JDBC catalog, not Pangrova's internal metadata.
# Use the same literal storage routing for Coordinator and Native Worker.
# Use secret references only for credentials; set literal warehouse/endpoint/region.
connector: iceberg
properties:
  type: jdbc
  uri: "jdbc:postgresql://postgres:5432/pangrova_iceberg"
  jdbc.user: "${ENV:ICEBERG_JDBC_USER}"
  jdbc.password: "${ENV:ICEBERG_JDBC_PASSWORD}"
  jdbc.schema-version: "V1"
  warehouse: "s3://pangrova-data/warehouse"
  native.storage.s3.endpoint: "http://minio.internal:9000"
  native.storage.s3.region: "us-east-1"
  native.storage.s3.path-style-access: "true"
  native.storage.s3.tls-enabled: "false"
  native.storage.s3.access-key: "${ENV:MINIO_ACCESS_KEY}"
  native.storage.s3.secret-key: "${ENV:MINIO_SECRET_KEY}"
  # Optional temporary credential:
  # native.storage.s3.security-token: "${ENV:AWS_SESSION_TOKEN}"
```

**Pre-create the MinIO bucket**:

```bash
mc alias set myminio http://minio.internal:9000 admin-key admin-secret
mc mb myminio/pangrova-data
mc admin user add myminio pangrova-user <password>
mc admin policy attach myminio readwrite --user pangrova-user
```

### Verify Storage Access

From any node, test connectivity:

```bash
# AWS S3
aws s3 ls s3://my-lakehouse-bucket/warehouse/ --region us-east-1

# OSS (using ossutil)
ossutil ls oss://my-oss-bucket/warehouse/ --endpoint https://oss-cn-hangzhou.aliyuncs.com

# MinIO
mc ls myminio/pangrova-data/warehouse/
```

---

## Step 4 — Configure Coordinators

On **each Coordinator node**, create the configuration files.

### 4.1 Environment File

```bash
cat > /etc/pangrova/pangrova-env.sh << 'EOF'
#!/usr/bin/env bash
export JAVA_HOME="/usr/lib/jvm/java-17"
export PANGROVA_LOG_DIR="/var/log/pangrova"
export PANGROVA_CONF_DIR="/etc/pangrova"

# Security
export PANGROVA_INTERNAL_AUTH_SECRET="<openssl rand -base64 48>"
export PANGROVA_OAUTH2_ISSUER_URI="https://idp.internal/realms/pangrova"

# Storage (choose one — see Step 3)
export AWS_REGION="us-east-1"
export AWS_ACCESS_KEY_ID="<your-key>"
export AWS_SECRET_ACCESS_KEY="<your-secret>"
EOF

chmod 640 /etc/pangrova/pangrova-env.sh
chown root:pangrova /etc/pangrova/pangrova-env.sh
```

### 4.2 Coordinator Configuration

```bash
cp /opt/pangrova/etc/coordinator.yml /etc/pangrova/coordinator.yml
```

Key settings to customize in `/etc/pangrova/coordinator.yml`:

```yaml
coordinator:
  id: "coordinator-0"           # Unique per node: coordinator-0, coordinator-1
  host: "0.0.0.0"
  port: 8080

  admission:
    state-directory: "/var/lib/pangrova/coordinator-admission" # durable, exclusive to this process

  transport:
    advertised-host: "<routable-coordinator-address>"
    port: 9090

  query:
    timeout: "10m"
    max-concurrent: 200

  internal-auth-secret: "${PANGROVA_INTERNAL_AUTH_SECRET}"   # >= 32 bytes; required in production

  worker:
    heartbeat-timeout: "30s"
    max-retry: 3


metadata:
  cache:
    l1-max-size: 50000
    l1-ttl: "120s"

security:
  enabled: true
  auth:
    type: OAUTH2
    properties:
      issuer-uri: "${PANGROVA_OAUTH2_ISSUER_URI}"

tenant:
  enabled: true

observability:
  enabled: false # Enable with a configured OTLP endpoint and service name
```

The YAML above is only a role-template excerpt. Also provide the complete
`meta.client.*` configuration using the
[Coordinator configuration reference](../configuration/coordinator.md#meta-mode)
and the documented process enrollment for both roles. Use TLS for client and
internal connections. Merge settings into the shipped role templates; neither
`metadata.enabled` nor `metadata.jdbc-*` is a valid Coordinator startup setting.

For SDK clients sharing a single HTTP ingress, enable query peer routing with
`coordinator.query-peer-key: "${PANGROVA_QUERY_PEER_KEY}"` on every query-serving
Coordinator. Use the same random key of at least 32 UTF-8 bytes on those
Coordinators, a different key from the Worker service credential, and a client
authenticator. Make the advertised Coordinator host and actual HTTP port
reachable from peer Coordinators on the private network and synchronize their
clocks. The peer protocol authenticates requests and responses over that network.
If the HTTP listener is configured with port `0`, the membership registry
records the assigned port after binding and before the node starts serving HTTP.


### 4.3 JVM Configuration

```bash
cp /opt/pangrova/etc/jvm-coordinator.config /etc/pangrova/jvm-coordinator.config
```

Adjust heap based on node RAM (see the JVM Sizing Guide in the [Worker configuration reference](../configuration/worker.md)).

### 4.4 Systemd Service

```bash
cat > /etc/systemd/system/pangrova-coordinator.service << 'EOF'
[Unit]
Description=Pangrova Coordinator
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=pangrova
Group=pangrova
Environment="PANGROVA_HOME=/opt/pangrova"
Environment="PANGROVA_CONF_DIR=/etc/pangrova"
Environment="PANGROVA_LOG_DIR=/var/log/pangrova"
ExecStart=/opt/pangrova/bin/pangrova-coordinator.sh --config /etc/pangrova/coordinator.yml
Restart=on-failure
RestartSec=10
LimitNOFILE=1048576
LimitNPROC=65536

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable pangrova-coordinator
```

---

## Step 5 — Configure Workers

On **each Worker node**, create the configuration files.

### 5.1 Environment File

Same as Coordinator (Step 4.1), but on Worker nodes you can skip OAuth2 settings.

### 5.2 Worker Configuration

```bash
cp /opt/pangrova/etc/worker.yml /etc/pangrova/worker.yml
```

Key settings to customize in `/etc/pangrova/worker.yml`. Provision writable spill directories and a positive per-task spill budget for Native writes. Match the Coordinator and Worker shuffle modes, provision their addresses, and preserve each role's exclusive durable admission directory across its restarts. Systemd runs the role in the foreground: use the service manager's shutdown path after an orderly drain rather than a daemon PID-file script.

```yaml
worker:
  host: "0.0.0.0"
  port: 8081
  advertised-host: "<this-node-ip-or-hostname>"     # REQUIRED: must be reachable
  id: "worker-0"                                     # Unique per node

  coordinator-url: "http://coordinator-lb.internal:8080"   # Reports and result delivery; Meta owns membership
  heartbeat-interval: "10s"

  transport:
    port: 9090

  memory:
    budget-bytes: 17179869184        # 16 GB (adjust per node RAM)
    node-bytes: 109951162777         # 85% of total node RAM

  threads:
    query: 32                        # = physical CPU cores
    io: 16                           # = half of query threads

  admission:
    state-directory: "/var/lib/pangrova/worker-admission" # durable, exclusive to this Worker

  shuffle:
    mode: NATIVE
    service:
      spill-directory: "/mnt/spill/pangrova/shuffle"

  spill:
    directory: "/mnt/spill/pangrova"

  internal-auth-secret: "${PANGROVA_INTERNAL_AUTH_SECRET}"

  native:
    cache:
      enabled: false # Enable only with measured RAM/SSD budgets
      memory-bytes: 34359738368      # 32 GB
      ssd-path: "/mnt/nvme0/velox-cache"
      ssd-bytes: 214748364800        # 200 GB

  registration:
    max-attempts: 20
    initial-backoff: "1s"
    max-backoff: "60s"

security:
  enabled: true

observability:
  enabled: false # Set service-name and otlp-endpoint together when enabling
```

The Worker excerpt also requires the complete MetaServer client route and its
own process identity in the [Worker configuration reference](../configuration/worker.md).
Use the shipped Worker template and documented enrollment, not an internal
JDBC connection or Coordinator-only registration path.

### 5.3 JVM Configuration

```bash
cp /opt/pangrova/etc/jvm-worker.config /etc/pangrova/jvm-worker.config
```

### 5.4 Systemd Service

```bash
cat > /etc/systemd/system/pangrova-worker.service << 'EOF'
[Unit]
Description=Pangrova Worker
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=pangrova
Group=pangrova
Environment="PANGROVA_HOME=/opt/pangrova"
Environment="PANGROVA_CONF_DIR=/etc/pangrova"
Environment="PANGROVA_LOG_DIR=/var/log/pangrova"
ExecStart=/opt/pangrova/bin/pangrova-worker.sh --config /etc/pangrova/worker.yml
Restart=on-failure
RestartSec=10
LimitNOFILE=1048576
LimitNPROC=65536

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable pangrova-worker
```

---

## Step 6 — Start the Cluster

**Order matters**: complete the MetaServer deployment and probes first, then
start the configured Coordinators, then the Workers.

### 6.1 Start Coordinators

On each configured Coordinator host:

```bash
systemctl start pangrova-coordinator
systemctl status pangrova-coordinator
```

### 6.2 Verify Coordinator Availability and Control Ownership

Use the [documented Meta enrollment and readiness checks](../configuration/coordinator.md#meta-enrollment-and-readiness)
for each process, and check its HTTP liveness (`GET /v1/health/live`). Readiness
also depends on enrolled Workers and a usable catalog, which are verified below.
Do not wait for a fixed primary/standby role or for a historical leader log:
each query-serving Coordinator can own admitted query executions. If a COMBINED
Coordinator is configured for leader-only DDL, verify its current control holder
and epoch with MetaServer using the
[Coordinator HA reference](../configuration/coordinator.md#coordinatorha).
A dedicated QUERY role has no separate control election.

### 6.3 Start Workers

```bash
# On all worker nodes (can start in parallel):
systemctl start pangrova-worker
```

Install the packaged Worker role directory as a unit. Its `classpath.list` selects the Jakarta REST API used by Jersey. If startup fails with `NoClassDefFoundError: jakarta/ws/rs/core/Configurable`, check the installed Worker role inventory and redeploy the matching distribution.

### 6.4 Verify Cluster Health

Use the authenticated Coordinator Worker API (`GET /api/workers`) and confirm the intended registered Workers report `ACTIVE`. Confirm each intended advertised data endpoint is reachable in the qualified deployment network.

---

## Step 7 — Validate End-to-End

### 7.1 Run a Test Query

Use an authenticated CLI or other supported client. Register a dedicated, qualified warehouse catalog first; see the [Catalog management guide](../getting-started/catalogs/catalog-management.md). A catalog YAML example alone is not a registration. For a shared-local development fixture, every node must see the same mounted path. For external object storage, verify the specific provider, table format and read/write path.

After registering the isolated validation catalog `lakehouse`:

```sql
SELECT 1 + 1 AS result;
SHOW CATALOGS;
CREATE SCHEMA lakehouse.acceptance;
CREATE TABLE lakehouse.acceptance.hello (id BIGINT, name VARCHAR);
INSERT INTO lakehouse.acceptance.hello VALUES (1, 'Pangrova');
SELECT id, name FROM lakehouse.acceptance.hello;
```

The final query must finish with exactly one row: `1, Pangrova`. Check completed query status and the actual result, not only the HTTP submission response. Once Workers and the catalog are ready, verify the Coordinator readiness endpoint.

### 7.2 Verify Object Storage Writes

Before cleanup, record the committed table snapshot/manifest, actual object paths and the matching read result. Verify that the mutation is durable across a fresh authenticated query and that the chosen backend owns the referenced objects. Do not infer correctness from a guessed directory listing or from successful table creation alone.

Drop only the isolated acceptance table and schema after preserving the evidence.

---

## Step 8 — Load Balancer Setup

Place a load balancer in front of Coordinator nodes for client access.

### HAProxy Configuration Example

```
frontend pangrova_frontend
    bind *:443 ssl crt /etc/haproxy/certs/pangrova.pem
    default_backend pangrova_coordinators

backend pangrova_coordinators
    option httpchk GET /v1/health
    http-check expect status 200
    balance roundrobin
    server coordinator-0 10.0.1.10:8080 check inter 5s fall 3 rise 2
    server coordinator-1 10.0.1.11:8080 check inter 5s fall 3 rise 2
```

### AWS ALB / Alibaba Cloud SLB

- Target group: Coordinator nodes on port 8080
- Health check path: `/v1/health`
- Health check interval: 10s
- Unhealthy threshold: 3
- Healthy threshold: 2

---

## Step 9 — Operations

### Start/Stop Commands

```bash
# Unified commands
/opt/pangrova/bin/pangrova.sh start coordinator
/opt/pangrova/bin/pangrova.sh start worker
/opt/pangrova/bin/pangrova.sh stop all
/opt/pangrova/bin/pangrova.sh status

# Individual node health check
/opt/pangrova/bin/pangrova-health-check.sh <host>:<port>
```

### Rolling Upgrade

The repository includes a rolling-upgrade helper for process lifecycle, library backup and readiness checks. Treat it as a limited operational mechanism, not a verified production recovery or version compatibility guarantee. Qualify the intended version pair, persistent metadata, execution drain, and rollback on an isolated copy of the deployment before use. Preserve durable identities and committed data; confirm completed SQL reads and writes against the same durable state after the upgrade.

### Add a New Worker

1. Install Pangrova on the new node (Step 1).
2. Prepare its Worker configuration with the documented
   [Worker Meta identity and enrollment](../configuration/worker.md).
   Do not copy another process's private identity or durable admission directory.
3. Set its unique `worker.id` and reachable `worker.advertised-host`.
4. Start the Worker and confirm its Meta membership and reachable endpoints.

### Remove a Worker

```bash
# Drain queries from the worker (graceful shutdown waits for in-flight queries)
systemctl stop pangrova-worker
# Verify the actual Worker membership and lease lifecycle in MetaServer.
```

---

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| Worker fails to register | MetaServer route or enrollment unavailable | Follow the Worker configuration and MetaServer runbook; check actual membership |
| `S3Exception: Access Denied` | Bad credentials or missing permissions | Verify IAM policy and credentials |
| `ConnectException: Connection refused` | Coordinator not running or wrong port | Check systemd status and port |
| MetaServer unavailable or no quorum | Meta route, voter availability or durable state issue | Follow the [MetaServer runbook](../operations/meta-server-runbook.md); verify the intended quorum and route |
| `Worker marked DEAD` | Network partition, stalled process or expired Meta lease | Check process telemetry and current Meta membership; retain the qualified recovery requirements |
| `OutOfMemoryError: Direct buffer` | Arrow off-heap exhausted | Increase `-XX:MaxDirectMemorySize` in jvm-worker.config |
| `OSS: SignatureDoesNotMatch` | Wrong region or endpoint mismatch | Verify endpoint matches bucket region |
| `MinIO: NoSuchBucket` | Bucket not pre-created | Run `mc mb` to create the bucket |
| Slow queries on S3/OSS | Too few I/O threads | Increase `worker.threads.io` |

---

## Configuration File Reference

| File | Location | Purpose |
|------|----------|---------|
| `pangrova-env.sh` | `/etc/pangrova/` | Environment variables (secrets, paths, storage credentials) |
| `coordinator.yml` | `/etc/pangrova/` | Coordinator behavior, HA, query, metadata |
| `worker.yml` | `/etc/pangrova/` | Worker behavior, memory, shuffle, native engine |
| `jvm-coordinator.config` | `/etc/pangrova/` | Coordinator JVM heap, GC, flags |
| `jvm-worker.config` | `/etc/pangrova/` | Worker JVM heap, GC, flags |
| `logback.xml` | `/etc/pangrova/` | Logging configuration |
| `catalog/<name>.yml` | `/etc/pangrova/catalog/` | Per-catalog storage configuration |

See the [Configuration Reference](../configuration/reference.md) for the complete configuration parameter reference.

---

## Security Hardening (Production)

For production deployments, also complete:

1. **Enable authentication** — Set `security.enabled: true` and `security.auth.type: OAUTH2` (or `LDAP`) on Coordinators; TLS termination is handled by the load balancer in front of the cluster
2. **Enable internal auth** — Set `worker.internal-auth-secret` (or `PANGROVA_INTERNAL_AUTH_SECRET`) identically on all nodes
3. **Firewall rules** — Block all ports except 8080 (clients), 8081 (internal), 9090 (shuffle)
4. **Secrets manager** — Never store credentials in plaintext config files

See the [Production Checklist](production-checklist.md) for the full pre-go-live validation checklist.
