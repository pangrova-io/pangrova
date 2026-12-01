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

![Deployment topology: load balancer, leader and follower Coordinators, PostgreSQL leases, Workers, and object storage](../../website/static/img/diagrams/distributed-topology.svg)

**Example topology for evaluation**: 2 Coordinators + 3 Workers + PostgreSQL + object storage. A single database remains an availability dependency; this is not a qualified minimum production configuration.

---

## Prerequisites

| Component | Requirement |
|-----------|-------------|
| OS | Linux x86_64 (kernel ≥ 5.15, recommended 6.1 LTS) |
| JDK | 17 or later (OpenJDK, Temurin, Corretto all supported) |
| PostgreSQL | ≥ 14 (for HA state store + metadata) |
| Object Storage | S3 / OSS / MinIO with read/write access |
| Network | All nodes can reach each other on ports 8080, 8081, 9090 |
| NTP | Clock drift < 100ms across all nodes |

### Hardware Sizing

| Role | CPU | RAM | Disk | Count |
|------|-----|-----|------|-------|
| Coordinator | 8+ cores | 32–64 GB | 100 GB SSD (OS + logs) | 2–3 |
| Worker | 16–64 cores | 64–256 GB | 500 GB NVMe (spill + cache) | 3+ |
| PostgreSQL | 4+ cores | 16 GB | 200 GB SSD | 1 (HA pair recommended) |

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

The pipeline still runs complete reusable CI before packaging. macOS archives
reuse the exact tested same-run Native classifier and raw library. Linux retains
the pinned self-contained production Docker build and ABI checks rather than
substituting the dev-release Native binary. Each extracted platform archive
checks the packaged Java entry points and invokes the real Worker Native loader;
the raw library and classifier resource must be byte-identical. This is
packaging and load evidence, not full database or cross-platform deployment
qualification of those separately built Linux binaries. SHA-256 manifests are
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

## Step 2 — Set Up PostgreSQL

Pangrova requires PostgreSQL for HA leader election and metadata storage.

### 2.1 Create Databases

```sql
-- Connect as superuser
CREATE DATABASE pangrova_meta;

CREATE USER pangrova WITH PASSWORD '<strong-password>';
GRANT CONNECT ON DATABASE pangrova_meta TO pangrova;
GRANT CREATE ON DATABASE pangrova_meta TO pangrova;
```

### 2.2 Verify Connectivity

From each Coordinator node:

```bash
psql "postgresql://pangrova:<password>@<postgres-host>:5432/pangrova_meta" -c "SELECT 1;"
```

---

## Step 3 — Configure Object Storage

Choose your storage backend and configure accordingly.

### Option A: AWS S3

```bash
# /etc/pangrova/pangrova-env.sh (on all nodes)
export AWS_REGION="us-east-1"
export AWS_ACCESS_KEY_ID="AKIAIOSFODNN7EXAMPLE"
export AWS_SECRET_ACCESS_KEY="<your-secret-key>"
```

Create the catalog config:

```bash
cp /opt/pangrova/etc/catalog/s3-iceberg.yml /etc/pangrova/catalog/lakehouse.yml
```

Edit `/etc/pangrova/catalog/lakehouse.yml`:

```yaml
# Scoped Iceberg S3 uses one explicit JDBC metadata catalog and the exact
# same literal storage routing for Coordinator and Native Worker.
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

The OSS provider is separate from Native Iceberg table storage. This scoped
Iceberg deployment does not qualify OSS-backed reads/writes or exact-version
Training Dataset artifacts. Native OSS locations are rejected rather than
translated into S3 by the Worker, including metadata and prefetch. Provider
connectivity alone does not establish Native SQL read/write acceptance.

### Option C: MinIO (Self-Hosted)

```bash
# /etc/pangrova/pangrova-env.sh (on all nodes)
export MINIO_ACCESS_KEY="pangrova-user"
export MINIO_SECRET_KEY="<your-secret-key>"
```

Create the catalog config:

```bash
cp /opt/pangrova/etc/catalog/minio-iceberg.yml /etc/pangrova/catalog/lakehouse.yml
```

Edit `/etc/pangrova/catalog/lakehouse.yml`:

```yaml
# Scoped Iceberg S3 uses one explicit JDBC metadata catalog and the exact
# same literal storage routing for Coordinator and Native Worker.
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

# Database
export PANGROVA_DB_HOST="postgres.internal"
export PANGROVA_DB_PORT="5432"
export PANGROVA_DB_USERNAME="pangrova"
export PANGROVA_DB_PASSWORD="<inject-from-secrets-manager>"

# Security
export PANGROVA_INTERNAL_AUTH_SECRET="<openssl rand -base64 48>"
# export PANGROVA_OAUTH2_ISSUER_URI="https://idp.internal/realms/pangrova"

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

  ha:
    enabled: true   # declared in options; the current bootstrap always uses the metadata JDBC lease

  query:
    timeout: "10m"
    max-concurrent: 200

  internal-auth-secret: "${PANGROVA_INTERNAL_AUTH_SECRET}"   # >= 32 bytes; required in production

  worker:
    heartbeat-timeout: "30s"
    max-retry: 3


metadata:
  enabled: true
  jdbc-url: "jdbc:postgresql://${PANGROVA_DB_HOST}:${PANGROVA_DB_PORT:-5432}/pangrova_meta"

security:
  enabled: false    # Set to true and configure auth.type for production

observability:
  enabled: true
```

> The bundled template supplies `metadata.jdbc-username` and
> `metadata.jdbc-password` from `PANGROVA_DB_USERNAME` / `PANGROVA_DB_PASSWORD`;
> configure both (or an equivalent credential provider) before startup.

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
After=network-online.target postgresql.service
Wants=network-online.target

[Service]
Type=simple
User=pangrova
Group=pangrova
Environment="PANGROVA_HOME=/opt/pangrova"
Environment="PANGROVA_CONF_DIR=/etc/pangrova"
Environment="PANGROVA_LOG_DIR=/var/log/pangrova"
ExecStart=/opt/pangrova/bin/pangrova-coordinator.sh --config /etc/pangrova/coordinator.yml
ExecStop=/opt/pangrova/bin/pangrova-stop.sh --coordinator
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

Key settings to customize in `/etc/pangrova/worker.yml`:

```yaml
worker:
  host: "0.0.0.0"
  port: 8081
  advertised-host: "<this-node-ip-or-hostname>"     # REQUIRED: must be reachable
  id: "worker-0"                                     # Unique per node

  coordinator-url: "http://coordinator-lb.internal:8080"   # LB or primary coordinator
  heartbeat-interval: "10s"

  transport:
    port: 9090

  memory:
    budget-bytes: 17179869184        # 16 GB (adjust per node RAM)
    node-bytes: 109951162777         # 85% of total node RAM

  threads:
    query: 32                        # = physical CPU cores
    io: 16                           # = half of query threads

  shuffle:

  spill:
    directory: "/mnt/spill/pangrova"

  internal-auth-secret: "${PANGROVA_INTERNAL_AUTH_SECRET}"

  native:
    cache:
      enabled: true
      memory-bytes: 34359738368      # 32 GB
      ssd-path: "/mnt/nvme0/velox-cache"
      ssd-bytes: 214748364800        # 200 GB

  registration:
    max-attempts: 20
    initial-backoff: "1s"
    max-backoff: "60s"

security:
  enabled: false    # Match coordinator setting

observability:
  enabled: true
  service-name: "pangrova-worker"
```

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
ExecStop=/opt/pangrova/bin/pangrova-stop.sh --worker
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

**Order matters**: Coordinators first, then Workers.

### 6.1 Start Coordinators

```bash
# On coordinator-0 (first):
systemctl start pangrova-coordinator
journalctl -u pangrova-coordinator -f | grep -m1 "event=ha_started"
# Wait for: "event=ha_started coordinatorId=coordinator-0 role=LEADER"

# On coordinator-1 (second):
systemctl start pangrova-coordinator
journalctl -u pangrova-coordinator -f | grep -m1 "event=ha_started"
# Wait for: "event=ha_started coordinatorId=coordinator-1 role=STANDBY"
```

### 6.2 Verify Leader Election

There is no cluster-status REST API yet (`bin/pangrova-cluster-status.sh` prints a
notice and exits non-zero until `GET /v1/cluster/status` is implemented). Verify
leadership from the HA lease table and per-node health instead:

```bash
/opt/pangrova/bin/pangrova-health-check.sh coordinator-0:8080
# Output: healthy

# Exactly one coordinator must hold the unexpired lease
psql -h "${PANGROVA_DB_HOST}" -p 5432 -U pangrova -d pangrova_meta -At \
  -c "SELECT holder_id FROM distributed_lease WHERE expires_at >= CURRENT_TIMESTAMP;"

# The standby reports healthy (its /v1/health readiness depends on workers and
# catalogs, so run this after Step 6.3)
curl -s http://coordinator-1:8080/v1/health | python3 -m json.tool
```

### 6.3 Start Workers

```bash
# On all worker nodes (can start in parallel):
systemctl start pangrova-worker
```

Install the packaged Worker role directory as a unit. Its `classpath.list` selects the Jakarta REST API used by Jersey. If startup fails with `NoClassDefFoundError: jakarta/ws/rs/core/Configurable`, check the installed Worker role inventory and redeploy the matching distribution.

### 6.4 Verify Cluster Health

```bash
# pangrova-cluster-status.sh requires the not-yet-implemented GET /v1/cluster/status;
# use the coordinator's worker API and health checks instead

curl -s http://coordinator-0:8080/api/workers | python3 -m json.tool
# Expected: every entry shows "healthState": "ACTIVE", e.g.
#   {"workerId": "worker-0", "host": "worker-0", "healthState": "ACTIVE", ...}

/opt/pangrova/bin/pangrova-health-check.sh coordinator-0:8080
# Output: healthy
```

---

## Step 7 — Validate End-to-End

### 7.1 Run a Test Query

```bash
/opt/pangrova/bin/pangrova-cli.sh --host coordinator-0 --port 8080
```

```sql
-- Basic connectivity test
SELECT 1 + 1 AS result;

-- List available catalogs
SHOW CATALOGS;

-- Create a test table on object storage
CREATE SCHEMA lakehouse.test;
CREATE TABLE lakehouse.test.hello (id BIGINT, name VARCHAR);
INSERT INTO lakehouse.test.hello VALUES (1, 'Pangrova');
SELECT * FROM lakehouse.test.hello;

-- Cleanup
DROP TABLE lakehouse.test.hello;
DROP SCHEMA lakehouse.test;
```

### 7.2 Verify Object Storage Writes

```bash
# Check that files were created in the object store
# AWS S3:
aws s3 ls s3://my-lakehouse-bucket/warehouse/test/hello/ --recursive

# MinIO:
mc ls myminio/pangrova-data/warehouse/test/hello/
```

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

# Cluster status
/opt/pangrova/bin/pangrova-cluster-status.sh --coordinator-url http://coordinator-0:8080
```

### Rolling Upgrade

```bash
/opt/pangrova/bin/pangrova-rolling-upgrade.sh \
  --new-version-dir /opt/pangrova-1.1.0 \
  --workers worker-0:8081,worker-1:8081,worker-2:8081 \
  --coordinators coordinator-0:8080,coordinator-1:8080 \
  --coordinator-url http://coordinator-0:8080
```

### Add a New Worker

1. Install Pangrova on the new node (Step 1)
2. Copy Worker config from an existing Worker
3. Change `worker.id` and `worker.advertised-host`
4. Start the Worker — it auto-registers with the Coordinator

### Remove a Worker

```bash
# Drain queries from the worker (graceful shutdown waits for in-flight queries)
systemctl stop pangrova-worker
# Worker is automatically removed from the cluster after heartbeat-timeout
```

---

## Troubleshooting

| Symptom | Cause | Fix |
|---------|-------|-----|
| Worker fails to register | Wrong `coordinator-url` | Verify URL and network connectivity |
| `S3Exception: Access Denied` | Bad credentials or missing permissions | Verify IAM policy and credentials |
| `ConnectException: Connection refused` | Coordinator not running or wrong port | Check systemd status and port |
| `No Leader elected` | DB unreachable from both coordinators | Verify PostgreSQL connectivity |
| `Worker marked DEAD` | Network partition or GC pause > heartbeat-timeout | Check GC logs, increase timeout if needed |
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
