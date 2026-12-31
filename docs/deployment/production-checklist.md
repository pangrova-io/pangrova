---
title: "Production Checklist"
description: "Infrastructure, security, storage, observability, and acceptance checks before production"
sidebar_position: 3
---

# Pangrova Production Deployment Checklist

Work through each section in order. Check off each item before proceeding to the next section. A failed item blocks go-live until resolved.

---

## Phase 1 — Infrastructure Preparation

### 1.1 OS and Kernel

- [ ] Linux kernel ≥ 5.15 on all nodes (recommended: 6.1 LTS)
- [ ] Swap disabled or set to absolute minimum (`vm.swappiness=1`)
  ```bash
  sysctl -w vm.swappiness=1
  echo "vm.swappiness=1" >> /etc/sysctl.d/99-pangrova.conf
  ```
- [ ] Open file descriptor limit set to ≥ 1,048,576
  ```bash
  ulimit -n 1048576
  # Persist in /etc/security/limits.d/99-pangrova.conf:
  # pangrova soft nofile 1048576
  # pangrova hard nofile 1048576
  ```
- [ ] Max user processes set to ≥ 65,536
  ```bash
  ulimit -u 65536
  ```
- [ ] Network buffers tuned for high-throughput shuffle:
  ```bash
  sysctl -w net.core.rmem_max=134217728
  sysctl -w net.core.wmem_max=134217728
  sysctl -w net.ipv4.tcp_rmem="4096 87380 134217728"
  sysctl -w net.ipv4.tcp_wmem="4096 65536 134217728"
  sysctl -w net.core.somaxconn=65535
  sysctl -w net.ipv4.tcp_tw_reuse=1
  ```
- [ ] Coordinator nodes: TCP keepalive tuned to detect dead workers fast:
  ```bash
  sysctl -w net.ipv4.tcp_keepalive_time=60
  sysctl -w net.ipv4.tcp_keepalive_intvl=10
  sysctl -w net.ipv4.tcp_keepalive_probes=6
  ```
- [ ] NTP / Chrony configured; clock discipline verified across all nodes; REMOTE shuffle requires its stricter documented clock budget
  ```bash
  chronyc tracking | grep "System time"
  ```
- [ ] `pangrova` OS user and group created with no login shell
  ```bash
  groupadd -r pangrova && useradd -r -g pangrova -s /sbin/nologin pangrova
  ```

### 1.2 Storage Mounts

- [ ] Spill directory mounted on a dedicated fast disk (NVMe preferred), separate from root and data partitions
  - Mount point: `/mnt/spill` with ≥ 200 GB free
  - `noatime` mount option enabled
- [ ] Velox SSD cache directory mounted on NVMe
  - Mount point: `/mnt/nvme0/velox-cache` with ≥ 250 GB free
  - Filesystem: `ext4` or `xfs`; `noatime`, `nodiratime`
- [ ] Log directory created and owned by `pangrova`
  ```bash
  mkdir -p /var/log/pangrova
  chown pangrova:pangrova /var/log/pangrova
  ```
- [ ] Verify no shared mounts between Coordinator and Worker data paths

### 1.3 JDK

- [ ] JDK 17 installed on all nodes (the qualified baseline; the launcher requires >= 17)
  ```bash
  java -version   # must show 17.x.x
  ```
- [ ] `JAVA_HOME` set correctly in `/etc/pangrova/pangrova-env.sh`
- [ ] JDK verified with a simple sanity test:
  ```bash
  $JAVA_HOME/bin/java -version && echo OK
  ```

---

## Phase 2 — MetaServer (Internal State and Metadata)

- [ ] Exact approved MetaServer release installed; all voters use the verified
      same-source artifacts and distinct durable state directories. Follow the
      [bare-metal deployment and acceptance guide](meta-server-bare-metal.md) or
      the selected equivalent packaging guide.
- [ ] Three or five voters in independent failure domains for production HA;
      current quorum, applied state, persistence and restart/recovery verified.
      A one-voter installation or multiple voters on one host are not machine-level
      HA evidence.
- [ ] Every Coordinator and Worker can reach its documented MetaServer route and
      uses the required enrolled identity and readiness configuration. Follow
      [Coordinator](../configuration/coordinator.md) and
      [Worker](../configuration/worker.md) settings. No internal JDBC connection
      or PostgreSQL state-store initialization is required.
- [ ] Metadata capacity and admission limits measured for the intended workload,
      including disk space and recovery headroom.
- [ ] Required metadata recovery points and point-in-time recovery objectives
      recorded and verified against the supported MetaServer recovery procedure.
      If the required recovery point cannot be demonstrated, this gate remains
      blocked.
- [ ] Metadata backup and restore procedure tested against an isolated deployment,
      with integrity verification and recovery evidence. Use the documented
      [MetaServer runbook](../operations/meta-server-runbook.md); service probes
      alone do not prove restore or application recovery.
- [ ] If using an optional external JDBC-backed catalog, qualify its connectivity,
      metadata ownership, backup and restore separately. It is not the internal
      metadata service.

---

## Phase 3 — TLS at the Load Balancer

The public client HTTP endpoint does not terminate TLS itself — terminate public
TLS at the load balancer / ingress. Internal Worker control, transport, and COPY
channels may require the configured mTLS material; this does not turn the public
Coordinator port into a TLS endpoint.

- [ ] Server certificate installed on the load balancer / ingress
  - Subject Alternative Names (SANs) include the public FQDN
  - Validity period: ≥ 90 days (use automation for renewal, e.g., Let's Encrypt + cert-manager)
- [ ] Certificate chain complete (server cert + intermediate CA + root CA)
- [ ] Private key permissions restricted to the LB process (mode 600)
- [ ] Certificate validity verified:
  ```bash
  openssl s_client -connect pangrova.example.com:443 -servername pangrova.example.com \
      </dev/null | openssl x509 -noout -dates -subject -issuer
  ```
- [ ] LB forwards to the Coordinator HTTP port (`coordinator.port`, default 8080)
- [ ] Certificate rotation procedure documented and tested (zero-downtime reload at the LB)

---

## Phase 4 — Secrets and Credentials

- [ ] All secrets stored in a secrets manager (HashiCorp Vault, AWS Secrets Manager, GCP Secret Manager, or Azure Key Vault) — NOT in plaintext files
- [ ] The following secrets generated and stored:
  - [ ] `PANGROVA_INTERNAL_AUTH_SECRET` — inter-node authentication secret shared by Coordinators and Workers (set `worker.internal-auth-secret` / env `PANGROVA_INTERNAL_AUTH_SECRET`)
    ```bash
    openssl rand -base64 48
    ```
  - [ ] IdP client credentials (OAuth2 client ID/secret or LDAP bind DN) if `security.auth.type` is enabled
  - [ ] Object store credentials injected through the selected qualified provider's documented secret contract (S3 or OSS, including separately qualified S3-compatible endpoints). Other SDK credential variables alone do not establish a supported deployment.
- [ ] Secrets injected as environment variables at runtime (not written to `/etc/pangrova/pangrova-env.sh` in cleartext)
- [ ] `pangrova-env.sh` file permissions set to restrict reads:
  ```bash
  chmod 640 /etc/pangrova/pangrova-env.sh
  chown root:pangrova /etc/pangrova/pangrova-env.sh
  ```
- [ ] Secret rotation procedure documented for each secret type above

---

## Phase 5 — Network and Firewall

- [ ] Coordinator nodes reachable from clients on port 8080 (HTTP) or 443 (HTTPS behind load balancer)
- [ ] Coordinator nodes reachable from Worker nodes on port 8080
- [ ] Worker nodes reachable from Coordinator on port 8081 (management) and 9090 (transport/shuffle)
- [ ] If private COPY task transport is configured, set a fixed `worker.copy.task-tls-port`, expose that port only to Coordinator nodes, and verify the Worker certificate SAN covers `worker.advertised-host`
- [ ] Worker-to-Worker ports open: 9090 (Arrow Flight shuffle)
- [ ] All inter-node communication BLOCKED from public internet (firewall rules or security groups)
- [ ] Load balancer health check configured:
  - Path: `GET /v1/health`
  - Expected response: `HTTP 200`
  - Interval: 10s, unhealthy threshold: 3, healthy threshold: 2
- [ ] DNS resolution verified from each node:
  ```bash
  nslookup coordinator.internal
  nslookup worker-0.internal
  ```
- [ ] `PANGROVA_ADVERTISED_HOST` on each Worker resolves to the correct IP from other nodes

---

## Phase 6 — Identity Provider (OAuth2 / LDAP)

- [ ] Pangrova registered as an application/client in the IdP
- [ ] Client ID and Client Secret obtained and stored in secrets manager
- [ ] `security.enabled: true` and `security.auth.type: OAUTH2` (or `LDAP`) set in `coordinator.yml` — startup fails with `CONFIG_INVALID_VALUE` if `security.auth.type` is missing
- [ ] OAUTH2 issuer URI configured in `security.auth.properties.issuer-uri`; obtain a test credential through the actual identity provider and verify it with the configured authentication path. Merely decoding a token does not verify its signature, issuer, expiry or authorization.
- [ ] Required identities, tenant memberships, roles and grants are explicitly provisioned in the metadata-backed authorization system. An IdP group name alone does not grant Pangrova administrator rights.
- [ ] Authenticated request succeeds against the REST API:
  ```bash
  curl -H "Authorization: Bearer <token>" https://pangrova.example.com/v1/server/info
  ```
- [ ] Unauthenticated request correctly returns `HTTP 401`

---

## Phase 7 — Object Store (S3 / OSS and qualified compatible endpoints)

- [ ] IAM role or service account created for Pangrova with read/write access to the warehouse bucket
- [ ] Bucket/container exists and is accessible:
  ```bash
  # AWS S3:
  aws s3 ls s3://my-lakehouse/warehouse/ || echo "FAILED"

  # Alibaba Cloud OSS:
  ossutil ls oss://my-oss-bucket/warehouse/ \
    --endpoint https://oss-cn-hangzhou.aliyuncs.com || echo "FAILED"

  # MinIO:
  mc ls myminio/pangrova-data/warehouse/ || echo "FAILED"
  ```
- [ ] Table snapshot/file retention and provider-specific lifecycle policies reviewed. Time travel requires retained table snapshots and referenced files, not blanket object-bucket versioning. Governed OSS FILE storage requires a never-versioned bucket.
- [ ] Server-side encryption enabled (SSE-S3/SSE-KMS for AWS; SSE-OSS/SSE-KMS for OSS)
- [ ] Pangrova nodes can reach object store endpoints (no proxy required, or proxy configured in `pangrova-env.sh`)
- [ ] For OSS: verify internal endpoint is used within VPC (`oss-{region}-internal.aliyuncs.com`)
- [ ] For MinIO: verify `path-style-access: true` is set in catalog config
- [ ] Storage credentials are injected via environment variables (not hardcoded in config files)
- [ ] Qualified catalog registered through the supported catalog-management path and shared metadata verified; a YAML template alone does not register arbitrary SDK properties.
- [ ] Iceberg external writers conform to the
  [deletion-file compatibility limits](../getting-started/catalogs/storage-backends.md#iceberg-deletion-file-compatibility):
  DV Puffin footers are uncompressed, DV blobs have no compression codec, and
  equality-delete inputs are rejected while their read capability is false.
  Record the actual writer/artifact acceptance results before sign-off; a
  documented format limit is not a passing external-writer qualification.
- [ ] Run the [end-to-end acceptance query](distributed.md#step-7--validate-end-to-end) in a dedicated schema. Record the exact inserted row and completed read result, committed table snapshot and actual object evidence; clean up only after verification.

---

## Phase 8 — First Deployment

- [ ] If deploying the optional Shuffle service, build its image with the
  `pangrova-shuffle-service-<version>-exec.jar` standalone executable. The ordinary
  Maven JAR contains only the service classes and is used by Java consumers;
  keep the executable's bundled dependencies off those consumers' classpaths.
- [ ] Configuration files installed on all nodes (under `PANGROVA_CONF_DIR`, e.g. `/etc/pangrova`):
  - `/etc/pangrova/coordinator.yml` (Coordinator nodes)
  - `/etc/pangrova/worker.yml` (Worker nodes — security keys also live here, e.g. `worker.internal-auth-secret`)
  - `/etc/pangrova/pangrova-env.sh` (all nodes)
  - `/etc/pangrova/logback.xml` (all nodes, optional — used automatically when present)
  - `/etc/pangrova/jvm-coordinator.config` or `jvm-worker.config` (role-appropriate, optional)
  - `/etc/pangrova/catalog/` (catalog configuration files)
- [ ] Confirm the selected MetaServer topology meets Phase 2. Start each
      Coordinator once; verify its original enrollment and liveness. Readiness
      is verified below after Worker enrollment and catalog registration.
      Each query-serving Coordinator can independently own executions. If a
      COMBINED Coordinator is configured for leader-only DDL, verify the current
      Meta control holder and epoch separately; do not use fixed primary/standby
      roles or historical logs as query-serving evidence.
- [ ] Start each Worker once; verify its liveness and exclusive persistent admission identity.
- [ ] Query the authenticated Worker API (`GET /api/workers`) on the intended Coordinator route. Confirm every expected Worker is `ACTIVE` and advertises reachable endpoints.
- [ ] Register the qualified catalog and verify readiness on each intended client-serving Coordinator.
- [ ] Complete the actual SQL write/read, result and durable-state checks above.

---

## Phase 9 — Observability Validation

- [ ] OTel Collector running and reachable from all Workers (Workers export via `observability.otlp-endpoint`, e.g. `http://otel-collector:4317`)
- [ ] Traces appear under representative authenticated query activity. Check the configured sampling rate and actual collector delivery; one health request need not produce a retained trace.
- [ ] Metrics appearing in your metrics backend via the OTel Collector (Pangrova exports through OTLP; there is no built-in `/metrics` scrape endpoint):
  ```bash
  # Verify on the collector/Prometheus side instead of the node, e.g.:
  curl -s http://prometheus:9090/api/v1/label/__name__/values | grep -i pangrova
  ```
- [ ] GC logs being written:
  ```bash
  ls -la /var/log/pangrova/gc-coordinator.log
  ls -la /var/log/pangrova/gc-worker.log
  ```
- [ ] Application logs being written to rolling files:
  ```bash
  ls -la /var/log/pangrova/coordinator.log
  ls -la /var/log/pangrova/worker.log
  ```
- [ ] Error log file is empty on a clean startup (no errors on start):
  ```bash
  wc -l /var/log/pangrova/coordinator-error.log   # should be 0
  ```
- [ ] Alert rules configured for: MetaServer voter/quorum loss, Coordinator
      execution-owner loss (and control-lease loss when configured), Worker DEAD,
      heap OOM, query timeout rate spike

---

## Phase 10 — Security Validation

- [ ] Unauthenticated SQL query rejected (`HTTP 401`):
  ```bash
  curl -i -X POST https://pangrova.example.com/v1/query/submit \
       -H 'Content-Type: application/json' \
       -d '{"query":"SELECT 1"}' | grep -i "401\|unauthorized"
  ```
- [ ] SQL query with valid token succeeds:
  ```bash
  curl -X POST https://pangrova.example.com/v1/query/submit \
       -H "Authorization: Bearer ${TEST_TOKEN}" \
       -H 'Content-Type: application/json' \
       -d '{"query":"SELECT 1"}' | python3 -m json.tool
  ```
- [ ] Authentication and authorization independently verified: configured authenticator, tenant membership, persisted roles and grants, and applicable row/column policies. Verify expected allowed and denied operations with dedicated acceptance identities.
- [ ] TLS verified — no plaintext HTTP accepted from clients (LB terminates TLS):
  ```bash
  curl -v https://pangrova.example.com/v1/health 2>&1 | grep -i "HTTP/2\|HTTP/1.1 200"
  ```
- [ ] Review listener bindings, firewall rules, and service routing for only the required documented connections. Keep JMX and administrative interfaces restricted to the intended management boundary.

---

## Phase 11 — Performance Baseline

- [ ] Run the included TPC-H benchmark queries and record runtimes (the benchmark module ships `queries/tpch/q01.sql`; run each query through the interactive CLI):
  ```bash
  /opt/pangrova/bin/pangrova-cli.sh --host coordinator --port 8080 \
      --catalog <catalog> --schema <schema>
  # paste each query from pangrova-testing/pangrova-testing-benchmark/queries/tpch/ and record runtimes
  ```
- [ ] Coordinator heap usage under sustained load stays below 80% of `-Xmx`
- [ ] Worker heap usage stays below 80% of `-Xmx`; GC pause P99 < 500 ms
- [ ] No `DirectMemory allocation failed` warnings in Worker logs
- [ ] If the native data cache is enabled (`worker.native.cache.enabled`, SSD path configured), repeated scans of the same data show improved latency; monitor cache effectiveness in the tracing/metrics backend
- [ ] Shuffle spill rate is zero under normal load (spill only under memory pressure)
- [ ] Baseline results saved and committed to the ops runbook for future regression comparison

---

## Phase 12 — Runbook and On-Call Handover

- [ ] On-call engineers have read access to `/var/log/pangrova/` on all nodes
- [ ] `systemctl status pangrova-{coordinator,worker}` works for non-root on-call users
- [ ] Ops runbook exists and covers:
  - [ ] Rolling restart procedure (Coordinator + Worker)
  - [ ] Forced MetaServer voter and Coordinator failover procedure (including
        control-lease failover if configured)
  - [ ] Worker drain and removal procedure
  - [ ] Emergency config change procedure (hot-reload vs. restart)
  - [ ] MetaServer metadata backup and restore procedure; independent external
        catalog recovery procedure if an external system is deployed
  - [ ] TLS certificate renewal procedure
  - [ ] What to do when coordinator log shows `OOM`, `LEADER_LOST`, `WORKER_DEAD`
- [ ] Escalation path documented (who to page, with contact info)
- [ ] Monitoring dashboards linked in the runbook (Grafana URLs, alert manager links)

---

## Appendix — Industry-grade qualification gates

These gates are release conditions, not current results. Any failed gate makes the
release verdict `NO-GO`; do not change the verdict by editing reports, dropping failed
samples, raising limits, extending timeouts, or disabling tests.

| Gate | Required result |
|---|---|
| Build provenance | Clean, reproducible, signed digest; manifest + build logs |
| Native/JNI | Release/ASan/UBSan green; CTest XML + sanitizer logs |
| Java/E2E | 0 failed/error/skipped; suite counts match |
| TPC-H | SF100/SF1000 22/22 correct; raw samples + digest |
| TPC-DS | SF100/SF1000 99/99 correct; raw samples + digest |
| Comparator | Four engines, three rounds, fairness review |
| Scale | 32 Workers >= 70% scale efficiency, or an approved saturation boundary |
| Split | 100k/1m splits correct with bounded memory |
| Skew/backpressure | Bounded queues, no head-of-line deadlock |
| Failover | No silent partial result, no duplicate commit |
| Soak | 72h without leak/deadlock/OOM |
| Production | 7d shadow + canary SLO |
| Upgrade/rollback | N-1 -> N -> N-1 drill |
| Security/compliance | No secrets/PII; TPC claims compliant |

Correctness uses TPC-H 22/22 and TPC-DS 99/99 with 0 missing/skip; unordered results
compare as a multiset digest and ordered results by sequence digest. Performance
regression fails when P50 increases >10% or P99 >15% with non-overlapping confidence
intervals, or throughput drops >10%. Failure recovery: a single Worker SIGKILL either
retries within the configured deadline or returns an explicit failure; a Coordinator
process SIGKILL allows another enrolled query-serving Coordinator to accept
queries within 30 seconds; if using a separate control lease, verify its recovery
independently. Late attempts cannot overwrite a winner; cancellation reclaims
tasks, buffers, spill, temporary files, and handles within 30 seconds.

---

## Sign-Off

| Role | Name | Date | Signature |
|------|------|------|-----------|
| Infrastructure Lead | | | |
| Security Reviewer | | | |
| DBA / Data Platform | | | |
| On-Call Lead | | | |

**Deployment approved for production:** ☐ YES  ☐ NO — blocked on items: ___________
