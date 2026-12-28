---
title: "Worker"
description: "Worker core, memory, shuffle, native cache, and JVM configuration"
---

# Worker

All worker-side configuration keys, as defined by `WorkerOptions` in the
`pangrova-config` module. The bundled defaults ship in
`pangrova-config/src/main/resources/worker.yml`.

> **Protocol mapping.** The Worker receives control commands from the
> Coordinator over HTTP (REST) (control plane) and exchanges shuffle data /
> streams results over Arrow Flight (gRPC) (data plane). For the full protocol
> mapping, see [System Overview §4.6](../architecture/overview.md#46-canonical-protocol-mapping).


The internal worker HTTP bootstrap (`WorkerHttpBootstrap` / `WorkerHttpServer`)
distinguishes the bind address (listening interface) from the advertised Worker
identity. Existing process assembly retains the
wildcard bind default; native loopback fixtures explicitly bind `127.0.0.1` and
advertise the actual assigned port. This is not a new YAML configuration key.
A failed HTTP startup releases acquired endpoint resources and preserves the
original startup exception, with cleanup failures suppressed. An unstarted Jetty
context is stopped directly instead of attempting graceful request drain.

## Native runtime shutdown

An embedded host must drain its tasks and call `NativeRuntime.shutdownNativeRuntime()`
before releasing the runtime. It can initialize the runtime again in the same
process. At JVM exit a single shutdown hook finalizes the stopped runtime's
process-wide SDK resources before Native static destruction. A running Worker
owns its shutdown sequence and finalizes the SDK after draining. Explicit
process finalization is permanent.

## Authoritative Iceberg writes

For [issued Iceberg writes](coordinator.md#authoritative-iceberg-writes),
set the same trust key and release as the Coordinator. Pass a private local
directory as `--iceberg-write-drafts` and the absolute Coordinator artifact
path as `--iceberg-write-coordinator-artifact`. The Worker checks its running
artifact and Native inventory before registration, then checks the catalog
revision and authenticated tenant before acquiring each task's resources.
Use separate draft directories and signed releases for Iceberg and Paimon.

## Authoritative Paimon writes

For [issued Paimon writes](coordinator.md#authoritative-paimon-writes), supply the same
trust key and release as the Coordinator, a dedicated writable local directory
via `--paimon-write-drafts`, and the absolute Coordinator artifact path via
`--paimon-write-coordinator-artifact`. Configure the isolated plugin directory
and the registered file custody mTLS channel. The Worker verifies the running
artifact and Native inventory before registration and checks the original
catalog revision and tenant on each issued task. The draft spool limit is
1 GiB per task. Enabling the compaction stage alone grants no write role.

## Paimon snapshot history

For S3 snapshot history, provision the independent `PAIMON_SNAPSHOT_HISTORY`
role described in the [Coordinator release settings](coordinator.md). The
Worker uses the same three manifest options as the OSS routes below. It checks
the current inventory and admission domain before accepting a history task.
For S3 LOOKUP merge-on-read, enroll this Worker with the separate
`LOOKUP_MOR_READ_V1` cohort for the base table. A metadata enrollment
alone cannot read rows. Each task must contain only read groups from one
publication with no repeated bucket.

## Private selected OSS Dataset reads

The standalone Worker can load independently signed
`LANCE_OSS_SELECTED_PARTITION_READ`, `PAIMON_OSS_LOGICAL_READ` and
`OSS_RETAINED_BLOB_READ` proofs using
the same operator-provisioned Dataset manifest as the [Coordinator](coordinator.md),
together with an absolute path to the exact Coordinator role artifact.

```sh
--dataset-trust-key /etc/pangrova/acceptance.der --dataset-release /etc/pangrova/datasets.json \
  --dataset-coordinator-artifact /opt/pangrova/coordinator.jar
```

Set all three options or none. The manifest's Worker path must identify the
running Worker artifact; the detached signature, artifacts, report and Native
inventory must match. Public Dataset grants present in the manifest are not
installed by the Worker. Each private route is disabled without its own proof.

Install a retained Blob proof only on the Worker named by its
`LANCE:OSS:RETAINED_BLOB_V1:<worker.id>` cohort. Use a Native build linked
with the OSS reader and set `worker.task.file-custody.coordinator-tls-port`
to the [enrolled mTLS port](security.md#private-native-file-receipts).
Startup rejects a proof naming a different Worker. A replacement process
needs fresh certificate and process enrollment on the Coordinator.

For the selected Lance OSS Dataset role, use the phased Worker startup instead
of a pre-existing signed manifest. Add `--dataset-await-signed-release` to the
three options above. The absolute trust-key and release paths must be in the
same real POSIX directory, without symlink aliases or group/other write access.
Use a regular trust key owned by the directory owner and a fresh, initially
absent release path.

The Worker first holds its existing process admission lock and publishes its
new incarnation to the configured admission ledger, without registering or
starting task listeners. Have the independent release signer verify the actual
Worker incarnation, exact source/catalog cohort, artifacts and Native inventory,
then atomically move the signed manifest into the protected directory. The
manifest must be a regular file with the same owner and write restrictions as
the trust key. The Worker verifies it using the existing release verifier and
fails startup if it is missing after two minutes or verification fails. A
restart requires a new manifest for the new incarnation.

The signed selected role is independent of the retained Blob role and the
public REST and Flight grants. No selected OSS public read is admitted until
its own evidence and the live Worker match. Ordinary startup without the
selected OSS role still uses the three-option form above.

For an S3 B-tree, BM25 or IVF_FLAT build, install the [signed pair](coordinator.md#signed-dataset-deployment)
on the producer and observer using the same three arguments. Each Worker
installs only the role matching its own `worker.id`. Both require the Native
catalog runtime and enrolled mTLS receipt port. Keep the pair out of the
manifest on unrelated Workers.

For a single-segment OSS B-tree, use the OSS producer and observer cohorts
from the same release. The Worker checks the original tenant, deployment,
provider and exact object scope before opening the catalog lease for Native
execution. Neither role authorizes ordinary queries against the index.
The OSS equality reader must be signed separately for its own Worker ID.
It can enumerate the original manifest and read the selected index members
under the recorded encryption scope. It cannot update rows or publish an index.

For indexed equality or ranked search reads, the [separate reader grant](coordinator.md#signed-dataset-deployment)
must name this `worker.id`. The Worker verifies the artifact and inventory at
startup and requires the authenticated catalog runtime. Build and observation
roles alone leave this read path disabled.

## Qualified compaction stage

Separately qualified Lance planning, rewrite, and finalization Workers present their
existing Worker transport certificate on the private Coordinator stage channel.
The channel still uses the dedicated stage CA and the original stage peer
credential. This does not enable a Lance role or change other stage clients.

The packaged read-only planning role is opt-in. Supply all four paths:
`--lance-planner-trust-key`, `--lance-planner-release`,
`--lance-planner-coordinator-artifact`, and `--lance-planner-coordinator-leaf`.
The release must contain only the independent Lance recorded-planning proof;
the leaf file pins the Coordinator's existing client certificate. These flags
do not enable physical rewrites or final publication.

The optional JVM compaction stage is installed only for an explicitly qualified
Worker deployment. The stage service has an independently provisioned credential
and an explicit trust root; neither the normal cluster HTTP credential nor
the JVM's global TLS trust store substitutes for them.

Set `worker.compaction.stage.roles` to the comma-separated stage roles that this
Worker is provisioned to execute. The installed roles are `paimon`,
`paimon-fixed-mow`, `iceberg-ordinary`, `iceberg-native-sort` and
`iceberg-delete-aware`. The default selection is `paimon`. Each selected role
also requires its matching Coordinator stage authority and the original catalog
deployment. The Worker rejects unknown or duplicate selections at startup.

The admitted JVM working-set grant is reserved in full from the existing node,
global memory and tenant budgets before the stage is visible to the Worker
executor. The allowance stays reserved until the task's real resources have
joined. It is not a measurement of Native memory consumption. Provision the
Worker JVM with enough heap for its concurrent stage grants and runtime
headroom, and size the node and global memory budgets for both regular
execution and maintenance reservations. The Worker rejects an unavailable
full grant rather than partially admitting a maintenance task.

Cancelling a stage task interrupts the Worker runner **and** delivers the request
to the connector through the stage lease, because a format SDK can run part of a
rewrite on an executor the interrupted thread never joins. The lease therefore has
a required cancellation entry point that every provider states explicitly, and the
Paimon stage forwards it to the cooperative checkpoint of its live SDK writer. A
cancelled stage never returns a staged receipt, so nothing it produced can be
published. Delivery is cooperative: the Worker reports `CANCELLED` only after the
lease has actually closed, and a cancellation request is safe to repeat or to
deliver while the lease is already being retired.

In an isolated installation, the host and plugin must load the same
Iceberg stage and Lance recorded planning interfaces. Keep the runtime
and connector artifacts from the same release. The SDK implementations
remain private to each connector. Discovery alone does not qualify a
Worker for a stage.

A Native rewrite role transfers its staged output through the object-store accessor
providers installed in this Worker process. The deployment therefore owns one accessor
factory, hands it to the stage backend, and retires it with that backend. Only the
exact accepted source receipts cross the JNI boundary; no provider credential or second
storage owner does. A role that needs a storage type this Worker does not install fails
its output transfer instead of selecting another route.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.compaction.stage.enabled` | bool | `false` | Install the qualified stage resources before Worker startup |
| `worker.compaction.stage.roles` | CSV | `paimon` | Exact installed roles selected for this Worker |
| `worker.compaction.stage.control-origin` | string | — | Dedicated Coordinator HTTPS origin |
| `worker.compaction.stage.root-ca` | string | — | Absolute path to the PEM roots for the stage HTTPS service |
| `worker.compaction.stage.peer-credential-file` | string | — | Absolute path to the independently provisioned Worker-incarnation credential |
| `worker.compaction.stage.directory` | string | — | Existing absolute directory for stage drafts |
| `worker.compaction.stage.max-file-bytes` | long | 1073741824 | Maximum bytes in one draft file |
| `worker.compaction.stage.max-spool-bytes` | long | 4294967296 | Maximum draft bytes per active stage |
| `worker.compaction.stage.max-concurrent` | int | 1 | Maximum concurrently executing stages |
| `worker.compaction.stage.queue-capacity` | int | 1 | Maximum queued stages |
| `worker.compaction.lance-indexed-finalizer.spill-directory` | string | — | Existing dedicated absolute local spill directory, required only by the signed Lance BTree producer |
| `worker.compaction.lance-indexed-finalizer.spill-bytes` | long | 0 | Total dedicated indexed finalization spill capacity per Worker; zero disables reservation |

The two indexed-finalizer settings do not enable the role. The Worker also needs
the independently signed S3 BTree producer release, its matching Native inventory,
and the existing private mutual-TLS compaction channel. The observer never uses this
directory. A producer reserves the actual task's spill grant against this separate
Worker-wide limit; it cannot borrow ordinary stage or Shuffle capacity.


## worker (root)

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.host` | string | `"0.0.0.0"` | Bind address for the worker HTTP server |
| `worker.port` | int | `8081` | Listen port for the worker HTTP server |
| `worker.advertised-host` | string | — | Hostname advertised to the coordinator for control and result fetching. Set explicitly when auto-detection fails (e.g. behind NAT) |
| `worker.id` | string | `"worker-1"` | Unique identifier for this worker instance |
| `worker.coordinator-url` | string | — | Coordinator endpoint for status reports and result delivery. Also used for HTTP registration when Meta is absent |
| `worker.heartbeat-interval` | duration | `"10s"` | Interval between heartbeat reports to the coordinator. Must be smaller than `coordinator.worker.heartbeat-timeout` |

## Meta hard membership

The standalone Worker process, the configuration-based `EmbeddedWorker`
entry point and the combined Coordinator and Worker process all select Meta
membership when the configuration contains any `meta.client.*` key. Supply
the full route and TLS settings below. Incomplete settings fail startup.
Omit the entire `meta.client.*` section to keep HTTP registration.
To embed a Meta Worker, call `EmbeddedWorker.start(PangrovaConfiguration, int)`.
The overload that takes a prebuilt `WorkerBootstrapConfig` has no Meta settings.

Enroll the Worker separately and set `meta.client.worker.certificate-chain`
and `meta.client.worker.private-key` in every topology. Move any existing
Worker credentials from the unqualified certificate and key settings to
these two keys. In a combined configuration, keep the Coordinator credentials
at `meta.client.certificate-chain` and `meta.client.private-key` and supply
`meta.client.coordinator.enrollment-ready-directory` along with the
[Coordinator's SQL roles and journal storage](coordinator.md#meta-mode).
Confirm the Coordinator and Worker enrollments separately using each
process's own UUID and leaf digest.
The Worker shares the endpoint, CA, server pin and initial route with the Coordinator.
It requires a distinct leaf key pair from the Coordinator, AuthenticationIssuer
and QueryJournalProvider. Copying a certificate to another path still fails
the public key check.

### Synchronize each Worker start

1. Provision a fresh Worker leaf certificate and key pair. Preserve
   `worker.admission.state-directory` across restarts. Set
   `meta.client.worker.enrollment-ready-directory` to an existing local
   directory using its canonical path. The directory and marker must deny
   writes from the group and other users.
2. Start the Worker. It locks the admission directory and durably publishes
   a fresh incarnation. Read `admissionDomainId` and `incarnationId` from
   the `meta_enrollment_wait` log event. Confirm that `leafSha256` matches
   the intended Worker certificate before enrolling this process.
3. Have the root administrator enroll this leaf for the exact `worker.id`,
   admission domain UUID and incarnation UUID with the Worker role, current
   registry authority epoch and only the `system/worker-registry/v1` scope.
   An earlier process's leaf or enrollment cannot be reused. Use the
   [administrator enrollment command](coordinator.md#meta-enrollment-and-readiness)
   with `inspect-role worker` and then the following arguments. Retain the
   original arguments for `resolve-enrollment` if the response is lost.

   ```bash
   java -cp "$SERVER_CP" org.pangrova.server.bootstrap.MetaEnrollmentCommand \
     admin.yml "$ADMIN_REVISION" enroll worker "$OPERATION_UUID" "$DEADLINE" \
     "$REGISTRY_EPOCH" "$LEAF_SHA256" "$WORKER_ID" "$PROCESS_UUID" "$DOMAIN_UUID"
   ```

4. After confirming the current enrollment, create an empty regular file
   named `<admission-domain-uuid>.<incarnation-uuid>.<leaf-sha256>.ready` in
   the readiness directory with the same owner as the directory. Use the
   lowercase hexadecimal SHA-256 of the DER-encoded Worker leaf certificate.

The Worker waits up to ten minutes before its first authenticated root
route request. A stale marker cannot release the new process. An invalid
marker for the current process, a timeout or an interruption stops startup.
The marker only signals readiness. MetaServer still authorizes each operation.
If the channel's actual certificate differs from the selected leaf, the Worker
closes the channel before sending any request. Restart with a fresh enrollment
to rotate the certificate. A shutdown during the wait cancels startup, releases
the process lock and closes an already running Standalone Coordinator.

### Registration and task admission

Register, MarkReady, Renew, BeginDrain and Unregister use the typed mTLS
`WorkerRegistryService` channel described in
[Rust MetaServer on bare metal](../deployment/meta-server-bare-metal.md).
The Worker still uses `worker.coordinator-url` and
`worker.internal-auth-secret` for task status reporting and result delivery.
The shared secret must contain at least 32 UTF-8 bytes in Meta mode.
An embedded Worker can derive the URL from the local Coordinator port.

The Worker selects the exact `system/worker-registry/v1` route from the
configured root on startup and derives its Meta identity from the durable local
process incarnation. A fresh process registers directly. A restarted process
whose durable admission directory already contains retired incarnations reads
its exact current Meta member fence through `GetWorker` on the same selected
channel and supplies that fence as the `ReplaceWorker` predecessor. Known
absence permits an initial registration; an unauthorized, unavailable, malformed,
fenced or non-local predecessor fails startup closed. Drain fences local task
admission, keeps the hard lease alive while physical tasks drain, then
unregisters the exact incarnation. If enrollment or TLS verification fails,
the Worker fails startup without attempting HTTP registration.

A task selection that overlaps a hard lease renewal waits for that renewal
before taking or confirming its Ready lease. Both checks and the single
authority read share the original task deadline and five-second call budget.
The returned authority expiry can further shorten the wait. An unresolved
renewal, lost lease or local drain prevents admission. Health checks remain
nonblocking during renewal.

If a membership receipt is missing or contradicts the previous grant, the
Worker stops admitting tasks and checks the original operation on the same
channel. Renewal preserves the current lifecycle and cannot shorten the
lease. Marking the Worker ready, starting drain or unregistering preserves
the expiry. Only registration, replacement and renewal can grant a new lease.

If the process exits with registration, drain or retirement still unresolved,
the Worker reports the failure and retains its admission identity. It does
not claim a successful unregister or release the incarnation for reuse.
After the local task owners, backends and writers have stopped, the Worker
shuts down Native and finalizes the process SDK even if the remote outcome
remains unknown. A failed local drain blocks that finalization. On restart,
use the same admission directory to reconcile the original membership.

Meta mode does not start the legacy HTTP heartbeat sender. In its place,
`WorkerHeartbeatBootstrap` schedules one bounded soft telemetry sender at
`worker.heartbeat-interval` on the same selected mTLS channel while the exact
current hard lease is Ready and live. Each report carries one monotonic sample
sequence bound to the exact current Ready fence and includes memory pressure,
finite CPU utilization,
non-negative in-flight task count, available memory bytes, bounded cached file
paths and bounded tenant usage (at most 256 paths and tenants, 1,024
characters per text value and a 64 KiB retained sample bound). Reports are
advisory: a rejected, unavailable or malformed report never fences the hard
lease, degrades task admission or falls back to HTTP. The sender stops with the
Meta membership cleanup path, and fails closed without sending when no exact
Ready lease is exposed.

Soft telemetry has no durable history: the Meta service keeps one bounded
current entry per Worker only in memory, replaces it for a newer sequence or
current fence/static/lease revision, and removes it on expiry, retirement,
replacement or process restart/failover. The Worker's own `GetWorker` self-read
is authorized only for its exact active enrolled logical Worker, certificate,
route, scope and authority epochs; it grants no access to another Worker or to
List, Watch or peer verification. A Coordinator using Meta Worker discovery
reads the current sample through `ReadWorkerSoftTelemetry`; absence remains a
fail-closed empty sample for placement that requires a positive memory
estimate.

For a deployment with Meta Worker discovery and the private task mTLS
listener, a Worker also sends the accepted sample to the Coordinator at
`/v1/task/worker-telemetry`. It uses the host from `worker.coordinator-url`
and the existing `worker.task.file-custody.coordinator-tls-port`. The
private transport certificate must be the Worker leaf enrolled with Meta.
The Coordinator checks the internal service token and verifies the TLS peer
through `VerifyWorkerTelemetryPeer`. A FILE binding alone grants no
telemetry access. The public HTTP port does not accept the sample.

This shortens the time before placement observes a change in available
memory, pressure or load. A direct report must match the current process
fence and advance its sample sequence. A newer observation from Meta
supersedes an older direct report. If the direct observation expires,
placement cannot reuse an earlier memory estimate. A missing listener
or rejected delivery does not interrupt Meta publication, renew membership
or change task authorization.

With Meta hard membership installed, the Worker verifies each original canonical task
through the selected Meta task-selection authority on the same channel using its
current Ready lease before any admission side effect. The legacy control-epoch fence
remains armed: only the exact original control epoch returned by that verified proof
is bound, so retained and maintenance paths sharing the fence stay closed until then
and afterwards require the exact bound epoch. Unavailable, deadline, expired or
malformed authority responses reject submission as service unavailable; denied,
foreign-lease or control-epoch proofs reject as conflict; malformed canonical tasks
remain bad requests. HTTP registration and the legacy control-epoch handshake remain
absent in Meta mode, and the legacy handshake remains in use when Meta is not selected.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `meta.client.host` | string | — | MetaServer dial address |
| `meta.client.port` | int | — | Selected Meta TLS port |
| `meta.client.tls-server-name` | string | — | Required TLS authority for certificate verification and SNI. For example, dial `10.0.0.8` with the certificate name `meta.example.org`. Set it explicitly even when it matches the dial address. The CA and leaf pin are also required. |
| `meta.client.cluster-incarnation` | hex | — | Exact opaque cluster incarnation |
| `meta.client.group-id` | hex | — | Exact selected physical group |
| `meta.client.scope-id` | hex | — | Exact current root scope, `system/root-directory/v1` encoded as bytes |
| `meta.client.owner-epoch` | decimal | — | Exact nonzero route owner epoch |
| `meta.client.directory-revision` | decimal | — | Exact nonzero route directory revision |
| `meta.client.authority-epoch` | decimal | — | Exact nonzero scope authority epoch |
| `meta.client.root-ca` | path | — | Operator PEM CA |
| `meta.client.worker.certificate-chain` | path | — | Enrolled Worker PEM leaf and certificate chain |
| `meta.client.worker.private-key` | path | — | Dedicated Worker PEM private key |
| `meta.client.worker.enrollment-ready-directory` | path | — | Protected local directory for exact process enrollment signals |
| `meta.client.peer-certificate-sha256` | hex | — | Pinned Meta server leaf SHA-256 |

## worker.transport

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.transport.port` | int | `0` | Preferred Native result transport listen port, in `0..65535` (`0` = actual OS auto-assignment). The Worker advertises the actual bound port; a configured occupied port fails startup instead of switching ports. Set a fixed port in production for firewall rules |
| `worker.transport.tls.enabled` | boolean | `false` | Require mutual TLS for Native shuffle and result transport. Enable for distributed production |
| `worker.transport.tls.certificate-chain-path` | string | `""` | Mounted PEM certificate chain presented by this worker |
| `worker.transport.tls.private-key-path` | string | `""` | Mounted PEM private key for the worker certificate |
| `worker.transport.tls.root-ca-path` | string | `""` | Mounted PEM root CA used to verify both server and client peers |
| `worker.transport.tls.identity` | string | `""` | Certificate DNS identity advertised to peer workers |
| `worker.copy.task-tls-port` | int | `0` | Dedicated mTLS COPY task-control listen port; `0` disables it, and a fixed nonzero port enables it for distributed firewall and Service routing |

When TLS is enabled, all four TLS values are mandatory. Partial configuration,
unreadable PEM files, a TLS endpoint received by a plaintext worker, or a
plaintext endpoint received by a TLS worker fail startup/task admission; there
is no plaintext fallback.

With transport TLS enabled, `worker.internal-auth-secret` configured, and
`worker.copy.task-tls-port` set to a nonzero value, the Worker binds a dedicated
HTTPS task-control port for private COPY admission. It advertises this actual port in its Coordinator registration;
the Coordinator stores it in the JDBC worker registry for leader recovery.
This port requires a client certificate trusted by
`worker.transport.tls.root-ca-path` and the normal `X-Internal-Auth` service
secret. A COPY ticket on the ordinary HTTP task port receives HTTP 403. The
Worker certificate must include `worker.advertised-host` in its DNS/IP SAN,
because the Coordinator verifies the HTTPS hostname when it connects. Network
policy must allow Coordinator nodes to reach the advertised private port.
Production deployments should configure a fixed `worker.copy.task-tls-port` and
expose it only to Coordinator nodes. A nonzero port without transport TLS is
rejected during configuration.

The same private listener hosts qualified Lance compaction planning and
finalization. On those Workers, keeping the packaged `worker.file.*` defaults
starts the listener without installing COPY stage endpoints. If you also
configure FILE storage, supply the staging root and a managed COPY provider.

The URI form of `COPY INTO` remains disabled until source staging, Native scan,
claim publication, and Iceberg commit reconciliation are connected.

## worker.task

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.task.result-retention-seconds` | int | `300` | Terminal task retention in seconds, measured from terminal state; already consumed/released results or expired result authority may be cleaned earlier |

## worker.shuffle

Native Flight shuffle can use a separate peer-worker route when the control and
result address traverses a proxy or host relay. Set
`worker.shuffle.advertised-host` to a concrete hostname reachable from peer
workers. When omitted, it inherits `worker.advertised-host`; the TLS certificate
identity remains `worker.transport.tls.identity` and is verified independently
of the connection address. Peer workers must be able to reach the Native Flight
server's advertised bound port at this hostname.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.shuffle.advertised-host` | string | `worker.advertised-host` | Hostname advertised to peer workers for Native Flight shuffle; must not be a wildcard bind address |

## worker.memory

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.memory.budget-bytes` | long | `536870912` (512 MB) | Total memory budget in bytes for the native execution engine |
| `worker.memory.system-reserved-bytes` | long | `67108864` (64 MB) | Memory reserved for system overhead in bytes |
| `worker.memory.node-bytes` | long | `1073741824` (1 GB) | Total node memory pool capacity in bytes |
| `worker.memory.pressure-threshold-low` | double | `50.0` | Memory usage percentage that triggers LOW pressure level |
| `worker.memory.pressure-threshold-medium` | double | `70.0` | Memory usage percentage that triggers MEDIUM pressure level |
| `worker.memory.pressure-threshold-high` | double | `85.0` | Memory usage percentage that triggers HIGH pressure level |
| `worker.memory.pressure-threshold-critical` | double | `95.0` | Memory usage percentage that triggers CRITICAL pressure level |

## worker.threads

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.threads.query` | int | `4` | Number of threads for query execution |
| `worker.threads.io` | int | `2` | Number of threads for I/O operations |
| `worker.threads.scheduler` | int | `1` | Number of threads for the task scheduler |

## worker.spill

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.spill.directory` | string | `data/worker-spill` | Directory for spilling intermediate data to disk. Leaving it empty disables spill, which forces memory-denied joins and aggregations to fail instead of spilling |
| `worker.shuffle.provider` | string | `pangrova` | Selects the Worker factory for REMOTE exchanges. Use a factory compatible with the Coordinator binding and the Native protocol. Readers and producers share this Worker generation’s channel limits. |
| `worker.shuffle.provider.pangrova.rpc-timeout-ms` | positive integer | `30000` | Upper bound for access renewal and producer commit RPCs. Streaming reads and writes use the task deadline. The selected factory rejects unknown properties. |
| `worker.shuffle.mode` | enum | `NATIVE` | Must match `coordinator.shuffle.mode`. `NATIVE` uses direct Native exchange. In `REMOTE`, readers require the Coordinator's committed partition receipt and a current grant. Configure `worker.transport.tls.*` for mTLS. |

Native Flight shuffle has a separate, process-wide service reservation. The Worker refuses to start without an existing, writable, absolute `worker.shuffle.service.spill-directory`; it never uses the system temporary directory implicitly. Ensure the volume has at least the configured service spill quota plus 10% or 64 MiB free headroom, whichever is larger. The service memory quotas are reserved in both the NodePool and shared MemoryArbitrator before task admission.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.shuffle.service.retention-bytes` | long | `16777216` | Native Flight demux retention reservation |
| `worker.shuffle.service.transit-bytes` | long | `16777216` | Separate active Flight replay/IPC/send reservation; must fit three 4 MiB payloads plus 64 KiB metadata |
| `worker.shuffle.service.spill-bytes` | long | `1073741824` | Hard cap for this service's spill bytes |
| `worker.shuffle.service.spill-files` | int | `256` | Hard cap for this service's open anonymous spill files; small batches share 16 MiB segments |
| `worker.shuffle.service.spill-directory` | string | required | Dedicated absolute spill directory; no fallback |

The service spill cap does not yet share a node-wide disk allocator with task spill. Size their quotas against the same volume explicitly; this remains a distributed resource-governance gap.

## worker.native

The current loader extracts the matching packaged classpath Native resource, loads it and schedules the temporary file for deletion on JVM exit. The three legacy option names below do not override that path.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.native.path` | string | — | Declared key; not consumed by the current loader. Use the matching packaged Native classifier. |
| `worker.native.workdir` | string | — | Declared key; extraction uses the JVM temporary directory. |
| `worker.native.delete-after-load` | bool | `true` | Declared key; the current loader registers the extracted file for deletion on JVM exit. |

### worker.native.cache

The Velox async data cache absorbs repeated scans of hot data. The RAM cache
is in-process; the SSD cache persists across restarts.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.native.cache.enabled` | bool | `false` | Enable the native async data cache (in-memory + optional SSD) |
| `worker.native.cache.memory-bytes` | long | `8589934592` (8 GB) | RAM target for the shared Velox allocator. The allocator capacity bounds cache pages |
| `worker.native.cache.ssd-path` | string | `""` | Absolute directory dedicated to this Worker’s SSD pages. Keep it separate from artifacts |
| `worker.native.cache.ssd-bytes` | long | `0` | Data-page capacity. Zero disables SSD pages. Grant whole 64 MiB regions per shard |
| `worker.native.cache.ssd-shards` | int | `8` | Number of SSD cache shards. With eight shards use a multiple of 512 MiB |
| `worker.native.cache.checkpoint-interval-bytes` | long | `1073741824` (1 GB) | SSD cache checkpoint interval in bytes. The native engine persists its SSD cache index every N bytes so the cache survives process restart. Set to `0` to disable checkpointing. A positive interval must provide at least one byte per shard |
| `worker.native.cache.artifact-path` | string | `""` | Dedicated local path for immutable search and model artifacts |
| `worker.native.cache.artifact-bytes` | long | `107374182400` (100 GB) | Disk budget for cached immutable objects |
| `worker.native.cache.artifact-tenant-bytes` | long | `0` | Maximum disk bytes per tenant for immutable objects. Zero uses the Worker artifact capacity |
| `worker.native.cache.artifact-index-memory-bytes` | long | `2147483648` (2 GB) | RAM budget for parsed immutable indexes |

The shared Velox buffered Parquet reader caches only a
Worker-staged COPY file. Each open verifies the full size and SHA-256 under
the current task's read allowance, including a warm hit. The cache separates
tenants and authorized staging commands. Within that scope it binds the
staging root, original source and path, frozen version, size and digest.
Rematerializing the same authorized object in another private directory
under that root can reuse pages. A cancelled task cannot continue through
a hit. Unpinned files bypass page reuse.

Whole-file Iceberg Parquet scans of an exact S3 version without delete
dependencies can reuse RAM ranges from 4 KiB through 8 MiB. Each request
reserves its full range against the original task allowance. A hit requires
a successful HEAD for that same version and size using the current task's
provider credentials and deadline. No additional bytes outside the
requested range are fetched. Other versioned reads, including Paimon merge
groups, Iceberg equality deletes and OSS, continue through the original
provider for every range.

With the SSD tier enabled, ranges up to 8 MiB minus 32 bytes fit a Velox
record including its SHA-256 integrity header. The Worker zero-pads the
local record to a 4 KiB boundary. Larger eligible ranges stay in RAM.
Keep the SSD directory on trusted local storage because its pages contain
plaintext. The Worker creates the directory with mode `0700`. An existing
directory must belong to the Worker account and deny group and other
access. Keep its parent under administrative control.

To reuse saved records across a clean restart, set a positive checkpoint
interval and retain the same directory, capacity and shard count. A miss
reads the original version. A loaded record with a bad checksum or range
identity fails the read and is removed from the cache index. A later task
needs its own admission to read that range again. Cache persistence is
best effort. Eviction, a lost checkpoint or an abrupt stop can leave a
range cold.

Workers that build or read immutable search artifacts require the Native cache
to be enabled and a writable artifact path with a separate budget. Each Worker
process must own its artifact-cache directory; sharing one directory between
processes fails the Native ownership lock. This local content-addressed cache is
rebuildable. The durable index remains in storage. A cache entry binds the
admitted task tenant, object URI, SHA-256 and storage authority. Versioned
reads also bind the original object receipt. Different tenants and different
physical keys therefore occupy distinct files even for identical bytes.
Parsed indexes use these scoped local paths. When concurrent tasks ask for
the same index, one task loads it. Waiting tasks check their own deadline
and cancellation state every 50 ms while blocked. Cancelling a
waiter leaves the loader and its memory reservation intact.

Set `worker.native.cache.artifact-tenant-bytes` between zero and
`worker.native.cache.artifact-bytes`. Each tenant shares one allowance
across all its tasks on that Worker. Resident files, pending downloads and
files awaiting confirmed cleanup count against it. A tighter limit requires
an admitted tenant. When a tenant reaches its limit, only that tenant's
unpinned files can make room for another download. The Worker can still
evict unpinned files across tenants under global pressure. This ceiling
does not reserve space or limit parsed index RAM or Velox scan pages.
The Worker advertises the effective per-tenant ceiling when it registers.
The Coordinator checks this limit before assigning training pages or
issuing a new managed Blob preparation. Pinned objects and active fills
can reduce available space at execution time.

Use a dedicated empty directory on first deployment. Warm restarts recover
tenant usage from opaque file names and enforce both limits before serving
requests. Reducing a limit can remove local cached copies during startup.
The first access still checks file contents against the authorized object.

The query profile attributes verified artifact hits, completed fills, evictions
and admission rejections to the task attempt that triggered each event.
A cold miss exceeding the remaining read grant is rejected before eviction.
A verified hit can still be served when the read grant is exhausted. These
counters cover the immutable object files under `worker.native.cache.artifact-path`.
Velox RAM and SSD page activity and parsed index reuse are outside this scope.

## worker.registration

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.registration.max-attempts` | int | `5` | Maximum number of registration attempts to the coordinator |
| `worker.registration.initial-backoff` | duration | `"1s"` | Initial backoff duration for registration retry |
| `worker.registration.max-backoff` | duration | `"30s"` | Maximum backoff duration for registration retry |

## worker.cdc

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.cdc.enabled` | bool | `true` | Enable CDC (Change Data Capture) processing on this worker |
| `worker.cdc.kafka.bootstrap-servers` | string | — | Kafka bootstrap servers for bounded Worker-JVM CDC ingestion. When absent, the Worker starts without a JVM CDC backend and logs `worker_cdc_backend_unconfigured` |
| `worker.cdc.kafka.properties.*` | string | — | Additional Kafka consumer properties such as security/TLS settings. `bootstrap.servers`, `topic`, `group.id`, and `enable.auto.commit=false` are pinned by the Worker |

## worker.internal-auth-secret

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.internal-auth-secret` | string | — | Shared secret for the `X-Internal-Auth` header between Coordinator and Worker. Must be identical on all nodes |

---

For [verified multipart training exports](security.md#verified-multipart-training-exports), set
`worker.task.file-custody.coordinator-tls-port` to the enrolled Coordinator port. A Worker without
the private transport rejects the task before it opens a provider upload.

## FileSpace storage credentials

The Worker requires no PostgreSQL driver or database credentials for
directory paging. The PostgreSQL snapshot reader used to verify directory
publication runs only in the integration tests.

Volume/Stage file access uses the Worker's `ObjectStoreAccessorFactory`, separately
from the governed FILE-column settings below. FileSpace currently supports LOCAL
and S3; governed FILE-column OSS support does not enable OSS FileSpace transfers.

An empty S3 profile credential map uses the supplied AWS credential provider, or
the SDK default chain for the process-owned factory. An explicit map must contain
`access-key-id` and `secret-access-key`; `session-token` is optional. Incomplete
maps and unsupported keys, including `role-arn`, fail with `FILE_STORAGE_UNAVAILABLE`.
Configure workload roles through the supplied/default credential provider.
Coordinator-issued descriptors remain credential-free; explicit credentials are
accepted only inside the Worker secret boundary.

Each backend provider caches by the complete immutable storage profile, including root,
endpoint, options and credentials. Changing a secret or session token allocates a
distinct client and presigner. Cached resources live until the owning file endpoint
closes; injected credential providers remain caller-owned.

The factory accepts a list of `ObjectStoreAccessorProvider` instances for embedded
assembly and takes ownership after validating unique backend types. Default
assembly installs the filesystem and S3 providers. The S3 provider exposes injected
AWS credentials only through a non-owning SDK view, so closing its clients and
presigners cannot close the caller's provider. Its separate default chain is owned
and closed once.

S3 FileSpace deletion uses exact immutable version IDs, or an ETag condition on
the standard AWS endpoint. Custom endpoints require immutable versions by default.
Embedded assembly may supply an exact inventory of custom endpoints qualified to
enforce conditional DELETE; this inventory is not accepted from access descriptors.
The pinned MinIO release silently ignores DELETE `If-Match` and therefore cannot
delete mutable versions through default assembly. Such requests fail with
`FILE_STORAGE_UNAVAILABLE` before DELETE. There is no unconditional retry.

## worker.ai

AI execution is disabled by default. Enabling it requires both an explicit
authorization policy and at least one exact, versioned model descriptor. There
is no implicit localhost model and no JVM-system-property credential fallback.

Task admission uses the complete canonical task attempt, not only a query/task
name. Cancellation revokes new provider sends and wakes concurrency waiters;
it does not retire physical attempts, erase resource evidence or acknowledge
remote inference termination. Retirement follows actual joined task cleanup.
The response grant bounds retained entity bytes. The canonical report separately
records observed delivered bytes, including a rejected chunk; these can exceed
the retention grant in a failed/cancelled report. Successful completion cannot
hide a rejected response chunk. These are kernel resource counters, not LLM
token, cost or billing statistics.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.ai.authorization.mode` | string | `deny` | `deny` or the built-in `authenticated` admission policy |
| `worker.ai.authorization.allowed-models` | CSV | empty | Exact SQL-visible model names allowed on this worker |
| `worker.ai.authorization.allowed-capabilities` | CSV | empty | Exact capability IDs such as `inference:chat` |
| `worker.ai.authorization.granted-permissions` | CSV | empty | Permissions available to trusted task identities; built-ins require `AI_MODEL_USAGE`, and any non-text modality additionally requires `AI_MEDIA_EGRESS` |
| `worker.ai.authorization.max-batch-size` | int | `128` | Worker admission ceiling for one model invocation |
| `worker.ai.authorization.max-input-bytes` | long | `8388608` | Aggregate input-byte ceiling for one invocation |
| `worker.ai.models.<id>.name` | string | `<id>` | Exact SQL/provider model name; use this field when the name contains `/`, `:` or `.` |
| `worker.ai.models.<id>.provider` | string | — | Exact wire dialect: `openai-compatible` (chat/embedding/rerank), `openai-responses` (text/image/document), `openai-transcription` (audio multipart), or `qwen` (Model Studio text chat) |
| `worker.ai.models.<id>.provider-model` | string | — | Exact upstream provider model identifier; never inferred from the SQL-visible name |
| `worker.ai.models.<id>.version` | string | — | Immutable, exact model/config version used in dispatch and audit |
| `worker.ai.models.<id>.provider-revision-sha256` | string | — | Operator-supplied digest of an immutable upstream revision, encoded as 64 lowercase hexadecimal characters. The model signature includes this digest. |
| `worker.ai.models.<id>.generated-embedding-reuse` | bool | `false` | Allow [exact generated-column batch reuse](../sql-reference/functions/ai-functions.md#backfill-operations) on this Worker. Requires a deterministic embedding capability and `provider-revision-sha256`. |
| `worker.ai.models.<id>.endpoint` | URI | — | Absolute HTTP(S) endpoint without URI user-info, query, or fragment; Responses and transcription require their exact canonical paths |
| `worker.ai.models.<id>.secret-reference` | string | — | Opaque secret reference. The standard Worker includes the ENV provider for `env://VARIABLE`. Other schemes require an installed `SecretProviderFactory`. |
| `worker.ai.models.<id>.authentication` | string | `bearer` | `bearer` requires `secret-reference`; `none` forbids it and is intended only for explicitly trusted endpoints |
| `worker.ai.models.<id>.capabilities` | CSV | — | `inference`, `embedding`, `reranking`, or `multimodal`; binary modalities require the governed FILE loader and their matching explicit provider dialect |
| `worker.ai.models.<id>.modalities` | CSV | `text` | Exact accepted modalities. Chat: `text,image`; Responses: subset of `text,image,document`; transcription: exactly `text,audio` |
| `worker.ai.models.<id>.max-batch-size` | int | `16` | Provider batch limit (`32` for embedding-only models); transcription requires `1` |
| `worker.ai.models.<id>.max-requests-per-second` | double | `10` | Local provider admission rate |
| `worker.ai.models.<id>.timeout-seconds` | int | `30` | Per-request provider timeout |
| `worker.ai.models.<id>.max-input-tokens` | long | — | Required per-request input-token constraint in the signed descriptor; not a usage counter or local tokenizer guarantee |
| `worker.ai.models.<id>.max-output-tokens` | long | — | Required positive limit for inference/multimodal models; optional zero for non-generative models |
| `worker.ai.models.<id>.max-media-bytes` | long | — | Required positive limit for multimodal models; optional zero for text-only models |
| `worker.ai.models.<id>.max-concurrency` | int | — | Required positive per-worker upstream concurrency limit |
| `worker.ai.models.<id>.max-provider-items-per-task` | long | — | Required positive cumulative logical input-item limit per exact task attempt and model |
| `worker.ai.models.<id>.max-provider-attempts-per-task` | long | — | Required positive cumulative application HTTP-send limit, including failed retries |
| `worker.ai.models.<id>.authorization.egress-hosts` | CSV | empty | Exact external hosts a blob-capable model may reach (wildcard prefix `*.` supported). Empty denies every remote endpoint; loopback is always allowed |
| `worker.ai.models.<id>.max-request-bytes` | long | — | Required positive limit on one fully encoded request entity |
| `worker.ai.models.<id>.max-response-bytes` | long | — | Required positive limit on one received response entity before accumulation |
| `worker.ai.models.<id>.embedding-dimension` | int | — | Required positive dimension when `embedding` is declared |
| `worker.ai.models.<id>.query-prefix` | string | empty | Prefix only for explicit `QUERY` embedding purpose, regardless of batch size |
| `worker.ai.models.<id>.document-prefix` | string | empty | Prefix only for explicit `DOCUMENT` embedding purpose, regardless of batch size; `RAW` is unchanged |
| `worker.ai.models.<id>.enabled` | bool | `true` | Publishes or suppresses this descriptor at startup |

For Qwen, select `provider: qwen`, `capabilities: inference`, and `modalities: text`.
Set `provider-model` to the deployed Model Studio identifier, for example `qwen-plus`.
Use the HTTPS endpoint for your workspace and region, including the complete
`/compatible-mode/v1/chat/completions` path. Supply the Model Studio API key via
the model's `secret-reference`. The same task budgets and model-version checks
apply to each HTTP request. [Model Studio HTTP reference](https://www.alibabacloud.com/help/en/model-studio/qwen-api-via-openai-chat-completions)

### worker.file

Shared FILE storage is configured once under `worker.file`, independently of AI
function configuration. The governed FILE runtime is disabled when `storage-backend` is absent or blank,
so ordinary and text-only AI Workers do not require object-storage configuration.
Enabling FILE, or configuring a model with a multimodal capability that requires
governed blob loading, requires complete configuration for the selected `s3`,
`local` or `oss` backend. Missing or invalid required settings fail the corresponding Worker
storage consumer initialization. Workers resolving the same FILE references must share
the published namespace and capability secret. Local staging is per Worker and
may be ephemeral; published objects must be persistent and content addressed.
S3 credentials use the AWS SDK default chain. OSS uses `OSS_ACCESS_KEY_ID`,
`OSS_ACCESS_KEY_SECRET` and optional `OSS_SESSION_TOKEN` from the official SDK
environment provider; this provider snapshots environment credentials at startup.
Environment-token rotation requires a Worker restart before expiry. Static access
keys are not accepted as YAML FILE configuration. Embedded applications may supply
a refreshing official OSS `CredentialsProvider` directly to the provider.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.file.storage-backend` | string | — | ID of the installed FILE `BlobStorageFactory`. The standard Worker includes `s3`, `local` and `oss`. Unknown IDs, duplicate factories and invalid backend settings fail function registration |
| `worker.file.storage.local.root` | path | — | Required for `local`: persistent administrator-controlled object root. Workers resolving the same FILE references must share this filesystem namespace. The COPY stage listener still requires managed S3 |
| `worker.file.storage-staging-root` | path | — | Required Worker-local bounded staging directory; incomplete writes are never published and abandoned files are age/count scavenged |
| `worker.file.capability-secret-reference` | string | — | Required external secret reference resolved at startup. The value must be canonical base64 decoding to at least 32 bytes and must be identical across Workers; it is never persisted locally |
| `worker.file.storage.s3.bucket` | string | — | Required durable bucket shared by the Worker fleet |
| `worker.file.storage.s3.region` | string | — | Required signing/service region |
| `worker.file.storage.s3.endpoint` | HTTPS origin | AWS regional endpoint | Optional S3-compatible endpoint. User-info, query, fragment and non-root paths are rejected |
| `worker.file.storage.s3.prefix` | string | `pangrova/ai-files` | Tenant-partitioned object prefix; `..` and absolute prefixes are rejected |
| `worker.file.storage.s3.sse` | string | — | Required `AES256` or `aws:kms`; publication fails when HEAD does not prove the selected encryption |
| `worker.file.storage.s3.kms-key-id` | string | — | Required for `aws:kms`; aliases are rejected because returned object metadata cannot prove alias identity |
| `worker.file.storage.s3.expected-bucket-owner` | string | empty | Optional AWS account owner guard for governed S3; required by the private exact managed FILE route. Preserved on supported object and multipart operations |
| `worker.file.storage.s3.path-style-access` | bool | `false` | Enable only for an S3-compatible service that requires path-style addressing |
| `worker.file.storage.oss.bucket` | string | — | Required for OSS: dedicated bucket that has never enabled versioning; enabled and suspended versioning are rejected before PUT |
| `worker.file.storage.oss.region` | string | — | Required OSS signing region, for example `cn-hangzhou` |
| `worker.file.storage.oss.endpoint` | HTTPS origin | — | Required OSS origin; credentials, path, query and fragment are rejected |
| `worker.file.storage.oss.prefix` | string | `pangrova/ai-files` | Canonical relative object prefix; absolute paths, dot segments and repeated separators are rejected |
| `worker.file.storage.oss.sse` | string | — | Required `AES256` or `KMS`; HEAD/GET must prove the configured policy |
| `worker.file.storage.oss.kms-key-id` | string | empty | Exact key id required for `KMS`; must be empty for `AES256` |
| `worker.file.storage.oss.path-style-access` | bool | `false` | Select OSS path-style addressing when required by the configured deployment |
| `worker.file.storage.oss.connect-timeout-ms` | long | `5000` | Positive connect timeout, at most Integer.MAX_VALUE milliseconds |
| `worker.file.storage.oss.read-timeout-ms` | long | `20000` | Positive socket read timeout with the same limit; not a total operation deadline |
| `worker.file.stage-import.max-bytes` | long | `5368709120` | Independent Stage storage transfer ceiling, not a model input limit; actual Worker resource grants may lower the admitted size |
| `worker.file.stage-import.allowed-mime-types` | CSV | binary, images, PDF, text, CSV, JSON, audio, MP4 | Storage import MIME policy; unknown extensions use `application/octet-stream` |

Managed Stage imports do not invoke an inference provider. They pin each external
source version and stream to a private, grant-accounted local draft. The Worker
selects its filesystem provider from the admitted storage profile. A sealed
Stage entry is verified with a version-specific HEAD (including zero-byte
objects and any recorded ETag); every subsequent range addresses that same
version. A verified managed copy can be reused without reopening the external
source. A provider without exact historical reads cannot stage a new object.
This does not broaden the source schemes accepted by the coordinator. For
files at least 8 MiB, the shared S3 backend uses separately admitted multipart
parts with SHA-256, conditional completion, and exact durable incomplete-upload
receipts. Both source reads and whole-object verification are bounded ranges;
the private draft uses disk proportional to the source size, not heap. The
initial transfer deadline is ten minutes. Configure sufficient Worker spill
capacity and network throughput for the declared maximum. Empty FILE content
has one canonical SHA-256 identity and still requires an exact historical source
stat and managed publication check. An older inconsistent receipt remains held,
not normalized into a verified object. The Worker checks its admitted owner and
wall deadline at the source stat, durable prepared receipt, publication and
readback boundaries; an already acknowledged transfer retains its original
custody receipt even if the owner can no longer enter the next phase.

Use a managed bucket policy that enforces conditional object creation and
prevents out-of-band overwrite or expiration of live governed FILE content.
An incomplete-multipart lifecycle rule may clean up unacknowledged provider
initiation only; it is not an authority to delete completed objects or table
snapshot dependencies. Exact acknowledged incomplete upload handles are
reconciled by the execution owner before retry or terminal cancellation.
After an ambiguous S3 abort response, only a new exact `ListParts` observation
of `NoSuchUpload` for the same upload ID, object key and bucket/owner may settle
that incomplete-upload receipt. Permission failures, generic not-found
responses, a still-present upload and an uncertain probe remain held. Closed
upload evidence never proves absence or deletion of completed FILE content.

SQL file spaces discover their own `ObjectStoreAccessorProvider` implementations.
The separately linked private Native OSS qualification can use an operator-owned
absolute PEM trust bundle via the Worker process environment
`PANGROVA_NATIVE_OSS_CA_BUNDLE`. Unset selects the normal transport CA store.
This does not activate public OSS Native I/O or accept task-supplied trust;
certificate and hostname verification remain mandatory.

For Native S3 exact-version reads and conditional creates, the Worker
can add an operator-controlled PEM root bundle through
`PANGROVA_NATIVE_S3_CA_BUNDLE`. Use an absolute path to a regular file
of at most 1 MiB. The first S3 client loads it for the process. Restart
the Worker to rotate these roots. An unset variable preserves system trust.
The scoped SDK client and the range reader both verify the server name
and certificate. Catalog and query options cannot supply this path.

The standard Worker installs LOCAL, S3 and OSS file-space accessors through the
shared filesystem SPI. The current governed COPY stage listener still requires
its managed S3 cohort; ordinary FILE access or an OSS Blob factory does not
qualify the private exact Stage producer. Duplicate file-space backend types
fail initialization; an uninstalled type fails on access. Real cloud and
production format qualification remain separate.

The S3 key is derived directly from tenant scope and SHA-256; reads issue an
exact GET and never list a bucket or prefix. PUT uses `If-None-Match: *`, then
HEAD verifies size, SHA-256 metadata, SSE mode and KMS key. Bucket lifecycle
policy owns durable retention; Worker cleanup applies only to unpublished local
staging files.

### worker.ai.file

AI FILE function limits and HTTPS import policy are independent from shared
storage. These options do not select a provider or change the Stage transfer
ceiling.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `worker.ai.file.max-bytes` | long | `67108864` | Worker media-function FILE ceiling; task/model media grants may lower it |
| `worker.ai.file.allowed-mime-types` | CSV | images, PDF, text, audio, MP4 | Model-function media MIME allowlist |
| `worker.ai.file.url.allowed-hosts` | CSV | empty | Exact HTTPS import host allowlist; empty disables URL import |
| `worker.ai.file.url.connect-timeout-ms` | long | `5000` | HTTPS import connect timeout |
| `worker.ai.file.url.read-timeout-ms` | long | `30000` | HTTPS import read timeout |
| `worker.ai.file.url.max-wire-bytes` | long | `67108864` | Maximum compressed/on-wire import bytes |
| `worker.ai.file.url.max-decoded-bytes` | long | `67108864` | Maximum decoded import bytes |
| `worker.ai.file.url.max-connections` | int | `256` | Hard maximum connections in the shared HTTPS import pool |
| `worker.ai.file.url.max-connections-per-route` | int | `32` | Hard maximum concurrent connections to one allowlisted host |
| `worker.ai.file.url.connection-ttl-ms` | long | `60000` | Maximum lifetime of a pooled connection before re-establishment |
| `worker.ai.file.url.idle-eviction-ms` | long | `30000` | Idle time after which a pooled connection is evicted |

Example:

```yaml
worker:
  file:
    storage-backend: "s3"
    storage-staging-root: "/var/lib/pangrova/ai-file-staging"
    capability-secret-reference: "env://PANGROVA_FILE_CAPABILITY_KEY_BASE64"
    storage:
      s3:
        bucket: "pangrova-governed-files"
        region: "us-east-1"
        prefix: "production/ai-files"
        sse: "aws:kms"
        kms-key-id: "arn:aws:kms:us-east-1:123456789012:key/uuid"
        expected-bucket-owner: "123456789012"
  ai:
    authorization:
      mode: authenticated
      allowed-models: "gpt-4o-mini,text-embedding-3-small,gpt-4o-transcribe"
      allowed-capabilities: "inference:gpt-4o-mini,embedding:text-embedding-3-small,multimodal:gpt-4o-transcribe"
      # AI_MEDIA_EGRESS is mandatory for every non-text modality.
      granted-permissions: "AI_MODEL_USAGE,AI_MEDIA_EGRESS"
    models:
      chat:
        name: "gpt-4o-mini"
        provider: "openai-compatible"
        provider-model: "gpt-4o-mini-2026-08-01"
        version: "2026-08-01"
        endpoint: "https://api.example/v1/chat/completions"
        secret-reference: "env://PANGROVA_CHAT_API_KEY"
        capabilities: "inference"
        modalities: "text"
        max-input-tokens: 128000
        max-output-tokens: 16384
        max-media-bytes: 0
        max-concurrency: 8
        max-provider-items-per-task: 10000
        max-provider-attempts-per-task: 40000
        max-request-bytes: 1048576
        max-response-bytes: 1048576
      embedding:
        name: "text-embedding-3-small"
        provider: "openai-compatible"
        provider-model: "text-embedding-3-small"
        version: "3"
        endpoint: "https://api.example/v1/embeddings"
        secret-reference: "env://PANGROVA_EMBEDDING_API_KEY"
        capabilities: "embedding"
        embedding-dimension: 1536
        max-input-tokens: 8191
        max-concurrency: 16
        max-provider-items-per-task: 100000
        max-provider-attempts-per-task: 400000
        max-request-bytes: 1048576
        max-response-bytes: 8388608
      documents:
        provider: "openai-responses"
        provider-model: "gpt-4o-2026-08-01"
        version: "2026-08-01"
        endpoint: "https://api.example/v1/responses"
        secret-reference: "env://PANGROVA_RESPONSES_API_KEY"
        capabilities: "multimodal"
        modalities: "text,image,document"
        authorization:
          egress-hosts: "api.example"
        max-media-bytes: 16777216
        max-input-tokens: 128000
        max-output-tokens: 16384
        max-concurrency: 8
        max-provider-items-per-task: 10000
        max-provider-attempts-per-task: 40000
        max-request-bytes: 25165824
        max-response-bytes: 1048576
      transcription:
        provider: "openai-transcription"
        provider-model: "gpt-4o-transcribe"
        version: "2026-08-01"
        endpoint: "https://api.example/v1/audio/transcriptions"
        secret-reference: "env://PANGROVA_TRANSCRIPTION_API_KEY"
        capabilities: "multimodal"
        modalities: "text,audio"
        authorization:
          egress-hosts: "api.example"
        max-batch-size: 1
        max-media-bytes: 26214400
        max-input-tokens: 128000
        max-output-tokens: 16384
        max-concurrency: 4
        max-provider-items-per-task: 10000
        max-provider-attempts-per-task: 40000
        max-request-bytes: 28311552
        max-response-bytes: 1048576
```

See [AI Functions](../sql-reference/functions/ai-functions.md) for details.

---

## JVM Sizing Guide

Size the complete process, not only the JVM heap and data cache:

| Component | Setting | Notes |
|-----------|---------|-------|
| JVM heap | `-Xmx` | Java task/control state and connector SDK allocations |
| Java direct memory | `-XX:MaxDirectMemorySize` | Java Arrow and network buffers; not a cap on all C++ allocations |
| Native execution | `worker.memory.budget-bytes` | Native operator allocations, including joins, sorts, and aggregations |
| Velox RAM cache | `worker.native.cache.memory-bytes` | Additional data-cache budget when enabled |
| Native Flight service | `worker.shuffle.service.retention-bytes` and `transit-bytes` | Reservations charged to the node pool and shared memory arbitrator |

Keep combined peak resident memory, JVM overhead, thread stacks, and operating-system
headroom within the host or container limit. `worker.memory.node-bytes` is a shared
accounting ceiling, not another pool to add to its already-accounted reservations.
The heap/direct/cache sum alone omits Native execution and is not a safe sizing
formula. Measure the enabled paths and workload before setting production budgets.

Recommended JVM flags: `-XX:+UseG1GC`, `-XX:+ExitOnOutOfMemoryError`,
`-XX:+HeapDumpOnOutOfMemoryError`, `-Dfile.encoding=UTF-8`,
`-Duser.timezone=UTC`, `-Djava.net.preferIPv4Stack=true`.

The Worker and Coordinator launch scripts always add the JDK module access required
by Arrow direct buffers and Netty channels (`java.nio` and `sun.nio.ch`). This
also applies when `PANGROVA_JAVA_OPTS` replaces the configured JVM sizing options;
otherwise a Native write can fail on its first Arrow IPC batch under JDK 17.

**See Also:** [Configuration model](index.md), [Coordinator](coordinator.md), [Quick Reference](reference.md)

LOCAL object mutation and multipart durability use the
[Filesystem provider protocol](../architecture/file-storage.md). Providers cooperate
across JVMs on the same host; this does not qualify network filesystems. Before
upgrading LOCAL writers, drain or abort existing multipart sessions and deploy a
consistent writer cohort. Legacy unbound sessions cannot complete. An uncertain
completion must not be replayed over a later writer; inspect the published object
and start a new authorized upload when needed.

Task retention is handled by the Worker task registry cleanup owner. The retention sweep runs
every `min(60, worker.task.result-retention-seconds)` seconds; cleanup occurs on a sweep after
the retention age is exceeded. This setting does not extend result authorization deadlines
or impose a new timeout on running tasks. Resource release must succeed before registry removal.
The timer is closed with the task subsystem, including partial bootstrap failure.
The registry also owns per-query live task membership, so a terminal transition retires that
query's execution-owner fence without scanning every tracked task.
Terminal truth comes from the task state transition table alone: drain, cleanup, admission
sealing and executor release all read it, so a state with no declared successor is terminal
everywhere and an undeclared state fails fast instead of being treated as terminal.

### External connector plugins

`connector.plugin-directory` is an optional local path. Each immediate subdirectory
contains the provider JAR and its dependency JARs. The role discovers these
alongside its bundled providers at startup. Install the matching plugin version
in each role that will execute the connector. [Plugin layout and lifecycle](../architecture/connectors.md#23-connector-plugin-deployment-and-lifetime)
