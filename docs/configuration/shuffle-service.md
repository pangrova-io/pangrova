---
title: "External Shuffle Service"
description: "Strict YAML configuration for the durable REMOTE shuffle service"
---

# External Shuffle Service

The durable shuffle service is a separate Java process started by
`bin/pangrova-shuffle.sh`. It stores shuffle partitions as immutable objects in
S3-compatible storage, records publication evidence in MetaServer, serves partition reads
over mutual TLS, and advertises half-open partition ranges to Coordinators and Workers.

The service reads one strict YAML file (default `$PANGROVA_CONF_DIR/shuffle.yml`, overridable
with `--config`). Unknown or repeated keys fail startup. For a repeated key the diagnostic
reports the line and column of the second occurrence and omits the source values. Configuration is not merged with the Coordinator or Worker YAML, and the
`PANGROVA_*` dot-path overrides used by those processes do not apply here.

```bash
bin/pangrova-shuffle.sh --config /etc/pangrova/shuffle.yml
bin/pangrova-shuffle.sh --config /etc/pangrova/shuffle.yml --daemon
```

Use REMOTE mode only when every participant agrees:

- `coordinator.shuffle.mode=REMOTE` with `coordinator.shuffle.provider=pangrova`
- `coordinator.shuffle.endpoints` set to one or more advertised `host:port` values, or
  `coordinator.shuffle.provider.pangrova.endpoints`
- `coordinator.transport.tls.*` and `coordinator.shuffle.tls.server-identity` configured
- `worker.shuffle.mode=REMOTE` and matching Worker TLS configuration on every Worker
- A nonzero `worker.copy.task-tls-port` on each participating Worker and the shared
  internal task-control secret on the Coordinator and Workers
- A deployed shuffle service with MetaServer, an S3-compatible bucket, and the capability
  secret file

`BROADCAST` exchange is not supported in REMOTE mode.

## Minimal example

```yaml
server:
  port: 9090
  advertised-host: "shuffle-0.shuffle.internal"
  tls-identity: "shuffle-0.shuffle.internal"

meta:
  # Supply the exact active routes and this process's enrolled mTLS identity.
  host: meta.internal
  port: 8443
  tls-identity: meta.internal
  cluster-incarnation: cluster-incarnation
  group-id: root
  custody-epoch: 1
  custody-revision: 96
  custody-authority-epoch: 1
  execution-epoch: 1
  execution-revision: 74
  execution-authority-epoch: 1
  actor-id: shuffle-1
  process-incarnation: shuffle-process-1
  enrollment-revision: 119
  request-timeout-ms: 5000

object-storage:
  bucket: pangrova-shuffle
  prefix: shuffle
  region: us-east-1

security:
  certificate-chain-path: /etc/pangrova-shuffle/tls/tls.crt
  private-key-path: /etc/pangrova-shuffle/tls/tls.key
  root-ca-path: /etc/pangrova-shuffle/tls/ca.crt
  capability-secret-path: /etc/pangrova-shuffle/secrets/capability/secret
  coordinator-tls-identities:
    - "coordinator.internal"
```

Shuffle data access goes through the filesystem provider's versioned namespace.
The standalone Shuffle JAR includes the S3 runtime. For multi-object cleanup,
the provider sends the `Content-MD5` checksum of the `DeleteObjects` XML body.
The service verifies stored objects separately using SHA-256.
Every metadata HEAD includes the listed version ID. If the endpoint omits
the version header for the literal `null` slot, the provider requests one
version with the full object key as its prefix. The result must identify the
same key and its current `null` version, without a delete marker. A missing
header for any immutable version or a conflicting version stops recovery.
The deployed S3 cohort must support single-attempt conditional creation with a
server-verified SHA-256, exact-version metadata, and paged version and
delete-marker enumeration. A lost write acknowledgement is ambiguous: the
reservation remains the recovery authority. Cleanup starts each bounded page
at the beginning of the retired prefix and deletes the listed version IDs
only after the existing writer-drain fence. An S3 suspended bucket's literal
`null` slot is covered by that whole-prefix fence; it is not an immutable
version for reclaiming individual live objects. Unsupported backends are
not translated to S3 or to key-only deletes. Set a custom endpoint explicitly
in the Shuffle configuration. If ambient AWS SDK settings select a different
endpoint from the declared namespace, the service rejects that route before
storage I/O.

### Publication and object ownership

The service binds the declared object namespace to its Shuffle scope. It reserves
a write window before sending data to object storage and publishes the inventory
only after recording the successful writes. An unanswered PUT leaves the
reservation protected for recovery. The current object alone cannot prove the
outcome of a previous write.

Use the S3-compatible conditional-create protocol for Shuffle. Native OSS
Shuffle remains unavailable pending terminal reconciliation, read-pin
integration and real-cloud qualification.

## server

| Key | Type | Default | Description |
|---|---|---|---|
| `server.port` | int | required | gRPC listener port, 1–65535 |
| `server.advertised-host` | string | required | Hostname published to Coordinators and Workers |
| `server.tls-identity` | string | required | Expected certificate DNS identity for this process |
| `server.endpoints` | list | one endpoint derived from the values above | Advertised partition routes; when omitted, the service advertises `advertised-host`, `port`, `tls-identity`, `partition-start=0`, and `partition-end=-1` |

Each endpoint has the following shape:

```yaml
server:
  endpoints:
    - host: "shuffle-0.shuffle.internal"
      port: 9090
      tls-identity: "shuffle-0.shuffle.internal"
      partition-start: 0
      partition-end: 8
    - host: "shuffle-1.shuffle.internal"
      port: 9090
      tls-identity: "shuffle-1.shuffle.internal"
      partition-start: 8
      partition-end: 16
```

| Endpoint key | Rule |
|---|---|
| `host` | Non-blank; reachable by Coordinators and Workers |
| `port` | 1–65535 |
| `tls-identity` | Non-blank; must match the served certificate identity |
| `partition-start` | `>= 0` |
| `partition-end` | `-1` (expand to the allocation size) or strictly greater than `partition-start` |

A non-empty explicit endpoint list must cover the partitions used by the deployment.
Overlapping ranges are a deployment error even though each entry is individually valid.

## meta

Root must first provision and activate `system/execution-owner/v1`. Provision
`system/shuffle-custody/v1` with positive record and byte limits in that same
group and complete its recovery. Budget for the live inventory, immutable pages,
allocation indexes and retained operation receipts. Enroll the Shuffle process
with the SHA-256 fingerprint of its mTLS leaf certificate, the Shuffle role,
the custody authority epoch and only the custody scope. Copy the actual active
routes and enrollment revision into the YAML. The example numbers are illustrative.

| Key | Required value |
|---|---|
| `meta.host`, `meta.port`, `meta.tls-identity` | MetaServer user endpoint and certificate identity |
| `meta.cluster-incarnation`, `meta.group-id` | Exact UTF-8 identifiers of the selected cluster and group |
| `meta.custody-epoch`, `meta.custody-revision`, `meta.custody-authority-epoch` | Owner epoch, directory revision and authority epoch of the custody route |
| `meta.execution-epoch`, `meta.execution-revision`, `meta.execution-authority-epoch` | Corresponding values of the execution route |
| `meta.actor-id`, `meta.process-incarnation`, `meta.enrollment-revision` | Enrolled identity and original enrollment revision for the service leaf |
| `meta.request-timeout-ms` | Positive request timeout in milliseconds, at most 2147483647 |

The service uses `security.certificate-chain-path` and `security.private-key-path`
for MetaServer client authentication. The trust bundle at `security.root-ca-path`
must cover the MetaServer endpoint and incoming peers. A stale route, a revoked
actor or a different object namespace prevents the service from starting.
Refresh the configuration from Root after any change to the selected epochs or
process credentials. Missing or stale execution ownership blocks publication.

The service submits each custody change once. After a lost response it asks
MetaServer for the receipt matching the original operation ID and intent digest.
A missing receipt leaves the change unresolved because the original commit may
still finish. Do not resubmit it. Capacity exhaustion also stops the operation.
Check both the signed Root log retention budget and the custody state budget.
Staged pages consume log space even when a later revision check rejects publication.

Start the service and bind its object namespace before admitting remote
Shuffle queries. For each remote task cohort the Coordinator reserves every
Worker window, then publishes the sealed attempts under the original SQL
admission. A Worker needs a matching entry in this publication and an active
window with the same seal. A partial set of reservations cannot authorize a
send. The service can read recovery evidence but cannot issue Worker tasks.

Include the Coordinator's evidence pages in the custody budget. A query can
retain up to 128 task issuances and 128 allocation records. A resumable read
also needs its original checkpoint of at most 64 KiB. A replacement
Coordinator must present the same tenant, principal, explicit request key
and request fingerprint to resume that read. Observing a finalized partition
does not authorize dispatch. The replacement cannot resend a predecessor's
task or change an issued partition range or deadline.

An ordinary read with an explicit key and no selected SQL session freezes
its recovery deadline at the earlier of the query timeout and the retention
deadline, measured from the original query creation. Each RPC still obeys
its own transport limit and the current owner's lease. A retry never renews
the original admission. Recovery requires a fresh authenticated request,
a positive MetaServer recovery observation and a successful conditional
claim on the expired execution. The Coordinator rechecks the original
snapshot, deployment, plan and access policy before dispatch. The signed
Worker selection distinguishes source scans from exchange consumers.
A successor can issue only an unissued exchange consumer with no file splits.
After all task exits and window releases, the successor seals the execution
and publishes its terminal event against the original acceptance. History
retains both the initial owner and the terminal successor.

Read admission pins the selected publication in MetaServer. Keep clocks synchronized
so the service can stop using an authorization before its expiry.

A finalized partition with at most 256 batches carries its index in the
publication receipt. For larger partitions the receipt contains a directory of
immutable object pages with up to 4,096 entries each. Reads seek by output
sequence, verify the fetched page and decode at most 256 entries at a time.
MetaServer is used for stream admission, timed authority renewal and pin release.

Each producer stream reuses its locally verified task capability until it changes
or expires. One MetaServer transaction checks the live execution owner, scope,
allocation and attempt, then reserves the producer's object prefix. A reservation
admits up to 128 distinct batches over at most one second. The writer stops
using the window 50 ms early for clock uncertainty. Object PUTs run outside
transactions. One publication transaction rechecks the live fences, publishes
the ordered inventory as a group and consumes the reservation. The stream
flushes its last group before acknowledging the producer's half-close.
For unexpected stream failures, Worker logs record
`remote_shuffle_producer_failed` with the shuffle ID, task ID and gRPC status
before the error crosses the JNI boundary.

An unconfirmed object PUT surfaces immediately to the write stream when the SDK
reports failure. The SDK performs a single attempt for each PUT. Its reservation
protects the object prefix through the configured call deadline plus 60 seconds
for drain. Cleanup closes new admission, waits for protected writes and records
the prefix for compensation before deleting objects. Exact expired reservations
survive allocation removal. A confirmed late PUT settles its reservation
without restoring publication authority. An explicit S3 `NoSuchBucket`
response to the single PUT attempt proves that write stopped. The service
settles its exact manifest reservation or closes the producer window after
the worker handling the write exits. An S3 `412 PreconditionFailed` or
`409 ConditionalRequestConflict` response also confirms the conditional PUT
stopped. Other conflict codes and lost responses keep the reservation pending.
Before publishing a replay, the
service reads the existing object and verifies its length and SHA-256. A
failed read or content mismatch prevents publication and retains the existing
object. New manifest objects carry their
write reservation UUID in S3 user metadata. The cleanup service reads that
metadata on the listed object version before deleting it and settles only the matching reservation
for that object key. An older object without this metadata leaves the reservation
pending until the writer acknowledges its own PUT. The service retires the periodic
sweep for each prefix after a complete sweep claimed with all its reservations
settled. The original cleanup receipt retains its handoff flag even after the
last prefix converges. Any PUT
with an unknown outcome keeps the prefix scheduled for compensation. Writers
for different stages of the same query share the scope lock. Each allocation
serializes its batch sequence and producer-winner updates.

MetaServer seals Shuffle admission on the execution anchor before terminal
cleanup starts. A live owner observation must include the seal state.
Once sealed, the service rejects new data reads and writes and stops renewing
data access. Existing read pins and write reservations can still settle.
The current owner can obtain cleanup access while in-flight I/O drains,
without extending any data grant. When the seal reports an existing scope,
the owner must finish cleanup before retiring the execution anchor.
A successor can recover cleanup
access after acquiring the durable anchor. If cleanup already finished, the
service returns the original revocation token, convergence time and handoff
flag to the live owner without deleting anything again. The token identifies
the execution that first closed admission. A delayed reply cannot retire a
successor's state. The scope and its allocations stay closed to new data
access during recovery. After a first registration loses its reply, only the
terminal MetaServer seal can confirm that no scope exists. A service lookup
that fails or finds no row cannot confirm cleanup.
The gRPC cleanup endpoint runs on a separate bounded executor with at most
two workers, capped by `limits.io-threads`. Its admission queue uses
`limits.max-queued-operations`. Object listing and deletion can occupy those
workers while task registration, exchange reads and writes use the I/O pool.
Cleanup checks read pins and outstanding write reservations against the
authoritative scope revision before claiming a lease. A concurrent inventory
change invalidates the claim.
The Coordinator holds allocation and publication state per query and drops that state after the service acknowledges cleanup.

## object-storage

| Key | Type | Default | Description |
|---|---|---|---|
| `object-storage.bucket` | string | required | Bucket for partition payloads and manifests |
| `object-storage.prefix` | string | `pangrova/shuffle` | Object-key prefix; leading and trailing slashes are removed |
| `object-storage.region` | string | `us-east-1` | S3 region |
| `object-storage.endpoint` | URI | none | Custom S3 endpoint for MinIO or compatible services |
| `object-storage.path-style-access` | bool | `false` | Enable path-style addressing (required by MinIO) |
| `object-storage.replication-enabled` | bool | `false` | Declare that the bucket replicates objects across regions or zones |
| `object-storage.api-call-timeout-seconds` | int | `120` | Total per-call timeout; must be positive |
| `object-storage.api-call-attempt-timeout-seconds` | int | `45` | Per-attempt timeout; must be positive and no greater than the total timeout |

The Shuffle Service requires a general purpose S3 bucket or compatible storage
with strongly consistent version listing. MetaServer authorizes the exact sealed
shuffle prefix and the cleanup lease. Within that prefix, cleanup lists object
versions and delete markers, including hidden versions of unpublished uploads
and manifest nodes. It deletes each entry by its key and version ID, including
the literal `null` version in unversioned and suspended buckets. After deleting
a truncated page, cleanup renews the lease and lists from the start of the
prefix. A per-version deletion error, including a retention hold, keeps cleanup
pending for recovery. The batch inventory stays off the cleanup read path.
[ListObjectVersions](https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListObjectVersions.html) · [DeleteObjects](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjects.html)

Grant the Shuffle Service principal `s3:ListBucketVersions` on the bucket ARN,
restricted by `s3:prefix` to the configured Shuffle namespace. Grant
`s3:GetObjectVersion` and `s3:DeleteObjectVersion` on object ARNs in that
namespace in addition to its ordinary read and write permissions. Catalog and
query principals use their own permissions.

Enabling replication does not by itself establish a recovery guarantee; the deployment must
verify that required objects are readable from the surviving location.

## security

| Key | Type | Default | Description |
|---|---|---|---|
| `security.certificate-chain-path` | path | required | PEM certificate chain served by the process |
| `security.private-key-path` | path | required | PEM private key |
| `security.root-ca-path` | path | required | Root CA used to verify peers |
| `security.capability-secret-path` | path | required | File containing the HMAC capability secret shared with the Coordinator |
| `security.capability-ttl-seconds` | int | `3600` | Access-capability lifetime; must be positive |
| `security.coordinator-tls-identities` | list | required | Non-empty allowlist of Coordinator certificate identities |

All peers use mutual TLS. The advertised host and TLS identity must match the certificate;
an identity mismatch fails the read or registration path rather than falling back to an
unverified connection.

For managed Iceberg reads, the Coordinator reserves a separate execution window
for each original stage and physical partition. The Worker checks the signed
task against the actual client certificate and asks MetaServer to confirm the
current execution owner, Worker registration, issued partition and read grant.
Every partition in the cohort must be recorded before dispatch. A missing
approval, an expired lease or a changed certificate prevents admission.
An issuance record alone does not grant restart or replay rights.

Set the capability lifetime at least as long as the longest task timeout for queries that use remote Shuffle. A Worker verifies that its read capability covers the task deadline before admitting the task. The default task timeout is five minutes.
Task-scoped issuance and renewal verify the exact allocation and live owner in the same transaction that extends the durable expiry. Worker renewal also checks the previous signed capability before opening that transaction.

## limits

| Key | Type | Default | Constraint |
|---|---|---|---|
| `limits.max-chunk-bytes` | int | `1048576` (1 MiB) | Positive |
| `limits.max-batch-bytes` | int | `268435456` (256 MiB) | At least `max-chunk-bytes` |
| `limits.max-inflight-bytes` | int | `805306368` (768 MiB) | At least three times `max-batch-bytes` |
| `limits.max-write-streams` | int | `64` | Positive |
| `limits.io-threads` | int | `32` | Positive |
| `limits.max-queued-operations` | int | `1024` | At least `max-write-streams` |

The `limits` section is optional; defaults apply when it is absent. Values are validated as
exact 32-bit integers.

Open reads share a separate in-memory index allowance of the smaller of 64 MiB
and `limits.max-inflight-bytes`. The allowance covers cached directories and
pages plus decoded entries retained while a client pauses. A rejected read
releases its object pin before responding with `RESOURCE_EXHAUSTED`.

## Validation summary

- The root document accepts only `server`, `meta`, `object-storage`, `security`, and
  `limits`.
- `server`, `meta`, `object-storage`, and `security` are required.
- Unknown keys, wrong scalar types, empty credential lists, and invalid ranges fail startup
  with the offending key.
- The password is read from the configured file; do not place passwords in YAML.
- Certificates, keys, and the capability secret are mounted files, not configuration values.

**See also:** [Coordinator configuration](coordinator.md#coordinatorshuffle),
[Worker configuration](worker.md#workershuffle),
[Distributed architecture](../architecture/distributed.md)
