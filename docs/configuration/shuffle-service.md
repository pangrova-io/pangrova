---
title: "External Shuffle Service"
description: "Strict YAML configuration for the durable REMOTE shuffle service"
---

# External Shuffle Service

The durable shuffle service is a separate Java process started by
`bin/pangrova-shuffle.sh`. It stores shuffle partitions as immutable objects in
S3-compatible storage, records publication evidence in PostgreSQL, serves partition reads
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
- A deployed shuffle service with PostgreSQL, an S3-compatible bucket, and the capability
  secret file

`BROADCAST` exchange is not supported in REMOTE mode.

## Minimal example

```yaml
server:
  port: 9090
  advertised-host: "shuffle-0.shuffle.internal"
  tls-identity: "shuffle-0.shuffle.internal"

database:
  jdbc-url: "jdbc:postgresql://postgres:5432/pangrova_meta"
  username: pangrova
  password-file: /etc/pangrova-shuffle/secrets/db/password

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

### Reservation-addressed publication (internal, not a backend switch)

The private V16 schema separates a logical shuffle key from an unshared physical
PUT. Each PUT is issued once under its allocation incarnation, reservation and
submission IDs outside legacy shuffle prefixes. The submission retains the
issuing query and writer fence even after the reservation or allocation is gone. Only the version returned by that PUT can be
acknowledged. Verification reads that historical version in bounded ranges
and checks the admitted size and SHA-256 before a PostgreSQL compare-and-set
publishes one backend pointer. This pointer is not a batch commit, manifest,
read capability, or cleanup authorization.

An unanswered PUT is not retried at the same key, attributed using current HEAD,
or reclaimed based on the absence of a logical pointer. Submissions remain in
the ledger after allocation expiry; unresolved entries need positive
provider-specific disposition. V17 hands tracked, acknowledged revisions to exact
reclamation only on a durably sealed, drained terminal cleanup. The submitting
writer must have settled and every registered verifier must have exited. A
verifier left behind by a dead process blocks deletion; elapsed time, an
unanswered PUT, or a pre-V17 untracked receipt is not a substitute. The storage
adapter must confirm historical version absence before reclamation is recorded.
The public cleanup receipt reports logical scope convergence. Its
`uncertain_write_handoff` flag applies to legacy prefix compensation only:
a false value is not evidence of reclaimed reservation-addressed bytes. That
evidence belongs to the private exact-revision ledger.

Existing S3 configurations still use their qualified conditional-create protocol. Native OSS Shuffle is not selectable:
terminal orphan reconciliation, read-pin integration and real-cloud qualification
are required first.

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

## database

| Key | Type | Default | Description |
|---|---|---|---|
| `database.jdbc-url` | string | required | Must start with `jdbc:postgresql:` |
| `database.username` | string | required | PostgreSQL user |
| `database.password-file` | path | required | File containing the database password; mount it as a secret |
| `database.maximum-pool-size` | int | `32` | Connection-pool size; must be positive |

The service shares the Coordinator's authority database. Apply the metadata
migrations, including `V120__execution_read_windows.sql`, before starting it.
The metadata chain must land in the `public` schema: the independently owned
Shuffle migrations and the service's own statements reference the fixed
identities `public.execution_anchor` and `public.execution_read_window`. The
service checks both identities before it applies any of its own migrations and
refuses to start, naming what is missing, when either is absent.
This release initializes the Shuffle schema through `V12__uncertain_write_acknowledgements.sql`.
Use an empty Shuffle schema and object prefix for the new deployment.
Use the permissions required by the Shuffle schema and grant the service
`SELECT` and the column-level `UPDATE` privilege needed for row locking on
`public.execution_anchor`. Grant `SELECT`, `INSERT`, `UPDATE`, and `DELETE`
on `public.execution_read_window`. [PostgreSQL 16 locking privileges](https://www.postgresql.org/docs/16/sql-select.html)

Each active read obtains up to one second of authority from PostgreSQL. The
read admission transaction loads the requested partition's publication receipt
and installs the object pin. Other published partitions are left out of that
read. The service measures elapsed monotonic and wall-clock time from before
the grant request and stops using it 50 ms early. Over a window the database
clock must advance by less than that margin beyond the reader's elapsed time.
Keep host clocks disciplined with time synchronization that slews adjustments.

A finalized partition with at most 256 batches carries its index in the
publication receipt. For larger partitions the receipt contains a directory of
immutable object pages with up to 4,096 entries each. Reads seek by output
sequence, verify the fetched page and decode at most 256 entries at a time.
PostgreSQL is used for stream admission, timed authority renewal and pin release.

Each producer stream reuses its locally verified task capability until it changes
or expires. One PostgreSQL transaction checks the live execution owner, scope,
allocation and attempt, then reserves the producer's object prefix. A reservation
admits up to 128 distinct batches over at most one second. The writer stops
using the window 50 ms early for clock uncertainty. Object PUTs run outside
transactions. One publication transaction rechecks the live fences, publishes
the ordered inventory as a group and consumes the reservation. The stream
flushes its last group before acknowledging the producer's half-close.
For unexpected stream failures, Worker logs record
`remote_shuffle_producer_failed` with the shuffle ID, task ID and gRPC status
before the error crosses the JNI boundary.

The PostgreSQL/MinIO regression verifies the same eight authorization and
inventory statements for one batch, 32 batches and 128 chunks within a single
write window. The read regression observes zero Shuffle SQL statements while
checking admitted frames and reading the finalized manifest page and payload.
Window opening, renewal, close and recovery have separate database accounting.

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
sweep after a complete sweep claimed with all reservations settled. Any PUT
with an unknown outcome keeps the prefix scheduled for compensation. Writers
for different stages of the same query share the scope lock. Each allocation
serializes its batch sequence and producer-winner updates.

When terminal cleanup closes the scope, the current execution owner can renew
cleanup access while in-flight I/O drains. A successor can recover cleanup
access after acquiring the durable anchor. The scope and its allocations stay
closed to new data access during recovery.
The gRPC cleanup endpoint runs on a separate bounded executor with at most
two workers, capped by `limits.io-threads`. Its admission queue uses
`limits.max-queued-operations`. Object listing and deletion can occupy those
workers while task registration, exchange reads and writes use the I/O pool.
Fetching a page of sealed shuffle IDs renews its cleanup lease in the same
PostgreSQL statement.

The cleanup claim checks read pins and write reservations in one PostgreSQL
statement using one database timestamp. Cleanup pages that contain fewer
entries than the page limit complete without another inventory query.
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
with strongly consistent version listing. PostgreSQL authorizes the exact sealed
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

- The root document accepts only `server`, `database`, `object-storage`, `security`, and
  `limits`.
- `server`, `database`, `object-storage`, and `security` are required.
- Unknown keys, wrong scalar types, empty credential lists, and invalid ranges fail startup
  with the offending key.
- The password is read from the configured file; do not place passwords in YAML.
- Certificates, keys, and the capability secret are mounted files, not configuration values.

**See also:** [Coordinator configuration](coordinator.md#coordinatorshuffle),
[Worker configuration](worker.md#workershuffle),
[Distributed architecture](../architecture/distributed.md)
