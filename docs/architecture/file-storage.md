---
title: "File and Blob Storage"
description: "Filesystem artifact ownership, blob transfer, and file-plane status"
---

# File metadata and filesystem ownership

Physical I/O belongs to `pangrova-filesystem`; domain control belongs to its caller.
The parent contains api/local/s3/oss artifacts and supplies no runtime JAR.

The filesystem API is the shared provider SPI boundary. Storage operations, exact
object identity, streaming and resource lifetime belong to its contracts; S3 and
OSS are distinct providers, not interchangeable URI aliases. SQL planning, catalog
control, FILE/Blob, Dataset and index code must not instantiate provider SDK clients.
An official table-format FileIO is an adapter boundary, not a reason to duplicate
provider routing or transfer logic in format operations. Iceberg prefix listing
uses the shared filesystem provider SPI; its official SDK FileIO retains logical
key deletion, which is not the same contract as physical deletion of a selected
object version. The scoped Iceberg format adapter uses provider-owned SDK client construction and
shared listing. Worker COPY uses provider-neutral exact revision and transfer
contracts. Shuffle uses a separate lifecycle-scoped versioned object namespace contract;
exact object-version reclaim and fenced whole-namespace retirement remain
distinct. The repository test rejects downstream raw SDK clients. Native SDK headers remain
confined to Native provider adapters.

| Artifact | Owns | Boundary |
|---|---|---|
| `pangrova-filesystem-api` | Blob/object transfer, locations, multipart receipts, presigned URLs and immutable storage profiles | Common/JDK only; no SPI, persistence, runtime or cloud SDK |
| `pangrova-filesystem-local` | Confined LOCAL transfer, byte-derived receipts, durable multipart state and mutation locks | Filesystem API/Common only |
| `pangrova-filesystem-s3` | S3 transfer, publication, cancellation, owned clients and presigners | Filesystem API/Common plus S3 SDK |
| `pangrova-filesystem-oss` | OSS governed FILE publication and isolated versioned object-transfer SPI | Filesystem API/Common plus OSS SDK; Native and cloud end-to-end qualification remains pending |
| `pangrova-file` | Namespace definitions, grants, authorization, URL issuance, directory refresh and Worker HTTP client | Compiles against Filesystem and Security contracts. Jackson handles the signed descriptor in the implementation; the File API can be loaded on its own contract classpath. |
| `pangrova-persistence-file-api` | File space/profile revision, directory attempts and COPY claim/admission ports | Control-plane contracts; no JDBC, backend SDK or Worker dependency |
| `pangrova-persistence-file-postgresql` | File PostgreSQL implementations | Implements File persistence contracts; Security authority gates are supplied by `pangrova-persistence-security-postgresql`; initialization remains in `pangrova-schema-migrations` |

`pangrova-file` publishes a single artifact. Server composition supplies its Worker HTTP
client and audit writer. `file.access` owns signed grant and URL issuance;
`file.directory` owns refresh orchestration. The Worker acknowledges storage operations
and HTTP response writes using its own audit writer. A grant and an acknowledged
operation may occur on different hosts and at different times.

Object transfer types live in `org.pangrova.filesystem.api.object`, profiles in
`org.pangrova.filesystem.api.profile`, domain File contracts in `org.pangrova.file.api`,
and stores in `org.pangrova.persistence.file.{api,postgresql}`. Retired package names have
no forwarding classes. Applications and connector plugins must rebuild against
the same contract/artifact cohort and use its actual provider descriptors. Other domain stores are still being migrated into Persistence.

FileSpaceType now belongs to File API. File-specific RBAC grant matching belongs to the
built-in Security Policy provider, so Security API does not depend back on File API.
Shared FileSpaceLayout and CopySourceEndpointPolicy validation keeps control-plane admission
and Worker enforcement consistent without introducing a dependency on a storage implementation.

Directory refresh depends on `FileDirectoryIndex`, injected by the application.
The PostgreSQL implementation owns scan attempts, page checkpoints, captured
Stage-definition checks and terminal publication. Core authorizes the scan and requests
Worker listing pages without opening file bytes. A different metadata provider
must preserve the same attempt fencing and publication semantics. Relational
directory scans still use their separate execution component.

Worker file endpoints consume Filesystem API and signed File access descriptors, not
File Persistence API or PostgreSQL. The control-plane service resolves the current profile
revision and validates the namespace root before signing; Worker verifies the signature
before selecting the backend. The unused Worker registry resolver has been removed.

Worker file endpoints consume Filesystem API. Its `ObjectStoreAccessorProvider` contract
lets the host select and own independent backend providers without SDK types in
the factory signature. The filesystem artifact owns confined LOCAL transfer and
multipart staging; the S3 artifact owns S3 transfer, response cancellation, SDK
clients and presigners. Providers have no Worker, File Core or Persistence JDBC dependency.
Worker retains HTTP authorization/deadlines and its directory execution component.

Each provider caches by the complete immutable profile, including credentials and
options. Delimiter-containing fields cannot collide, and a rotated secret or token
cannot reuse an earlier client or presigner. Invalid explicit S3 credentials fail
before use. The host stops active reads and closes every owned provider; each
provider closes its resources and preserves cleanup failure on repeated calls.
SDK clients receive a credential view that delegates resolution without exposing
close. The S3 provider closes its owned default chain once; injected credentials
remain caller-owned, including after clients and presigners have been allocated.

LOCAL mutation receipts describe the caller's sealed candidate bytes, even if a
concurrent writer replaces the published object before the method returns.
Conditional deletion holds the mutation lease through version comparison and delete.
Providers sharing canonical parent directories cooperate across overlapping roots,
classloaders and JVMs on the same host. JVM admission is acquired before opening the
OS lock channel; closing a waiting channel must not release another holder's lock.
Durability requires working file/directory force, atomic publication and advisory
locks. These tests do not qualify network filesystems or non-cooperating writers.

Multipart staging binds the upload id to the exact object key in a durable private
marker. Completion consumes that marker before publication. If publication or cleanup
has an uncertain outcome, completion cannot be replayed over a later writer. Abort
cannot resurrect parts and concurrent abort is idempotent. Private staging, mutation
lock and draft paths are hidden from object access/listing. Part names are locale
independent so another worker JVM can resume them.

**LOCAL upgrade:** drain or abort existing multipart sessions and deploy a consistent
writer cohort. Legacy unbound sessions fail closed; they cannot be completed by the
new provider. Ordinary object bytes retain their format. Do not mix old writers
that ignore the mutation protocol with the new cohort.

S3 deletion pins an immutable version ID where available. For unversioned or
mutable `null` versions, the standard AWS endpoint uses an exact ETag `If-Match`
condition; missing identity fails before DELETE. Custom endpoints are version-only
by default. A host can pass an exact endpoint inventory qualified to enforce
conditional DELETE to the S3 provider. This is local assembly policy, not a field
accepted from an access ticket. The pinned MinIO release ignores this condition,
so mutable-version deletion there fails before DELETE and preserves replacements.
The protocol fixture verifies the qualified path but does not qualify a real AWS
or other cloud deployment. See the official
[conditional-delete semantics](https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html).

`pangrova-filesystem-api` has a separate content-publication contract used by governed
FILE values. Its LOCAL, S3 and OSS implementations do not grant Volume/Stage
access or provide directory metadata. In particular, OSS governed FILE support
does not implement OSS FileSpace transfer, COPY source admission or managed
storage. Those paths require their own authority, immutable-version and transfer
contracts.

Metadata provider tests live with the JDBC artifact and apply the canonical migrations
through the shared test kit. Object-transfer tests live with their physical provider;
Worker retains the cross-resource multipart renewal and HTTP expiry tests, using
public accessors rather than private SDK-stream classes. Cross-provider authority tests stay with the domain
that supplies the other provider, while Coordinator and integration tests retain
the production assembly and HTTP/SQL paths. Filesystem API tests load every API class using only its own output and Common.
SPI and Persistence API have separate exhaustive contract-classpath tests; no provider
URLs are filtered out of a larger runtime classpath.

## Private OSS addressing qualification

OSS CNAME is a bucket-bound custom DNS origin, not a virtual-hosted or path-style
alias. The private typed route keeps the legacy boolean field for old wire
consumers; an explicit mode must agree with it. The old path/virtual exact scope
digest retains the v1 framing byte for byte. CNAME alone uses a distinct v2 mode
and literal HTTPS DNS origin, rejecting IPs and single-label endpoints that the
official Java V2 SDK can otherwise reinterpret as path-style. Credential rotation
does not alter any of these scope identities. The shared filesystem OSS provider
and scoped Native component use their official SDK mode setting, without
constructing a second provider URL in a caller. Paimon metadata remains gated for
CNAME until its pinned format SDK supports and qualifies the corresponding route.
No Native public execution, catalog dispatch, data retention or write/GC gate is
opened by this component qualification.

## Reservation-addressed immutable object writes

Both providers use the filesystem SPI's single-pass exact upload window for
reservation-addressed PUTs. S3 conditional immutable creation uses the same
window but retains its separate atomic precondition and version-specific
verification. The bounded window borrows the stream, prevents SDK mark/replay,
and requires complete consumption before an acknowledgement is accepted.
The pinned AWS SDK 2.44.4 local protocol regression transfers 96 MiB in a
64 MiB heap and checks complete wire content, single submission, and ownership;
an independent TLS request exercises the same non-replay contract. These
component proofs are not real-cloud or distributed Native qualification.

A versioned object PUT is not a compare-and-set. The shared filesystem
`putReservedRevision` SPI requires an independently durable, never-reused physical
key and a consumed single-submit permit before dispatch. Its receipt identifies
only the version acknowledged by that PUT. Uncertain outcomes remain held for
reconciliation; neither latest HEAD nor matching content authorizes resubmission
or reclaim of an unacknowledged version.

The OSS implementation sends the declared borrowed byte window once through the
bounded, non-replayable filesystem stream. It accepts only the documented
PutObject success status and an unambiguous immutable version and encryption
acknowledgement. When a specific KMS key is required, its proof comes from a HEAD
of the authored version, never the current key. A short source cannot produce a
receipt. This transfer contract keeps SDK mark/reset behavior from retaining the
entire source on the heap. The pinned SDK/TLS test exercises 96 MiB using a 64 MiB
JVM heap and a streaming sink, but does not qualify actual cloud throughput.

OSS
[PutObject](https://www.alibabacloud.com/help/en/oss/developer-reference/putobject)
and
[CompleteMultipartUpload](https://www.alibabacloud.com/help/en/oss/developer-reference/completemultipartupload)
ignore the overwrite-forbid condition when bucket versioning is enabled or
suspended. Therefore S3 conditional-create semantics must not be mapped to an OSS
versioned bucket. Native's existing content-addressed staging paths can be reused
by another attempt and do not establish a durable single-submit permit. The Native
OSS write route remains disabled.

The shared multipart transfer manifest validates the contiguous acknowledged
part numbers, provider ETags and exact total length before any completion
request on either S3 or OSS. Both providers consume single-pass borrowed part
windows and suppress hidden retries of initiation, part, completion and abort;
explicit reconciliation/retry belongs to the caller's lifecycle. A completed
object is not reported until the original completion identity and total size
are confirmed. S3's older unversioned ETag-conditioned cohort remains distinct:
a versionless acknowledgement cannot be promoted to a later immutable version
observed by HEAD. Neither an unacknowledged operation nor a successful abort
alone proves durable publication or reader drain.

Large multipart publication must additionally retain the original upload ID and
the ordered part receipts (length, expected digest and provider ETag), fence
completion to one durable permit, and retain only its original immutable version
acknowledgement. UploadPart can replace an earlier part with the same number; an
ETag is not a SHA-256 proof of those bytes. Completion can proceed after a client
disconnect and the completed upload ID then ceases to exist. Neither latest HEAD,
a missing upload ID, a retry of completion, nor abort of an unknown result proves
the original outcome. Recovery must retain unresolved ownership until the exact
generation and accepted lifecycle are proved. The generic multipart transfer SPI
does not by itself supply this durable Native publication authority.

## Stage import retention foundation

A copy-to-managed import freezes explicit source paths with their exact provider
version IDs, independently of ETags and checksums. The durable manifest owns
its tenant, Stage incarnation/revision, storage-profile incarnation/revision,
approved managed backend and destination table identity. Worker preparation
uses an exact owner and a single-use opaque ticket; the database retains only
the ticket digest. Prepared content identities remain held until actual readback,
Worker exit and the physical table commit can be reconciled.

The child write's immutable row-emission and query identity are retained before
dispatch. Ordinary query and redo cleanup cannot remove that evidence before
the import associates an accepted snapshot or establishes an unpublished abort.
An accepted append retains the parent snapshot's known content roots together
with its new roots. This is internal retention groundwork, not a physical deletion
permit or a public Stage import availability claim. Legacy and unknown writers
must remain held until their complete references are proved.

Managed-source query tasks retain exact accepted snapshot roots with durable
network issuance. An individual task's verified physical exit does not release
the source while the execution may issue further participants. Original
issuance cannot be retired while its exact reader is undrained. Recovery checks
the durable root ledger before confirming exit, even if an earlier version
cached a drain confirmation. Lost historical issuance remains an explicit hold,
not proof of cleanup. These are positive retention facts, not a physical GC
permission or a completeness claim for legacy readers.

## Current status and gaps

The durable design keeps five layers separate: Volume/Stage naming and governance,
FILE references, directory projection, storage version, and table snapshot. Before
Native DIRECTORY is connected, the following constraints must hold:

1. Directory queries pin an immutable generation/manifest; they do not bind a Worker
   or control-database long transaction to each query.
2. Short-lived authorization, long-running task ownership, and storage version remain
   separate; authorization renewal cannot silently resolve another path or object
   generation.
3. Upload recovery depends on durable sessions, idempotent results, and UNKNOWN
   reconciliation; a client-held signed token does not give the server a recovery log.
4. Governance, retention, and GC use stable identity; directory completeness, table
   commit success, and byte retention are proven separately.

Metadata ownership is modeled as three independent dimensions: storage ownership
(`MANAGED`/`EXTERNAL`/`FORMAT_OWNED`), retention root
(`VOLUME_ENTRY`/`TABLE_SNAPSHOT`/`COLLECTION`/`TEMP_RESULT`/`BACKUP`/`HOLD`/`IN_FLIGHT`),
and version assurance (`RETAINED`/`PINNED`/`OBSERVED`). Reproducible collection and
backup tasks accept only `RETAINED`; `PINNED` can be used when source loss is
acceptable; `OBSERVED` cannot claim strong time travel. A path is a name, never
identity, authorization, or version.

Production qualification remains incomplete: Native DIRECTORY execution,
billion-entry directory publication, 100 GiB transfer, PB-scale data, and Linux
production qualification have not been accepted. Component tests and results from
different source snapshots must not be combined into a final passing gate.

See [Volume and Stage file access](../getting-started/catalogs/volumes-stages-files.md)
for operations and current qualification limits, and
[Worker configuration](../configuration/worker.md#filespace-storage-credentials)
for credential ownership and cache lifetime.
