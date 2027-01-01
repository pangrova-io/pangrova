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
| `pangrova-metastore-file-api` | File space/profile revision, directory attempts, COPY claim/admission and Stage import job/evidence ports | File-only contracts without provider SDK or Worker dependencies |
| `pangrova-metastore-workflow-api` | Cross-domain operations, including Stage import current target and destination base selection | Composes File and Table contracts; no concrete provider dependency |

`pangrova-file` publishes a single artifact. Server composition supplies its Worker HTTP
client and audit writer. `file.access` owns signed grant and URL issuance;
`file.directory` owns refresh orchestration. The Worker acknowledges storage operations
and HTTP response writes using its own audit writer. A grant and an acknowledged
operation may occur on different hosts and at different times.

Object transfer types live in `org.pangrova.filesystem.api.object`, profiles in
`org.pangrova.filesystem.api.profile`, domain File contracts in `org.pangrova.file.api`,
and persistence contracts in `org.pangrova.persistence.file.api`. Retired package names have
no forwarding classes. Applications and connector plugins must rebuild against
the same contract/artifact cohort and use its actual provider descriptors. Other domain stores are still being migrated into Persistence.

FileSpaceType now belongs to File API. File-specific RBAC grant matching belongs to the
built-in Security Policy provider, so Security API does not depend back on File API.
Shared FileSpaceLayout and CopySourceEndpointPolicy validation keeps control-plane admission
and Worker enforcement consistent without introducing a dependency on a storage implementation.

The Coordinator binds `FileDirectoryIndex` to the authenticated subject.
Meta checks the Stage ID, definition revision, profile identity and current
permissions at each refresh step. The Worker lists objects without opening
their contents. Each page advances the digest of the expected continuation.
The new generation becomes visible only after a terminal page and publication.
A failed scan leaves the previous generation intact. A scoped scan replaces
observations only in the selected subtree. A complete snapshot requires an
earlier full scan against the same profile.

Each pending or published generation is limited to 8,192 entries and 16
encoded pages of up to 48 KiB each. Other request and group limits also
apply. A reader admitting a snapshot supplies the stable Stage ID, definition
revision and generation. Meta verifies those conditions and read permissions
in a single view and returns the bounded projection. A reader already holding
that projection can finish without mixing in later changes. A new read must
pass admission again.

The OSS directory integration exercises the official Java SDK, actual Worker
HTTP, Coordinator grant issuance and Meta index publication. An empty
observed page caused by a provider directory marker still advances its opaque
continuation; a scoped refresh replaces only the existing requested directory
observations, and an already-open snapshot reader finishes the prior
generation while a new reader sees the new publication. Listing metadata does
not invent immutable provider versions. The isolated TLS fixture is not live OSS
or cross-host Native qualification.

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
cannot reuse an earlier client or presigner. The S3 accessor checks the complete
profile again when it receives a location or multipart handle, including before
presigning and empty reads. A range read without an immutable S3 version requires
a nonblank ETag on HEAD, sends it in If-Match and checks it on the returned window.
Invalid explicit S3 credentials fail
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
locks. LOCAL, S3 and OSS object-range transfers share the bounded response stream:
each provider-side read consumes at most 64 KiB into the supplied buffer, and early
close releases the owned response or local channel without consuming the rest of
the range.

S3 and OSS listings require an explicit completion flag. A truncated response
must return a nonblank opaque cursor of at most 8,192 characters that differs
from the request cursor. An empty page can still advance the scan. A missing
flag, a contradictory final page, or a repeated cursor fails the scan before
the directory index can publish the page or retire unseen entries.

Coordinator file operations allow 30 seconds for each Worker control response,
including the body. Listing responses are limited to 16 MiB and 1,000 objects.
Other control replies are limited to 64 KiB. The Coordinator validates the
request prefix, unique relative names, lengths and the explicit next cursor
before passing the page to SQL or directory refresh.

LOCAL keyset listing keeps at most one page plus one lookahead key,
prunes directory subtrees whose lexical key interval cannot contribute to that page,
and computes content versions only for returned objects. The continuation key does
not require the previous object to remain present. This avoids rescanning descendants
of completed partitions, but flat directories still require an enumeration per page;
LOCAL is not a distributed object index. These tests do not qualify network filesystems
or non-cooperating writers.

<!-- behaviour: storage.canonical-object-key -->

LOCAL, S3 and OSS use the shared ordered multipart manifest, including its checked
total length, before any completion publication. LOCAL verifies that length and each
part's content receipt against its forced private candidate before the existing
atomic publication boundary. Its persisted staging namespace permits an authorized
ordinary upload to resume through a fresh Worker on the same filesystem using a
still-live session and renewed grant; this is not a cross-host filesystem claim.

Multipart staging binds the upload id to the exact object key in a durable private

<!-- behaviour: storage.canonical-object-key -->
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
access or provide directory metadata. OSS content-addressed Blob reads use the
shared bounded response stream with full SHA-256 verification on the final byte;
a partial close releases the response without claiming complete content verification.
Ordinary OSS FileSpace transfer uses the separate object-accessor SPI, including
qualified component tests for explicit CNAME addressing. Ordinary and
reservation-addressed multipart operations share acknowledgement validation
against the provider's original [initiation](https://www.alibabacloud.com/help/en/oss/developer-reference/initiatemultipartupload)
and [completion](https://www.alibabacloud.com/help/en/oss/developer-reference/completemultipartupload)
responses. Ordinary completion returns metadata after an exact-version HEAD;
reservation-addressed completion returns its original version before the
separate readback stage. A local HTTP integration exercises Coordinator-issued
grants across two independent Worker endpoints, streaming ordinary multipart
writes and exact reads across part boundaries, then confirming incomplete upload
retirement without modifying the completed object. Ordinary incomplete uploads
tracked by their originating Worker now have a dedicated once-per-minute
maintenance loop: no new upload is needed to retire expired parts. Each
cycle scans at most 512 tracked sessions and joins at most eight original
expired upload aborts, retaining failed ones for a later scan. Worker shutdown
first seals synchronous file operations and joins already entered metadata,
upload, part and completion calls through their original returned receipts.
The same operation boundary covers range admission before the separate
streaming read owner takes over. Shutdown then stops the maintenance loop and
joins any entered abort and its absence observation before closing provider
clients. Independent ordinary operations remain concurrent during serving. The original 24-hour absolute upload lifetime and
authorization are unchanged; nonexpired or unknown sessions after process
loss still rely on the existing client or provider lifecycle policy. The
integration uses the official OSS SDK over local TLS, not a real OSS service. OSS governed FILE publication does not by
itself qualify COPY source admission or managed storage; those require their own
durable authority and transfer contracts.

Metadata provider tests live with the JDBC artifact and apply the canonical migrations
through the shared test kit. Object-transfer tests live with their physical provider;
Worker retains the cross-resource multipart renewal and HTTP expiry tests, using
public accessors rather than private SDK-stream classes. Cross-provider authority tests stay with the domain
that supplies the other provider, while Coordinator and integration tests retain
the production assembly and HTTP/SQL paths. Filesystem API tests load every API class using only its own output and Common.
SPI and Persistence API have separate exhaustive contract-classpath tests; no provider
URLs are filtered out of a larger runtime classpath.

## Native object transport checks

On Linux or macOS, configure a development test build with
`PANGROVA_LINK_OSS_READER=ON`. From the configured build directory run

```bash
cmake --build . --target pangrova_s3_multipart_sdk_test pangrova_s3_multipart_archive_test
ctest --no-tests=error --output-on-failure -R '^S3Multipart(Sdk|Archive)Qualification$'
cmake --build . --target pangrova_oss_transport_qualification
cmake --build . --target pangrova_oss_dwio_qualification
```

The S3 tests verify signed multipart requests, completion and abort. The
archive test also reopens the original version through the filesystem ABI.
Iceberg, Paimon and FILE open their signed S3 versions directly through this
ABI. The Lance reader additionally checks the accepted manifest and SDK
authority before handing its version handle to the same range reader.

An ordinary Paimon deletion vector has a different read contract. The Worker
opens the scoped file once through the shared Native filesystem. It keeps the
same local file handle or requires the ETag observed by HEAD on each S3 range
and checks the response identity, size and bounds. Reads are limited to 8 MiB
per call. An ordinary observation carries no historical authority. A retained
deletion vector must use its accepted provider revision and task read grant.
The fixture supplies its private CA to the C++ SDK and sets
`PANGROVA_NATIVE_S3_CA_BUNDLE` for the packaged reader in the child process.
The OSS tests cover signed versioned reads, uploads, readback, cancellation
and retained Iceberg and Paimon Parquet scans. These local TLS tests use
the real SDKs. Cloud permissions and recovery from a lost durable journal
acknowledgement require separate deployment tests.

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

The dedicated never-versioned OSS content-addressed BlobStorage path uses the
official Java V2 SDK for both single immutable publication and larger
multipart blobs. It creates a private disk snapshot and computes one original
SHA-256 plus per-part Content-MD5 in that same bounded pass. Ordinary parts
start at 16 MiB and adapt to the provider's 10,000-part and 5 GiB per-part
limits. The borrowed stream windows are bounded to 64 KiB. Both multipart
initiation and completion request no overwrite; the dedicated bucket's
never-versioned state is checked before each of those operations. Known
incomplete upload sessions are aborted and independently observed absent;
a definitive existing-object conflict must still verify the actual stored
winner. This follows Alibaba's [InitiateMultipartUpload](https://www.alibabacloud.com/help/en/oss/developer-reference/initiatemultipartupload),
[UploadPart](https://www.alibabacloud.com/help/en/oss/developer-reference/uploadpart)
and [CompleteMultipartUpload](https://www.alibabacloud.com/help/en/oss/developer-reference/completemultipartupload)
contracts. Ambiguous initiation without an upload ID or a process loss still
requires the deployment's incomplete-upload lifecycle policy. This does not
enable managed/COPY publication, versioned object retention or any additional
Native OSS capability.

## Private exact Worker source qualification

The private ordinary Iceberg exact-file reader accepts a Worker-enriched
canonical task and split index, not an independently chosen storage setting.
It validates the existing task/attempt/resource authority shape and resolves
one matching catalog and tenant entry, then checks the original version scope
and actual provider. Its owner still supplies the admitted shared byte budget
and task fence. The absolute task deadline is checked before metadata and each
bounded range, including after provider acquisition, after reservation and
before publishing the output position. This does not claim interruption of an
already-entered provider transport before its own bounded timeout. Whole-file
Native artifact materialization and task-file digest verification reserve the
original complete payload in one shared read-budget owner; each joined range
reports its actual returned bytes, and the owner remains active through private
output consumption and the final digest checkpoint. Large contiguous Native
task-file reads also fill the caller's existing payload in joined ranges of at
most 8 MiB under one prospective reservation, reusing the task-owned region
range transfer. Small reads keep their single-call path. Large borrowed
vectors keep ordering and skipped spans but join coalescible windows of at
most 8 MiB and 1024 descriptors; short EOF results retain the original
borrowed-vector semantics. The pinned
[Velox S3 implementation](https://github.com/facebookincubator/velox/blob/v2026.04.17.00/velox/connectors/hive/storage_adapters/s3fs/S3ReadFile.cpp)
allocates a coalesced temporary payload, so bounding each call bounds that
allocation without discarding the within-window coalescing. This may increase
the request count for large vectors; the provider's actual throughput and
request-cost tradeoff still requires measurement. This bounds the individual
backend transfer, not the size of the output already owned by the caller.
Provider closure joins the synchronous reader and preserves the original cleanup failure on repeated close,
rather than reporting a false successful drain. S3 and OSS
historical reads, including the OSS CNAME TLS route, are exercised through the
same private task entry; this does not install a Native DWIO adapter or qualify
actual cloud throughput or public scan admission.

The private catalog-owned Paimon append and retained scan have a combined
protocol regression originally run with Paimon 1.4.1 and the OSS Java V2 SDK, the
shared filesystem provider, actual PostgreSQL reservation and publication
authority, and an isolated HTTPS object fixture. It verifies three partitioned
Parquet publications, original version/readback receipts, same-key later
provider writes, exact historical row and private Worker range reads, and
replay of an already accepted catalog request without another physical PUT.
V215 also enrolls the actual SDK-authored initial schema bytes, physical schema
URI and digest in the same transaction as an empty exclusive catalog head.
The coordinator metadata bootstrap discovers a bundled SDK-free format port,
uses the existing fenced journal to derive the original plan, and calls the
same prepared-publication CAS through the SDK's embedded snapshot callback.
The format connector alone constructs the SDK schema object, canonical
output handle and shared filesystem route. The original SDK qualification
observed retry both after a negative snapshot CAS and after callback
exceptions. The current Paimon 2.1.1 exact-parent writer uses the SDK's
operational zero-retry setting without changing the durable schema declaration;
only the original host journal may replay its sealed request.
The provider receipt for the
initial schema must match the durable declaration in every accepted closure.
The private factory can reopen an enrolled, owner-pinned historical publication
after the host is recreated, without reading a movable metadata pointer or
recreating a revoked owner. The actual OSS TLS/PG regression covers creation,
planning, replay, a competing parent, and retained reads after same-key later
versions. Current Paimon 2.1.1 regression also exercises the private
authoritative host and retained descriptors from three generations through
each isolated S3 and OSS provider fixture with PostgreSQL. These are internal
post-admission coordinator/SDK qualifications, not a public DDL/query,
external catalog adoption, distributed Worker write, Native OSS route or
production cloud qualification.
Iceberg's private issued Worker receipt path uses the same isolated OSS protocol
fixture, including an unacknowledged PUT held without publication or deletion.
Its private append and retained-closure metadata parser also supports Iceberg's
SDK canonical gzip metadata files via one shared, exact-version FileIO route.
Both physical object size and decoded JSON are bounded at 64 MiB; the SDK
metadata writer is sized before creating the candidate output, and the original
physical compressed bytes retain their own size, digest and version receipt.
The gzip integration exercises the original journal/CAS, two publications,
historical rows and replay without a second metadata PUT on the official OSS
SDK and isolated TLS fixture.
The same private SDK coordinator also stages and accepts a nonempty whole-table
replacement of a previously accepted, unpartitioned Iceberg v2 Parquet snapshot.
Its original overwrite handle, parent and SDK winner fragments determine the
new live closure; the existing PostgreSQL pointer CAS and journal decision
preserve all earlier accepted receipts and history. The regression reads the
replacement and both preceding snapshots, recovers the original stage after a
rolled-back database transaction, and refuses a concurrent stale predecessor.
The private issued Worker JVM write adapter uses the same canonical task and
output-handle identity for append and whole-table overwrite, with the original
V156 allocation and opaque receipt bytes unchanged for append. Actual Arrow IPC
batches exercise both SDK Parquet writers and the V196 original ACK adoption
before the same catalog CAS. Only the elected version is published; cancelled
or empty tasks contribute no file, and an unknown PUT acknowledgement remains
unadopted. The nonempty whole-table replacement requirement still applies to
all original winners together. This grants no physical reclamation or public
Native Worker admission.
These are small-scale SDK/protocol and database integration tests, not real OSS
cloud, Native DWIO, distributed runtime, production throughput or GC acceptance.
S3 remains separately qualified by its own provider tests; the file-backed
S3 format integration is not an actual AWS provider-wire qualification.

## Reservation-addressed immutable object writes

<!-- behaviour: storage.reserved-object-write -->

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

For an already opened private artifact spool, the shared
`ReservedObjectTransfer.submitPrepared` checks the reserved length and digest
with 64 KiB scratch, then rewinds that same file for the borrowed single PUT.
The domain's existing durable reservation still owns START, the original ACK,
and confirmation after exact historical readback. Recovery consumes the saved
ACK without repeating the PUT. This is a filesystem component contract; it
does not admit Native OSS artifact publication or authorize physical cleanup.

Iceberg and Paimon catalog-owned reserved object writers share the same physical
target preflight, single exact PUT, and original-version readback operations in
`ReservedObjectTransfer`. The physical operations do not acquire an owner or
combine format-specific state transitions: Iceberg retains its original ACK
before verifying, and Paimon may submit and later verify its durable ACK under a
separate original owner call. Both keep their own catalog membership and
snapshot publication logic. The single shared physical transfer bounds borrowed
input and historical digest reads independently of the table format.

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
generation and accepted lifecycle are proved. The generation page owner checks
the original multipart journal under the page lock before an explicit retry,
expired lease takeover or graph partition reissue. A reservation before the
initiation permit and a confirmed provider abort permit another attempt.
Every other phase, including completion awaiting adoption, fails the page and
job with a reconciliation reason. The original upload and part evidence remains
in PostgreSQL. No new attempt may infer success or delete that evidence.
The generic multipart transfer SPI
does not by itself supply this durable Native publication authority.

## Meta-backed FILE/Stage namespace and authority slice

The Coordinator constructs both the `FileSpaceRegistry` and
`StorageProfileRegistry` from its enrolled Meta runtime. The Rust
MetaServer serves namespace and profile lookups through the typed mTLS
`FileRegistryAuthorityClient`. Its SourceAuthority scope records volume and
stage definitions, renames, drops and immutable storage-profile revisions as
bounded Meta cells. Provider credentials stay Worker-local.

An exact Stage or Volume grant follows the stable file-space ID across
renames. A name in the initial signed ACL can authorize only the first ID
created under that name. A later explicit grant selects the current ID.
The original grant text stays in the audit history. Current checks and
revocations resolve the object's present name. Dropping a space retires
its ID. Reusing the name requires new exact grants. Namespace and wildcard
grants retain their broader scope.

The first occupant, later assignments, ID status and current name index
share the namespace write batch. Rename and drop also advance the ACL
revision. Recovery checks both the current index and the historical
assignment behind each exact grant, including retired objects.

Profile creation uses `createIfAbsent`. A duplicate name leaves the existing
definition and incarnation intact. Recreating a dropped name starts a new
incarnation. Exact reads keep the original incarnation and revision.
URL lookup selects the unique longest matching prefix and rejects ties at
that length. Lookup alone does not authorize an object read.

`SourceAuthorityService.ReadSourceCatalogAcl` also serves FILE/Stage/storage
profile authorization from the same pinned source snapshot. Its
`resolve_tenant_from_principal` mode resolves exactly one current principal
membership when the caller has no tenant claim, and its `file_check` target
evaluates the original privilege hierarchy, namespace cascade, space-kind and
storage-profile scope rules in both the Rust read path and the Java
`SourceCatalogAclView`. Coordinator Meta mode composes
`CoordinatorMetaFileAuthority` (subject tenant resolution and pinned
observation scope) and `CoordinatorMetaFileAccessControl` (FILE/Stage and
storage-profile checks, delegating other domains to the injected authorization
provider) into SQL DDL permission checks, `FileSpaceAccessService`,
`FileSpaceFilesResource`, Volume/Stage/storage-profile tasks,
`StageImportCurrentAuthority` and copy-source read-admission authorization. A
revocation is visible on the next authority read; no PostgreSQL
tenant/role/grant lookup is used for those wired FILE decisions in Meta mode.

The private COPY source API uses the enrolled Coordinator's Meta file
registry. The source row is keyed by execution and staging attempt. It
binds one nonce digest to the principal, tenant, authorization revision,
profile incarnation and revision, exact source URL, managed root and backend
digest. The raw nonce travels only in the private request. Each issue,
redemption and proof attachment checks the active execution fence,
control epoch, caller enrollment, deadline and current profile READ grant
on the same selected snapshot. A new grant cannot revive a revoked ticket.

The Worker redeems before attaching an immutable source version, content
digest and byte count. Exact proof replay is idempotent. A different version
or managed location cannot replace it. A final task inherits the verified
root. Up to 256 private deliveries of the same task can carry distinct
nonces while retaining the original content and scope. Recovery verifies
each derived record against its root. A recovery owner can read the
sealed proof under its strictly newer fence. It cannot issue a new ticket,
start a Worker task or read a mutable source path again.

A Stage host uses this same FILE authority for tenant resolution and
Worker redemption. Even a private exact host with no public client route
must pin the authority while redeeming a ticket or reading its current
source. A client and Worker route with different authorities cannot be
registered together.

The Stage job owner receives its request journal from this same FILE
authority. A single submission of up to 48 KiB carries the original
selection, tenant and principal, Stage ID and timestamp, profile incarnation
and revision, target UUID, physical table identity, deployment, initial Lance
version, managed column and destination mode. The journal rejects oversized
submissions without storing a partial selection. Paged intake uses the
same encoded selection limit. Ordered 128-source prefixes hold a separate
expiry entry and never enter the work queue. The state machine verifies
the full selection digest before activation. After 24 hours it replaces
a remaining draft with a closed ID and removes its expiry entry.

The Meta state machine checks the current Stage and profile, table
generation, catalog, INSERT and source privileges in one view. The initial
head must match the submitted base, including zero for an empty Lance
table. A later head advance on that same source permits a status lookup or
cancellation. Cancellation compares the exact original and the observed row
revision. A lost reply permits an original operation lookup only. Reading
the request requires current access after a restart or a role change.

The Stage resolver looks up the managed Lance declaration by stable
table UUID. It verifies the current head, schema fingerprint and original
tenant before resolving the managed FILE column. It captures the
destination base under the same FILE
subject and ACL revision used for source access. It supplies the logical
table UUID, physical identifier, dataset URI and catalog incarnation and
revision. Meta checks the head and current INSERT privilege together.
A present empty table has version zero. A missing table, revoked subject,
changed generation or changed physical binding produces no base.
The resolver repeats the check before the first child write binding.

The Stage host creates its job store directly from this FILE authority.
A bounded index orders pending imports by publication mode and row
revision. The state machine updates the request and index in one conditional
batch. It checks both references at recovery. Polling returns at most eight
eligible IDs per page. Reading an owned job and committing a HEAD checkpoint
also require the current Coordinator and its original execution fence.

Discovery advances in the canonical request order. The fenced poll returns
the original selection and the next ordinal without retransmitting earlier
HEAD results. The conditional checkpoint rejects a stale revision. Additional
intake pages retain the first admitted table base even when that same table
advances. A different physical identity or an older head is rejected.
The journal retains
immutable version, ETag and byte count for each accepted HEAD. It retains
a rejected HEAD separately and stops the unsealed job on a version or
size mismatch or missing immutable version. A seal records the authoritative
time only after all requested paths match. The request and discovery
prefix share the 64 KiB source record limit. A capacity refusal leaves the
previous prefix intact and cannot authorize a copy.

The private preparation dispatcher journals its original task through the
Stage authority together with a single-use ticket digest. In one conditional
commit Meta checks the current parent fence, sealed manifest, selected
source, Worker process identity, lease, HTTP and TLS endpoints, destination
and preparation limits. It reconstructs the Worker request and compares
its digest with the original admission seal. The journal holds neither
a ticket nor file bytes.

Only the dispatcher receives the bearer. A Worker redeems its ticket once.
A subsequent access checks the redeemed digest, active task, lease, source,
parent and current permissions again. An open attempt blocks a replacement
until Meta retains the matching I/O result or an explicit drain. A receipt
exceeding 12 KiB leaves the attempt unresolved.

For governed copies the Worker records the prepared content digest before
upload. A pending multipart upload keeps its exact ID until the Worker
reports the matching provider resolution. Verification binds the readback
capability to the prepared bytes and original task. Meta holds these
proofs in pages of at most 128 manifest ordinals. Only a fenced owner
can read the capability. Status readers receive a logical phase and, after
verification, the content digest. The final task receipt, successful source
ordinal and closing of the attempt share a single conditional commit.
The parent rebuilds the roster from these records after a restart.

A recovering parent must pass current authorization to read the original
by import and task ID. It uses that exact event and endpoint for drain.
An unresolved write allows a lookup of the same operation only. Reading
an original grants no right to send another HTTP request. Once every
source is confirmed, the parent freezes the child ID, emitted row and SQL
digests and current table version. Starting the child requires this same
version. Meta checks the original Lance journal, accepted reservation,
table generation, elected row count and native manifest before it removes
the job from the pending queue.

For ordinary Lance writes Meta retains the winning task seals and the
selected Worker identity before the external preparation starts. The
transaction object must be acknowledged and verified at its exact object
version before the manifest can start. A verified pair can be sealed once.
The final publication checks the same two references, table UUID, generation,
prior head and original execution. It publishes the head with the corresponding
write receipt. A status lookup after restart resolves the original operation
and does not repeat a started upload. A data file or a sealed pair alone
does not establish a committed table version.

Cancellation alone cannot establish physical drain. An unsealed job can
record an abort under its parent fence before dispatch. After sealing,
the installed publication authority must supply the physical copy, child
write and terminal evidence. File bytes, multipart data and directory pages
stay outside Meta Raft.

## Stage import retention foundation

The application resolver `StageImportCurrentAuthority` belongs to
Coordinator control's file-import domain. It selects the current subject,
Stage/profile revision, destination table identity and managed FILE column
through the authenticated FILE authority. The QUERY host installs
`MetaStagePublication` for a configured governed destination and reads
publication evidence under the fenced Stage parent. A private exact
deployment still requires its own qualified destination and release
evidence. The governed provider cannot open the exact transfer channels.

Stage preparation, cleanup and frozen FILE reads carry the authority epoch
of the Meta execution route. A QUERY host can issue them without holding
the DDL leadership lease. Meta checks that epoch and the parent execution
fence before admitting the original task.

A failed or cancelled child with no write intent can release its parent
only after the original acceptance, matching idempotency entry, terminal
receipt and retired execution ownership agree. Missing evidence or pending
custody keeps the parent fenced.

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

A newly sealed Stage import can additionally record retirement of its own
prepared copy roots when its public job cancelled before any child submission,
no child intent or publication evidence exists, every exact copy attempt has
closed, and every acknowledged multipart transfer has resolved. The fenced abort
transaction records the original manifest, deterministic child identity, owner,
and custody counts together. Prior manifests are not promoted on upgrade, and a
bound or published import does not enter this cohort. The original positive roots
and global unknown fence remain unchanged: retirement of one import's hold
does not establish that a content object is owned by that import, unreferenced
by other snapshots, or eligible for physical deletion.

Managed-source query tasks retain exact accepted snapshot roots with durable
network issuance. An individual task's verified physical exit does not release
the source while the execution may issue further participants. Original
issuance cannot be retired while its exact reader is undrained. Recovery checks
the durable root ledger before confirming exit, even if an earlier version
cached a drain confirmation. Lost historical issuance remains an explicit hold,
not proof of cleanup. These are positive retention facts, not a physical GC
permission or a completeness claim for legacy readers.

The existing typed winner-sidecar reclaim cohort retains distinct facts for
retirement authorization and completion. The original immutable version and
content checksum fence the provider operation; the filesystem SPI returns an
explicit exact-version absence observation (already absent, or confirmed
after the deletion request). Current-owner completion joins every observation
to its original ordered reservation and commits an immutable receipt with
retirement. A generic 404, delete marker, uncertain response or request hash
echo cannot complete it. After a version-specific S3 or OSS deletion loses its
response or returns a server error, the provider can check that exact version
once, without replaying the deletion. Only an explicit version-scoped absence
response completes the receipt; permission denial, owner loss and a still-present
version do not. The existing owner fence also applies throughout
bounded byte verification, immediately before provider mutation and before
accepting the final absence observation. Cancellation stops new I/O and receipt
issuance; an already in-flight request remains subject to exact reconciliation
by a subsequent authorized owner. Pre-upgrade retired batches are not backfilled
with invented receipt evidence. This does not qualify ordinary FILE or snapshot
data for physical GC.

A private materialization retirement can address only the signed S3 metadata
versions under its original tenant and refresh execution root. The serving
catalog route, exact keys, versions, byte lengths and content digests must
match. Each version needs its own entry for one attempt. Recovery uses
`observeRevisionAbsence` to issue an exact version GET without a delete. A
verified object still present leaves the operation pending. An uncertain
response or owner loss supplies no evidence. A membership archive alone
grants no right to delete its data files or shared dependencies.

### Versioned managed object publication boundary

The existing Stage content receipt (V160) proves content identity and holds
that content. The multipart record (V166) retains an upload ID and may retain
an authored version, but does not bind a typed provider, original target key
and routing scope for every physical publication. An old single PUT has no
equivalent original-write receipt. V171/V172 positive snapshot roots are still
logical content roots; they do not identify an exact provider generation by
themselves.

A versioned managed backend must join the following facts. A current-object
HEAD or a content capability cannot establish the original acknowledgement.

1. Bind a reserved physical target to the exact prepared Stage content and owner
   before initiating any payload write. Distinct attempts use distinct physical
   targets, even when their logical content identity is the same.
2. Persist the original typed `ExactObjectRevision` acknowledged by the existing
   filesystem SPI, bound to its reserved target. A multipart producer retains
   its exact upload ID and original completion acknowledgement under the same
   ownership. An unobserved or ambiguous acknowledgement remains held.
3. Verify the acknowledged version, complete byte count and SHA-256 by bounded
   historical reads. Only a verified original acknowledgement can participate
   in the durable per-tenant, per-backend content selection transaction.
4. Resolve future managed reads from the immutable selected receipt, never from
   the current object. Existing content-only governed references keep their
   original interpretation; an exact-revision cohort requires an explicitly
   compatible reference/reader rollout across all emitters and consumers.
   A losing or unresolved attempt retains separate custody facts and is not a
   physical deletion permit.

The `OssManagedRevisionAuthorityTest` uses the existing versioned OSS accessor
through the official SDK and local verified TLS, independent pre-reserved
destinations, bounded historical source and destination reads, and an isolated
PostgreSQL compare-and-set fixture. It establishes one selected original
acknowledgement under concurrent selection; a different content write with no
durable original acknowledgement remains reserved even when metadata is later
visible. The selected historical bytes remain readable after the fixture's
current version advances. The test ledger is not a production schema or
publication authority.

OSS's [conditional multipart completion](https://www.alibabacloud.com/help/en/oss/developer-reference/completemultipartupload)
does not honor overwrite prohibition when versioning is enabled or suspended.
The existing never-versioned governed Blob backend therefore cannot substitute
for this versioned receipt contract.

For single-object exact publication (< 8 MiB), MetaServer reserves the target
with the prepared Stage content. Only a fresh reservation matching the
Worker's proposal permits a PUT. If the Worker exits between the durable
acknowledgement and the task join, MetaServer verifies the previous task's
drain or joined failure and the newly redeemed task in the same conditional
update. The new task receives the original target and exact version for
readback only. A missing or late-only acknowledgement leaves the target held.

The Worker checks the original version's size and SHA-256 before selecting
the winner or confirming an existing selection. The same rule applies to an
acknowledged multipart completion. A successor cannot replace a winner,
repeat completion, or join using a predecessor's ticket. The original
publication ID and ordered predecessor history survive the transfer.

V201 extends the same private authority to multipart publication. It retains
the deterministic part plan, original upload ID, each issued byte window and
its original acknowledgement. An actual drained predecessor can transfer
custody only for a contiguous acknowledged prefix; an unresolved part or
completion remains held. A known original completion may proceed to exact
historical readback without another write. V202 retains a definitive original
late response from its joined in-process producer as evidence only; it
neither revives the owner nor advances an active publication.

The S3 provider implements this same reserved multipart SPI with the official
AWS SDK. The private route requires a declared bucket-owner account, an exact
dedicated prefix and explicit AES256 or a canonical regional KMS key ARN.
The installed factory projects only a standard AWS route; custom compatible
endpoints are not qualified by that projection. Configuration is not live
bucket qualification: issuance still requires enabled versioning, original
acknowledgements and exact historical verification. S3 negotiates full-object
CRC32, checks each originating part's acknowledged CRC32 against its consumed
byte window and submits the CRC32 alongside each original ETag at completion.
The Worker streams the draft in order, including a resumed prefix, and checks
its full SHA-256 before freezing completion. It only sends unacknowledged
windows. The journal retains the immutable completion before the Worker
verifies encryption and SHA-256 of that exact version. Ordinary and reserved S3 abort use the same
bounded original-upload absence observation (AbortMultipartUpload followed by
ListParts); it is not a proof that no completed object exists or a GC permit.
The local official SDK TLS tests establish these transfer contracts and
bounded streaming only, not real AWS cloud, public managed FILE, Native
or accepted child publication.

The private normal active transport uses the same durable Stage task and
original issuance. A read-only multipart proposal does not grant custody;
the Worker validates its target through the filesystem SPI and the Coordinator
rechecks that proposal before admitting it. Completion freezes once, then
returns contiguous immutable original part receipts in pages capped at 128
entries and a conservative 48 KiB wire budget below the existing 64 KiB HTTP
response ceiling. The Worker holds only the bounded SDK-required receipt
manifest, not the media payload, in memory.

V214 completes the private task-close evidence, not a public FILE publication.
The issued Stage preparation explicitly selects governed-content or exact
versioned publication. Its canonical task digest includes that mode. An exact
Worker result carries the selected publication ID and an immutable typed
filesystem revision, never a governed URI or a relational managed-object URI.
The Worker must join both provider owners and its bounded draft before returning
success. The Coordinator verifies the original issued task and current exact
candidate's ACK/readback, then atomically closes that task with an append-only
witness of its candidate, retained CAS winner and exact result digest. The
witness does not mark the governed receipt joined or dispatch a child table
write. A joined unsuccessful attempt cannot invent a successful selection;
an independent Worker replay of the closed successful task uses the retained
proof without reading or writing media.

The private transport tests use independent local Worker processes, the
authenticated Coordinator HTTP resource, MetaServer and the official OSS SDK
over fixture TLS. They cover single PUT, multipart transfer, recovery of a
drained upload and the receipt metadata bound. The isolated OSS fixture
does not change public Stage provider eligibility. This does not qualify real cloud
deployments, Native execution, real large-file workloads, production scheduler
registration, child acceptance or all managed-reference readers. Only the
independently enrolled exact host registers the internal publication resource.
Normal active transport does not expose a remote late-receipt operation.
No new public managed-provider route or physical GC is admitted by these
private proofs.

V220 separates installed Java Stage preparation from the Native capability
inventory. Only a real started private COPY TLS listener with an assembled
managed Stage owner advertises its typed publication mode and nonsecret
backend scope. The current Worker membership retains that pair only for
the original process incarnation, unchanged by heartbeats or refresh; a
different process may explicitly register another configuration. A port-only
registration, including a prior registration with no positive Stage evidence,
does not qualify for Stage preparation.

Both governed and private exact preparation selection require the current
active Worker to advertise the matching mode and backend scope before any
task-journal issuance or Stage nonce. Private exact preparation preserves the
original joined Worker receipt and does not admit the public child write.
A dedicated pure exact root projection and private host assembly reuse the
configured filesystem factory, current typed ObjectLocation and per-task
provider ownership. The isolated OSS and Java endpoint fixtures use MetaServer
membership. Same-revision Native catalogue registration and complete scheduler
integration remain separate hosted gates. No exact public deployment mode, public Stage selection or
physical GC is enabled; the existing governed product path remains distinct.

V222 makes the Stage publication mode an explicit immutable submission and
manifest property, included in the canonical manifest digest. Host policy
selects the mode; a request path, registration port or storage URI cannot
select it. Governed public imports, private exact preparation, task issuance,
row projection and child intent validation must match the original mode.
The migration refuses unresolved work without one proven consistent mode;
rollout therefore requires draining pre-mode work before migration. Drained
historical terminal records and their exact durable ownership evidence are
retained verbatim, not reinterpreted, assigned a default or removed. This does
not activate exact public import, child acceptance, public reads or reclamation.

The trusted release owner can install `FILE_EXACT_STAGE_PREPARATION` on the
original Coordinator and Worker. Its single signed cohort is the installed
destination's revision scope SHA-256, including provider, physical root,
addressing and encryption. The same release must cover the actual registered
Worker inventory. The Worker requires a configured HTTPS Coordinator URL
and a private COPY mTLS listener. The Coordinator requires its COPY mTLS
client, authenticated tenant and durable query services, the matching
filesystem location and versioned capability key references. An explicitly
configured governed Stage backend cannot share this host.

Only the original enrolled embedding can submit or cancel preparation.
Each call consumes a fresh authentication request and resolves current
tenant membership. The Worker advertises preparation only after its TLS
listener starts. The Coordinator checks that registration, its inventory,
source policy and root before issuing work. There is no Native COPY
materializer on this host. Ordinary startup leaves the role absent.

The preparation-only exact host uses the same Stage job reconciler, current
subject/source and table authority, installed filesystem location, Worker
preparation contract and existing durable original task receipts. It has
no public resource or child writer, and neither the source provider policy
nor public governed admission changes. Only positive closed original exact
selections advance private source work. Once every source has joined, the
Meta Stage intent freezes the original locators and explicit key generation
under the same current owner and uncancelled job. A verified freeze retires
only its HA reconciliation claim; the job remains nonterminal, its roots
retained, and preparation polls omit it. Meta keeps the frozen job in the
same pending index until publication or abort. A host with an independently
qualified Native child requests frozen jobs as well as preparation work.
A queue result identifies a candidate only. Each read or write requires
the original subject, current owner and applicable role evidence.
Recovery verifies that same frozen intent with its retained generation
without a new storage operation. Early
cancellation follows actual predecessor drain and retains exact roots; a
frozen cancellation remains held for separate no-child qualification.
There is no automatically installed exact route, accepted snapshot, public
reader or GC authority in this private composition. Full current Native
registration and production source/provider qualification still apply.

A private preparation reserves one immutable destination per source. Multipart
acknowledgements are read in pages of up to 32 parts. A replacement attempt
can resume only from an acknowledged prefix after the previous attempt closed.
An unresolved part or completion stays held. A lost join response is checked
against the original task and exact result bytes without issuing storage I/O.
A frozen locator record is limited to 48 KiB and grants no child submission.

A separately installed retirement role can select a displaced immutable version
under a fresh terminal job owner. The Source group checks the selected winner
and Dataset media pins before reserving that version for reclamation. The
physical key covers the provider, routing scope, canonical key and version.
The claim prevents subsequent pins, including from another Dataset. The provider
must verify the same version before removal. Repeating the operation after a
lost response distinguishes an absent version from a new deletion.

Private exact row inventory verification compares an independently inspected
physical row multiset with the original frozen row/SQL digests and retained
locator generation. Duplicate content across different source paths is not a
single observed row: multiplicity, MIME, size, timestamp and canonical locator
all matter. The bounded verifier consumes each inspected row once; wrong or
incomplete observations cannot qualify a partial result. A real Lance SDK
fixture can correlate separately prepared physical data files with the exact
committed append's assigned fragment IDs, scan those fragments and distinguish
inherited rows at the historical format version even after its head advances.
This is format-local evidence only. Actual connector publication must still
prove the authorized accepted child, exact winning data files and that every
written row was inspected; the verifier alone neither accepts table membership
nor grants a read or GC authority.

### Retained exact managed FILE reads

The private exact Stage selection has a distinct typed managed FILE revision:
its logical publication, content identity, MIME type and immutable filesystem
revision. A separate opaque locator signs that identity in its own tenant
domain and never carries a provider URI, key, version or credentials. It is
not the governed-content URI, nor is a valid signature sufficient authority
to read it.

For a published FILE, Meta resolves the stable Lance table ID and accepted
version to the original child execution. Its Stage job must already contain
the same published fingerprint, manifest digest and frozen field. Meta locates
the publication ID within that bounded frozen manifest, then verifies the
winning immutable version for the selected ordinal. A reservation by itself
cannot prove membership, since several imports can reuse the same winner.

The foreground query acquires one hold under its exact execution owner and
original query acceptance. Admission and recheck both require current raw
SELECT access and the same policy revision. A recheck cannot acquire a new
hold. Only fenced retirement compares the terminal journal and removes the
hold in the execution batch. Snapshot recovery checks the owner, journal,
accepted version, physical winner and frozen locator together.

A retained FILE APPEND requires an independent managed S3 source, its exact
publication and the original foreground authorization. The policy compiler
checks the selected field in that version. For an ordinary foreground query,
the authentication issuer signs the original FILE task plan against the
frozen admission. This grant has no SQL session. MetaServer checks the live
execution, retained source pin, target head and INSERT authority before it
accepts the signature. The grant cannot authorize DDL or another task plan.
A single row uses one original
task with partition and attempt zero. The Worker, observation and commit
each verify the holder and input digest against the original admission.
The write quality gate uses the confirmed original Arrow election to count
new rows. Missing measurements cannot authorize a gated write. After a
confirmed rejection, a failed terminal journal entry and joined task exits
permit retirement of only the elected attempt's Arrow segments. Each
segment retains its version and checksum. An uncertain delete is followed
only by observation of that exact version. Neither the source FILE nor
the previous Blob snapshot belongs to this cleanup.

Blob election, allocation, staging and final publication retain the exact
operation, intent and deadline for each transition. The client reserves part
of the same deadline to check an uncertain reply. Only a direct, newly
entered receipt can grant I/O. A recovered issue or member start permits
observation of the original result, never a second prepare or PUT. An
unconfirmed frame start or observer invocation stops publication.

For a published managed Blob table, quality counts and samples may read
only declared scalar columns. The borrowed query pins the S3 manifest and
the complete accepted root. The Worker verifies the original frame chain
and field IDs before reading. The Blob field itself is excluded. A missing
frame, a changed declaration, more than 64 versions or more than 128
partitions prevents the read. Ordinary Lance reads keep their own limits.

A private retained FILE window uses the Stage journal independently of SQL
output tasks. The issuance contains the original task seal, Worker process,
registration fence, endpoint, inventory digest, range and checksum. Before
handing out the locator, Meta compares the hold, execution epoch, Worker
registration and deadline and records a single claim. The Worker and final
result checks repeat those comparisons. A claimed window blocks replacement
and retirement until the original Worker closes it or the issuing Coordinator
proves it never handed out the grant. The original claim handler rechecks
authorization before handing the locator to the transport. If that check
fails or Meta loses the claim reply, this handler can stop the exact window
before granting it. The stop fences a late claim and also covers an already
recorded claim. After handoff, transport loss or restart cannot prove the
grant was withheld. The authenticated Worker close can still match the
durable issuance on a restarted Coordinator. It cannot grant another read. The audit record survives
retirement of the live hold.

The Stage authority resolves the selected revision from the actual successful
joined task, exact retained winner and current owner/target identity. A single
source lookup retains the same transaction/manifest validation and restricts
copy receipt and successful admission queries to that source. The read host
must supply current authority and an independent read budget. It checks the
selection before and after every bounded range, and at admission validates
the exact historical provider metadata using the shared filesystem SPI. Range
transfer uses at most 64 KiB per transport read and 8 MiB per admitted window.
Heap-backed buffers receive the bytes directly; other buffers use at most 64
KiB scratch. The reader does not commit buffer progress before the response
joins and the current authority is confirmed.

COPY and Stage source preparation use the same provider-neutral historical
stream as reserved-object readback. For a sealed source, the caller selects
and checks the exact version before streaming, admits each transport window
and each private draft write, and receives a complete SHA-256 only after every
response joins. One reusable buffer of at most 64 KiB spans the entire
source, including files larger than the transport window; the caller still
owns the private spool, flush/force, deadline and cleanup. The transfer never
reselects latest, opens a second provider, or changes publication admission.

The isolated PostgreSQL and official OSS SDK/TLS fixture verifies historical
bytes when the current object changes, canonical empty content, owner yield,
and a real multi-source Stage selection without loading other source receipts.
This is a private Stage proof reader, not a row-serving route. A production
managed FILE reader must still have positive accepted table/snapshot
membership, current query authorization and a retained reader lifecycle.
No public managed-provider eligibility, Native or physical GC is enabled.

For an accepted managed FILE snapshot, the private query host reserves a
reverse-control slot before pinning the source or journaling a physical read.
An overload rejection therefore creates no undrainable task. A slot covers
the original Worker exchange and the final authorization check. Returning it
does not release the snapshot hold. Fenced retirement requires the physical
drain evidence for every issued read.

### Copy one held FILE into a managed Lance Blob

A trusted host with the independently qualified FILE reader can call
`EmbeddedCoordinator.submitRetainedStageFileInsert` for one S3 APPEND.
The host supplies authentication, the source table, accepted version and
membership, the managed FILE column and its opaque exact value. The target
must be a different managed S3 Lance table in the same tenant. The INSERT
uses target column order and a single source-free SELECT. The destination
Blob uses `ROW(data => CAST(NULL AS VARBINARY), uri => CAST(NULL AS VARCHAR))`.
Other fields must be literals or cast literals. Public SQL and HTTP callers
cannot select this private path.

The private submission binds its typed input to the ordinary authenticated
request. Meta verifies the issuing principal, tenant, original execution and
accepted request before selecting the named historical version. The target
lease remains separate even if both tables share a catalog. Each FILE task
plan commits to the held input, including its immutable version and receipt.
An uncertain plan attestation can be resolved only through its original
operation.

The Coordinator resolves the exact historical publication inside the write
query and requires unmasked SELECT on the source column, permission to read
raw values and INSERT on the target. A single task owns both the source
and the accepted target parent. The selected object must be nonempty and
at most 8 MiB. The read budget covers the complete immutable version and
spill must cover that version plus the original Arrow allocation. The
Worker checks the signed locator with its installed keys. The catalog
checks the actual issued task, held snapshot and exact Stage publication
again before accepting the candidate. The source hold follows physical
task retirement, including after a lost response. The API accepts no
provider URL, range, storage credentials or replacement locator.

### Canonical exact FILE row projection

The private row-emission proof requires the current Stage execution owner,
the same immutable manifest and destination authority, every original
source's successful V214 joined witness, its retained selected physical
revision, and no unresolved original copy attempt. It uses the historical
positive witness, not a recovered Worker bearer: a new legitimate execution
owner can reconstruct the same ordered projection after the predecessor
has yielded. A prepared object or an incomplete source set cannot produce
a row plan.

The governed-content and private exact cohorts use one canonical FILE row
projection, one SQL renderer, and the original manifest-order row digest
and child request fingerprint. Exact rows contain only the opaque signed
FILE locator and the canonical four metadata values, not a provider route.
The isolated actual PostgreSQL/Worker/OSS proof is checked against the
official pinned Lance SDK's written and reopened five-field struct. This
local format oracle does not provide a Pangrova accepted snapshot or child
write receipt.

V216 freezes the exact emitted locator sequence and its generation in the
original immutable child-intent table. It does so only for a complete
positive joined source set under current private authority. The shared
storage capability registry owns external cluster secret references, one
active mint generation and explicitly retained verification generations.
An opaque exact FILE locator includes the generation identity, never a
secret or provider route. A legitimate successor owner can reconstruct the
identical frozen row plan under a new active generation by verifying the old
explicit retained generation, not reminting the locator. If that generation
is unavailable, the original intent remains held; no replay or new provider
I/O follows. The exact private intent remains excluded from ordinary
scheduler state and actual query/redo/publication admission.

Key generations must remain available for verification until their durable
reference and live-reader lifecycle is positively resolved. V216 does not
automatically retire keys or release roots. Existing public governed-content
minting remains its current contract. The private storage registry is a
qualification component, not a newly registered public child or provider
route; production composition, accepted table membership and current query
reader authority remain separate requirements.

### Semantic FILE declarations across formats

SQL `FILE` declares a canonical named five-field `STRUCT`
(`uri`, `mime_type`, `size`, `checksum`, `created_at`) and an explicit
FILE-column property. A same-shaped ordinary struct has no implied FILE
semantics. The original marker without a storage property means EXTERNAL;
MANAGED must be declared explicitly. The shared connector metadata resolver
checks the complete logical type and the exact named declaration, including
the storage mode. Iceberg, Paimon and Lance reject malformed FILE declarations
before creating tables. Stage admission and its existing bound child write
reuse this resolver, without widening the qualified destination or storage
cohort.

Explicit connector FILE metadata lookup selects the same exact format
declaration rather than opening row or media payloads. Paimon uses the
selected snapshot's own schema/options; Lance uses the accepted catalog
definition and exact manifest evidence. Iceberg's original generated/vector
snapshot summary did not contain FILE markers. Historical FILE metadata
therefore requires the existing proven adjacent creation-metadata chain,
not the current table's properties or a missing key in an older summary.
Without that evidence, FILE declaration lookup reports unavailable. Ordinary
historical generated/vector metadata lookup and the existing snapshot/write
codec are unchanged. The current public DESCRIBE table shape is unchanged;
this connector contract does not qualify a public managed FILE reader,
format write, cloud route or reclamation.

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

### Ordinary Native data-file receipts

The private, bounded ordinary Lance OSS custody contract carries file metadata,
not file contents, on the original task control channel. A positive start reply permits exactly one submission for
the original durable slot. If the slot already started and has no recorded
provider version, its outcome is unknown; a repeated request cannot grant a
second PUT. Acknowledgement retains the exact original version. Verification
compares the digest from a separate read of that specific version to the digest
of the closed file. Neither receipt publishes the table.

For the qualified initial nonempty ordinary producer, the same immutable task
inventory also bounds the official transaction sidecar. Its content-addressed
path is derived from the original attempt's staging prefix and the SDK
transaction SHA-256. The data and transaction roles share the existing original
owner and each retain their own physical receipt. The transaction can start
only after the original data is verified. The Native producer finishes the
official local SDK stage, retains the data version, verifies a separate exact
readback, obtains the official uncommitted transaction and independently repeats
the receipt lifecycle for that metadata. Only then may the producer return the
bounded uncommitted fragment. The Catalog remains the sole publisher.

This private task RPC requires a deployment-authenticated Worker identity bound
to the original issuance and the explicit original storage encryption policy.
Absent that qualified deployment, the route stays closed. The cluster service
token, a claimed Worker ID, a progress report and a terminal status are not
substitutes. This does not change S3 writes or qualify public OSS table creation.
