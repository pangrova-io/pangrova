---
title: "Large object and streaming data access"
description: "Storage-native range reads, bounded Arrow streams, transfer admission, and recovery"
---

# Large object and streaming data access

Large files are a storage problem, not a model-runtime problem. Pangrova must
make them accessible without requiring the complete object or result set to
fit in Coordinator, Worker, or client memory. This document defines the
design and acceptance criteria; it is not a claim that every large-object
workflow is already qualified.

## Industry alignment

| Existing standard or implementation | Adopted design |
|---|---|
| [Parquet row groups and pages](https://parquet.apache.org/docs/concepts/) and [Iceberg read planning](https://iceberg.apache.org/spec/) | Project columns, prune metadata, split physical work and read bounded batches. A query is not a request to load an entire file or table. |
| [Lance Blob API](https://lance.org/guide/blob/) and [Blob v2 format](https://lance.org/format/table/blob/) | Store compact descriptors and read selected byte ranges or file-like handles. Do not place an arbitrarily large media payload in every Arrow result. Qualify the pinned SDK and format version; newer upstream capabilities are not automatically available. |
| [S3 range fetch](https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-guidelines.html) and [GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html) | Request bounded ranges against the expected object identity. Retry only an immutable, verified range; tune concurrency and range sizes based on actual throughput and memory. |
| [OSS range download](https://www.alibabacloud.com/help/en/oss/developer-reference/range-download-8) and [resumable download](https://www.alibabacloud.com/help/en/oss/developer-reference/resumable-upload) | Incremental stream reads, exact interval/length checks and temporary-file resume. Some invalid ranges can return a full response; reject unexpected full responses rather than accumulate them. OSS support requires its own provider evidence. |
| [AWS SDK streaming upload](https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/best-practices-s3-uploads.html) and [OSS multipart upload](https://www.alibabacloud.com/help/en/oss/developer-reference/multipart-upload-11) | Use known exact length or bounded multipart parts. Unknown-length synchronous SDK buffering is not a large-object strategy. Persist exact upload/part/completion ownership for recovery. |
| [Arrow Flight](https://arrow.apache.org/docs/format/Flight), [PyArrow FlightStreamReader](https://arrow.apache.org/docs/python/generated/pyarrow.flight.FlightStreamReader.html), and [gRPC flow control](https://grpc.io/docs/guides/flow-control/) | Stream record batches, set transport message limits, retain byte credit until delivery ownership releases, and propagate cancellation. Transport flow control is not an application memory or process RSS guarantee. |
| [Ray Data](https://docs.ray.io/en/latest/train/user-guides/data-loading-preprocessing.html) and [Mosaic Streaming](https://docs.mosaicml.com/projects/streaming/en/stable/api_reference/generated/streaming.StreamingDataset.html) | External loaders coordinate sampling, bounded data cache, batching and training progress. Pangrova exposes versioned data and safe bounded streams; no training runtime is required. |

## Two distinct data paths

### Relational and tabular data

The existing Connector/Planner/Scheduler enumerates splits over exact retained
snapshots. Native Workers read projected columns and selected physical groups;
the result path emits bounded Arrow batches through Flight. Never make
`read_all`, `to_table` or full DataFrame materialization the default client
behavior. Any convenience materialization must be explicitly bounded by the
caller or rejected when the bound cannot be proven.

The limit is in bytes as well as rows. Variable-length columns and a single
oversized value can invalidate row-count targets. Enforce a hard wire ceiling
before transmission and a resource-accounted batch/row ceiling before
materialization where available. Receiver-side validation after decoding is
an additional contract, not protection against allocating a huge wire message.

### Large file and Blob payloads

SQL and dataset results carry governed FILE or format-owned Blob descriptors,
stable identity, size and optional metadata; query metadata without fetching
payload bytes. After selection, the client opens an authorized file stream or
a requested byte window. The storage provider returns bytes incrementally
through the existing FileSpace/Blob data plane, rather than wrapping a
multi-GiB payload into one Arrow binary value or routing bytes through the
Coordinator. File/Blob content access must be separately governed and bounded.

A fixed range must bind the exact version or a strong validator, expected total
size, offset and length. Verify response status, interval, length and stream
completion; a replacement, partial response, expired grant or changed identity
must fail rather than silently switch versions. The current FileSpace public
version precondition checks the current object before opening the pinned
stream, and **is not arbitrary historical-version access**. Historical
FILE/Blob data requires an actual retained source-version route.

A managed FILE copied into a Lance Blob must resolve to a positive Stage
publication in the original authorized table, field and accepted snapshot.
The retained pin identifies that exact generation, including its dataset
URI, manifest path, size and digest, schema, naming scheme, origin revision
and storage scope. Each write keeps its own execution hold through physical
drain. The producer checks the original task, the held FILE revision and
the unmasked source read permission again before preparing the candidate.
A later table version or replacement at the same object key cannot supply
bytes for that selection. The Blob owns a copy. An arbitrary external URI
cannot become a persistent Blob reference through this operation.

A local consumer may write chunks directly to a sink or a temporary file.
Downloading to disk is not proof that a complete object is in memory.
Publish a local completed file only after exact receipt/checksum validation.
Do not treat an ETag as SHA-256 or a transport byte count as model consumption.


The private managed FILE reader can stream an explicitly selected immutable
interval into a caller-owned sink. It reuses one window of at most 8 MiB and
at most 64 KiB of additional transfer scratch per range. Each range is
charged, verified against current authority and fully joined before its
bytes are delivered. The next range is not opened until the sink returns.
Cancellation is checked between operations; the sink owner must bound an
already-entered sink write. Only complete delivery and the final authority
check return success. An incomplete output must be discarded; the reader
does not retry, flush, close or publish it.

The private SDK regression reads two selected intervals from an actual sparse
100 GiB test file on each provider, including offsets above 5 GiB and at the
end, after replacing the current version. It verifies 19 bytes over six exact
range requests, not a whole-object upload/readback or bandwidth measurement.
The separate PostgreSQL and official SDK regression exercises the existing
joined Stage authority, ordinary selected payload streaming and cancellation.
Neither fixture enables a public historical FILE route, Native Blob v2
publication, real cloud qualification or physical reclamation.

The [separate modern Lance Blob byte composition proof](../getting-started/connectors/lance-compatibility.md#official-blob-bytes-through-the-shared-s3-and-oss-storage-spi)
also checks actual SDK-authored implicit and explicit Blob sidecar ranges
through both provider implementations after current-version replacement.
It does not qualify remote Lance dataset access or the modern Native reader.

For an immutable object produced by a format SDK, the shared writer can
borrow a frozen seekable handle instead of making a second temporary file.
It first checks the reserved length and hashes the original content, then
rewinds **the same handle** for one provider submission. Both passes request
at most 64 KiB per read. Truncated content or a digest mismatch before
submission creates no remote object. The writer records the provider's
original version before independently reading that version back; recovery
verifies a recorded acknowledgement and never retries an uncertain upload.
This contract does not by itself publish a table. A managed Lance Blob
CREATE also needs a durable owner for every generated data, media and
metadata object and an atomic transition to the accepted table version.

### Recover a lost database acknowledgement

After an output receives an exact provider revision, persisting that
receipt can still lose its database commit reply. Iceberg initial output,
ordinary Lance data and final files, realtime event staging and realtime
merge replies reopen the original durable reservation or command under
current authority. Recovery accepts only the same committed evidence,
including the original revision and the recorded reply where applicable.
A different version at the same key, a missing acknowledgement or lost
ownership leaves the caller without a confirmed result.

These checks do not authorize another PUT, multipart completion, task
dispatch or publication. They also cannot infer a provider version from a
key's current contents when the initial storage response itself is missing.
Paimon retains its own original sealed task and object evidence.

## Exact provider object revisions

For remote S3 and native OSS byte access, the shared storage contract now
has an explicit exact receipt: provider, non-secret scope SHA-256, full
bucket-relative key, opaque immutable version ID, and total object size
(including an explicit zero). A conditional ETag, an empty or null version,
or a current-key alias cannot stand in for this receipt. S3 and OSS version
namespaces are distinct even if the literal IDs happen to be equal.

The storage scope digest is SHA-256 over UTF-8 fields prefixed by their
unsigned four-byte big-endian byte lengths, in order:

1. format discriminator pangrova-object-route-v1;
2. profile name, provider enum name, bucket, literal profile prefix, endpoint,
   and region;
3. resolved space base key, effective path-style boolean as true/false,
   configured SSE algorithm and KMS key ID (empty when unspecified).

Credentials are excluded so rotation can retain exact object identity.
Literal route changes require a newly authorized scope; the digest does not
authorize the caller or prove that two endpoints serve the same namespace.

The shared filesystem SPI advertises exact-read capability independently
of conditional-create and GC capability. Only declared, qualified adapters
obtain exact receipts from the actual immutable version returned by HEAD.
Paimon metadata FileIO uses this SPI for both providers and retains one
typed receipt across every seek and range window; it calls no provider SDK
and does not choose an OSS or S3 implementation itself. Subsequent typed range reads check provider, scope,
full key and requested length before I/O, then request the exact version
directly without another latest HEAD or fallback. The same SPI can stat an
admitted historical revision with a version-specific HEAD, including a
zero-byte object and its actual ETag. Reconstructing a persisted identity
does not prove existence. Exact range/stat operations use bounded single
attempts, so the caller's accounting controls any retry. The canonical protobuf receipt has strict presence and version validation.
A retained Iceberg S3 split carries the original `DataSplit.exact_source_revision`
and `iceberg_exact_table_root`. Worker admission verifies both before opening
a versioned DWIO reader. Source cleanup, artifact and publication receipts
each require their own durable evidence for the operation they authorize.
S3-only version fields do not denote generic provider identity. Do not turn an ambiguous write into a
successful versioned publication by capturing the current HEAD. Durable
write-time acknowledgement, checksum, authorization and retention/GC
proof are independent requirements. This does not activate Native OSS
table execution, or equate versioned writes with atomic conditional create.

Exact retirement uses the same typed filesystem boundary. S3 and OSS
verify the historical version's size and SHA-256 with bounded streaming,
delete only that version, then require explicit provider evidence of
its absence. [S3 GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html)
and [OSS version-specific errors](https://www.alibabacloud.com/help/en/oss/user-guide/http-status-code-404)
distinguish explicit absent-object or absent-version errors from generic
failures. A successful DELETE response alone, generic 404, delete-marker
response, unreachable provider or mismatched receipt cannot close retirement.
Confirmation reads only exact-version response metadata; a returned
body is aborted without draining it. Retrying after uncertainty is safe
only through the durable retirement owner with the original receipt.
A private Stage job may request a single FILE collection pass for a displaced
single-PUT version. The signed retirement role, terminal job, original actor,
execution lease, joined selection and unselected exact revision are required.
The FILE pass keeps the same fencing token through provider checks and
confirmation. Reentry can report that the version was already absent without
counting another reclamation. There is no periodic FILE sweep. Neither an
ordinary SQL deletion nor a table snapshot expiration grants this authority.

### Retire one displaced Stage FILE

A Coordinator with exact Stage clients enabled also needs an independent
`FILE_STAGE_DISPLACED_RETIREMENT` proof installed with
`--exact-stage-retirement-release`. Its release, artifacts and managed storage
scope must agree with the installed preparation role. The submitting
principal uses the original tenant and current permissions. The Java and
JDBC Stage client exposes the same explicit operation.

```java
var imports = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class).stageImports();
var page = imports.sourcePage(importId, offset, 1);
var receipt = imports.retireDisplaced(importId, page.status().manifestSha256(),
        page.sources().get(0).sourceSha256());
```

Use the specific published source whose duplicate upload you intend to
retire. The client sends `POST /v1/stage-imports/{importId}/retire-displaced`
with exactly `manifestSha256` and `sourceSha256`. The server requires a
published job, a fresh exclusive execution lease and a unique original
single-PUT candidate that lost the immutable selection. The selected FILE,
an open job, an ambiguous result and an unacknowledged upload are ineligible.
No request can name a provider key, object version or URL.

The receipt includes the import ID, both digests and either
`AFTER_DELETE_REQUEST` or `ALREADY_ABSENT`. Both require an exact absence
observation. The client sends one request. If the outcome is unknown, an
operator can explicitly repeat the same selection under fresh authorization.
The audit event records the principal, tenant, import, digests and outcome
without storage credentials. An unconfirmed attempt does not prove deletion.

Existing Training Dataset artifact retirement adapts its persisted
S3-only write receipt only after the stored catalog deployment,
generation root and job are revalidated. Its existing wire, manifest
digest and database semantics are unchanged; that adaptation never
admits an OSS or unversioned receipt. This operation does not authorize
deletion of a still-referenced source object.

### Durable artifact revision receipts (v2)

New ordered Training Dataset export generations freeze the exact non-secret
filesystem scope SHA-256 in their catalog storage authority before dispatch.
The original Native artifact report still carries an acknowledged S3 version
from the actual write. The fenced completion transaction validates the full
original report and derives an exact typed revision from the already frozen
authority, full object key, size and acknowledged version. It never observes
current HEAD to invent write evidence. V179 stores provider, scope, key and
version atomically with the output; the legacy S3 field must agree, and
partial or cross-provider identities are invalid. Historical rows remain
unchanged. Unsupported Native OSS write contracts are not activated.

Published manifest digests retain their exact historical encoding when no
typed receipts are present. A new domain-separated v2 receipt extension
commits every output's exact identity; publication revalidates that identity
against its original accepted report and frozen scope. The immutable row
range proof also commits the same typed receipt. Native read projection
continues to use the existing exact S3 version only after the typed proof
is checked; it cannot silently project an OSS revision as an unversioned
object. Retention acknowledgements match the stored typed receipt exactly.
For historical generations only, the previously persisted original S3
storage authority remains the legacy retirement contract. Never downgrade
a newly scoped generation that is missing its typed proof.

Durable dispatch of such a generation separates an evidence gap from a
structural gap. A cohort whose frozen scope cannot be read yet is deferred so a
later bounded pass can re-observe it. A cohort that is intact but needs an
exact-read Native materialized reader that an export attempt cannot admit ends
the job instead: both a single-page dispatcher and the shared multi-stage DAG
record the terminal reason. The existing cancellation transition retires the
unissued page leases; actual Worker attempts must first drain before the
execution anchor and retained source holds can be released. The client observes
a terminal job rather than a generation that stays pending forever.

### Managed source revision scope and receipt proof

Managed Lance source reservations freeze their original remote S3 route
before SDK preparation. The catalog transaction uses the shared filesystem
root identity; Worker-local admission and the Native storage context
independently match that same non-secret digest before preparation, source
partition enumeration or reads. Accepted snapshot proofs and durable task
read roots carry the original scope, including reauthorized historical
reads. A changed endpoint, region, bucket/root or addressing mode cannot
be substituted for that scope. Historical reservations without a scope
remain historical and are not backfilled using current metadata.

The original Native ordered source object proof is unchanged. V181 adds a
separate domain-separated receipt commitment for new scoped pages and
their whole membership. PostgreSQL derives and stores an exact typed
receipt only for a winner sidecar with an actual immutable write version;
it never derives a data/manifest object version from later HEAD. Every
stored typed receipt is checked against the original winning version and
frozen scope when sealing and accepting the publication. New scopes do
not confer GC permission. Historical V2 scoped sidecars remain held; the
V3 cohort below independently commits their original writer checksums and
uses shared exact-absence reclaim. The hold view identifies the reason. This
does not activate a Native OSS source route or claim exact physical
versions for SDK-managed data and manifest objects.

## Resource and ownership invariants

- Bound concurrent streams and provider operations before acquiring remote
  bodies. Count admitted, waiting, actively sent and not-yet-released buffers,
  including serialization scratch and blocked producers, against appropriate
  Worker/task/transport budgets. Do not equate queue credit with total RSS.
- A chunk window, batch frame, range request, multipart part and concurrency
  count are independent controls; choose them for provider and workload, not
  by a fixed row-count proxy. For example, AWS discusses 8/16 MiB range windows
  as tuning starting points, not mandatory Pangrova limits.
- Backpressure must reach the producer: slow consumers must not cause
  unlimited read-ahead, queued frames, decompression or multipart buffers.
  Any spill is quota-accounted and has durable ownership/cleanup.
- Each stream has bounded admission, transfer and cancellation semantics.
  Closing or timing out a client request is not proof of physical provider
  drain. Release pins, resource credits and multipart ownership only on
  the applicable completed or reconciled evidence.
- Known-length upload validates exact bytes and uses a streaming request.
  Large/unknown streams use bounded multipart with exact part identity,
  checksum and completion/abort receipts. Content-addressed managed
  publication must use conditional completion or other proven atomic
  publication; ambiguous completion must be reconciled, never blindly replayed.
- No unbounded model-specific media decode or model payload in core.
  A model or application pipeline can consume bounded data but owns its
  transforms, training batches and optimizer checkpoints outside Pangrova.

## Current code and gaps

- `FileSpaceFileResource` already streams a provider InputStream to HTTP and
  checks transferred length. `FileReadPreconditions` and `FileReadWatchdog`
  preserve the observed identity and absolute ticket deadline. A bounded admission lease is acquired before provider open; it remains
  held through provider close and HTTP delivery. The same deadline owns HEAD
  and open. Local regression has qualified this contract; actual provider
  cancellation, process RSS and multi-client soak still require deployment
  evidence.
- The Native `ResultPayloadProducer` validates a batch, computes exact IPC
  size and splits oversized frames, rejecting a single row above the wire
  ceiling. `ResultPayloadQueue` accounts admitted ready/in-flight frames,
  while blocked producers retain prepared frames and their source owner until
  credit is available. Prove the task-pool, pending-producer, and transport
  accounting together; do not report the queue window as the process memory
  ceiling.
- Python Flight batch stream consumes chunks instead of a whole Table.
  The development candidate adds explicit receive/retained-byte bounds,
  exact terminal/close semantics and a bounded file iterator/sink. Local
  protocol and installed-wheel tests do not qualify a full remote deployment.
- The existing managed Stage copy candidate reads/hashes through bounded
  buffers and a file-backed draft, but single PUT publication must not be
  presented as unrestricted multi-GiB managed import. Extend the shared
  provider multipart publication contract rather than build a second uploader.
- Native OSS has an opt-in range reader under
  `pangrova-velox/test-tools/oss-range-qualification`. It matches an
  admitted split to its exact Worker-local tenant/catalog authority and bounds
  bytes, calls and deadline through lease retirement. Each admitted range
  consumes the existing Native task-wide object-read budget, including
  failed attempts, and task cancellation drains across credential generations.
  Its loopback TLS suite checks immutable reads, shared budget accounting
  and local cancellation/drain.
  Public Native dispatch remains off pending pinned full Worker, actual
  provider and format qualification. Read receipts confer no retention,
  catalog publication or delete authority.
- Current pinned Lance writer compatibility is narrower than Blob v2. Keep
  unsupported file versions or retention semantics disabled until real
  Native SDK, object identity, and maintenance compatibility are qualified.

## Acceptance

1. The same generated object content is streamed through a real supported
   backend, independent Worker and Python client at progressively larger
   sizes (including multi-GiB and the documented 100 GiB target before
   advertising that target). Verify exact bytes using incremental digests,
   range coverage and provider receipts.
2. Measure peak JVM/native/client RSS, task memory, allocator/IPC queues,
   in-flight chunks, disk spool, request concurrency and throughput while
   increasing object size with fixed resource budgets. Resource usage must
   be bounded by configured working set rather than grow linearly with object
   length. A postdecode check is not a memory measurement.
3. Run slow consumer, constrained resources, parallel clients, cancellation,
   provider/Worker loss, expired grant, stale object replacement, partial
   range, wrong range response, interrupted multipart and ambiguous
   completion cases. Verify no incomplete published object or lost ownership.
4. Repeat on actual supported S3/OSS cohorts separately, with exact provider
   versions. Validate ordinary distributed tabular Flight and metadata-only
   scans, independently of media payload transfer.
5. Publish measured limits, topology, provider, schema, data scale, configuration
   and exact commit. Fixtures, local mocks and component tests alone cannot
   qualify production throughput or memory claims.

The [Product Boundary](product-boundary.md) applies: this work hardens the
general storage and data access plane, not a new training service.

### Exact managed source winner reclaim

The independently versioned V3 source receipt cohort joins each versioned winner-sidecar
inventory member to its original durable Lance write intent. The Native preparation already
verifies the referenced version and SHA-256 bytes; the Coordinator must match the original
path, version and size, and PostgreSQL commits a separate checksum-bearing proof for each
page and the sealed inventory. An unversioned sidecar has no physical reclaim receipt.
Existing V1/V2 wire hashes and prior accepted source fingerprints remain unchanged;
V2 scoped rows are not backfilled and remain held.

After durable preparation drain and publication or abort, the owner reserves at most 16
verified winner-sidecars per batch, re-proving the bounded registered inventory pages.
The Worker checks the exact admitted route and every typed revision before any I/O, then
uses the shared filesystem accessor to verify original bytes, delete only the original
provider version and confirm explicit exact absence. The receipt acknowledgement is bound
to the exact versioned batch and owner. Lost or ambiguous replies remain retryable; no
legacy Native deletion, current-key HEAD, latest-version lookup or provider substitution is
permitted for V3. Source data and manifests without genuine original write-version evidence
remain retained. Native OSS admission and actual cloud lifecycle remain separate qualification.


### Exact ordinary source-file reads

An Iceberg snapshot identifies immutable logical file membership, but its data-file
path and length do not identify a cloud object version. A retained source authority
must supply the genuine original provider version, complete object key and size,
and independently frozen filesystem route. No current-key HEAD, ETag, object
listing, snapshot path or matching file length qualifies that receipt.

The original warehouse-scoped qualification uses the shared provider-neutral
`ExactObjectRevision` and the fixed `ordinary-source-file-v1` scope rooted at the
nonempty exact catalog warehouse prefix. S3 and OSS retain separate typed endpoints,
regions, credentials and addressing modes. A qualified split ID is domain-separated
from legacy path-only IDs, includes the catalog deployment and object version, and
carries a reserved marker so accidental removal of the additive receipt still
fails closed. The first preparation cohort is whole-file Iceberg Parquet at one
snapshot or time-travel version, without deletes, index hints or unproven dependent
files. The retained Dataset plan must also bind its complete canonical descriptor;
a split ID is not a substitute for the plan or a permission.

A private Worker reader demonstrates version-specific metadata and range calls via
the existing shared filesystem SPI. It checks the actual admitted route before I/O,
reads no more than 8 MiB per call into caller-owned storage with at most 64 KiB extra
copy scratch, debits the admitted requested-byte grant before each range, and
joins every response and cancellation before close. It never resolves latest or
uses the path cache. Its loopback S3 and OSS tests use a virtual 100 GiB length and
bounded generated bytes; this is not a physical 100 GiB performance qualification.

**Native versioned range transport.** `ScopedObjectVersionReader` reuses the
existing scoped artifact-range boundary; its lease owns the exact provider URL,
credentials, immutable version, object length, transport client and runtime.
The old artifact read ABI delegates to the same range transport, with no
change to its write receipt or legacy wire shape. The pinned `object_store`
0.10.2 SDK resolves the original S3 route and its public AWS signing helper signs
the actual version-specific request. The already locked reqwest 0.12.28
transport disables ambient proxies, redirects, retries and automatic content
decoding. This avoids the previous SDK GET error path which aggregated a 4xx
body. A successful range must be an exact 206 with unique original version,
Content-Range and Content-Length; invalid statuses and headers are rejected
without reading their bodies. The successful payload is streamed into the
caller's bounded buffer, with no detached writer. Returned buffers are invalid
on failure. The private source cohort initially requires literal path-style S3
origins; custom virtual-host origins still need separate route parity proof.
OSS is a separate native provider, not an S3 route alias. The optional
native OSS component uses the same `ScopedObjectVersionReader` interface
and original Java/Native source receipt, not a second consumer, budget or
filesystem abstraction. It verifies the original warehouse scope and typed
OSS route before signing with the stable official C++ SDK; its bounded
libcurl HTTPS transport rejects all non-206 or unproved range identities before
body, supports joined cancellation and never exposes its signed version URL.
TLS loopback qualification verifies the actual V4 HMAC, old-version reads,
credential rotation and both path-style and virtual-host addressing.

The Native `engine/resource/storage/lease` package keeps the task deadline,
credential grant and exact version together. `ScopedTaskReadDeadline` anchors
the original task deadline to a monotonic clock. `StorageReadLease` limits
concurrent calls and bytes for one credential generation. Revocation waits
for admitted operations to finish. `ScopedVersionReadLease` binds the reader
to the original object receipt and takes the earliest of the caller, task
and credential deadlines. An exact metadata observation holds a call slot
without spending payload bytes. Range reads debit the task's shared
`TaskObjectReadBudget` once. The provider signals actual call start, and
the lease records completion before releasing the slot. Typed failures
distinguish cancellation, deadlines and exhausted budgets. Callers must
not also reserve the same range through `ExactSourceReadFile`.

The old arbitrary relative-key/version OSS reader is
removed, not retained as a second transport. A Worker built with `-DPANGROVA_LINK_OSS_READER=ON` includes the pinned
OSS signer and can open an admitted OSS revision using its local storage binding.
The option defaults to off. SQL admission for OSS requires separate qualification. The shared scoped source factory now
selects the validated original provider before constructing any Rust S3
context; OSS requires an explicitly supplied, process-local qualified reader
capability, with no default or S3 fallback. In the OSS component, overlapping
readers share one SDK initialization. The last reader releases the SDK after
destroying its signer. A reader refuses to take ownership of an SDK already
initialized by another component. The pinned
[OSS C++ SDK lifecycle](https://github.com/aliyun/aliyun-oss-cpp-sdk/blob/1.10.1/sdk/src/OssClient.cc)
and [libcurl global lifecycle](https://curl.se/libcurl/c/curl_global_cleanup.html)
must be qualified together with Native so no provider cleanup can outlive or
interrupt the common process-owned transport. OSS source reads remain limited
to the independently qualified provider.

For retained Iceberg S3 reads, the Worker checks the catalog, tenant, table
root and original object revision against its local storage lease. Native
admission verifies the split identity, snapshot and whole-file Parquet shape.
DWIO opens the selected object version through `ExactSourceReadFile` using
the task's deadline, read budget and cancellation token. The retained table
root selects the original `iceberg-warehouse` receipt scope. Opening the
lease is local and never resolves a current key. Each logical read holds one task owner through
requested-byte admission, all synchronous backend ranges (each no larger
than 8 MiB), cancellation checks and output transfer. Each S3 GET uses the
remaining task deadline, capped at 30 seconds. Expiry drops the Rust read
future before control returns to the owner of the destination buffer. Null vector gaps perform
no provider I/O; the ordered vector returns its logical span as the Velox API
requires. Region payloads are allocated in the admitted task memory pool and
their IOBuf owners retain that pool until consumption. Without a range cache,
up to 1,024 adjacent, nonempty regions in request order can share one provider
read of up to 64 KiB. The task pool supplies the temporary buffer. If the pool
has no scratch capacity, reads use the original destinations directly. Each
region keeps its own allocation and the complete vector is published together
after the final cancellation and deadline check. The range cache preserves
each region's key and version checks. Contiguous caller-owned buffers are
filled in bounded chunks. The convenience owning-string API has an 8 MiB
limit. Async reads and hidden gap coalescing are not exposed.

The exact reader bypasses the Velox path cache and asynchronous prefetch.
Path-only prefetch rejects exact splits. Ordinary warehouse-scoped receipts,
OSS receipts and splits with delete files require separate reader qualification.
The signed loopback and large virtual offset checks cover bounded range
transport. Physical 100 GiB throughput and real cloud validation remain open.
