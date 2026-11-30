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

A local consumer may write chunks directly to a sink or a temporary file.
Downloading to disk is not proof that a complete object is in memory.
Publish a local completed file only after exact receipt/checksum validation.
Do not treat an ETag as SHA-256 or a transport byte count as model consumption.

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
attempts, so the caller's accounting controls any retry. The canonical standalone
protobuf receipt has strict presence and version validation. It does not
yet change the published task, source membership, artifact or commit
envelopes: those still require a coordinated schema/digest/persistence
migration before using this receipt in a distributed plan. Historical
S3-only version fields remain S3-only. Do not turn an ambiguous write into a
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
  `pangrova-worker-native/test-tools/oss-range-qualification`. It matches an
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
