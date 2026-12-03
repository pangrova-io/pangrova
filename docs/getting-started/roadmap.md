---
title: "Roadmap"
description: "Planned production, open-format storage, clients, versioned datasets, multimodal data, retrieval and performance work"
---

# Roadmap

This roadmap describes planned work. The [SQL reference](../sql-reference/index.md),
[connector guides](connectors/index.md), and
[production checklist](../deployment/production-checklist.md) describe
current support and acceptance constraints.

## Highest priorities

| Priority | Scope | Acceptance |
|---|---|---|
| P0 — Production foundation | Reliable distributed execution, official SDK compatibility, S3 and OSS through shared filesystem contracts, table/file lifecycles and exact reclamation | Correctness, resource isolation, recovery, and release acceptance |
| P1 — Python client and versioned datasets | Installable SDK aligned with public CLI/JDBC/REST capabilities; immutable data definitions, publication, authorized reads, projection and restartable splits | Bounded streaming, reproducible delivery, version replay and external consumer examples |
| P2 — Multimodal storage | Lance Blob v2, external registration/import, stable row identities, supported row/schema changes, governed files and typed metadata | Exact source identity, provenance, historical reads, lifecycle integrity |
| P3 — Retrieval and performance | Incremental indexes, coverage and freshness, qualified vector/text/hybrid paths, Native/Velox execution | Result equivalence, explicit approximation metrics, reproducible measurements |

Use official format and storage SDKs where possible; track upstream gaps rather
than maintain parallel SDKs. The official Iceberg 1.12.0 dependency is resolved
through Maven; JDBC schema isolation and unqualified Avro FIXED manifest paths
are addressed at the connector boundary, not through an SDK fork. The
[Iceberg guide](connectors/iceberg.md) records the current compatibility limits.
The [Python SDK](clients/python.md) and initial Dataset read/publication routes
have source and focused fixture evidence; they are not announced as production-released.

## Multimodal alignment

Pangrova is the storage and distributed query foundation for external analytics,
AI, data preparation and training systems. It owns stored bytes, typed
metadata, identity, publication, authorization, versions, index artifacts and
query results. Applications own media interpretation, domain transformations,
model orchestration, training order, scheduling, model checkpoints and training.
See the [Product Boundary](../architecture/product-boundary.md) for the
architecture admission criteria.

S3 and OSS are equally important target providers. Qualify read, write, index
and maintenance separately for all six provider × Iceberg/Paimon/Lance
combinations. A provider SDK, filesystem SPI, or governed FILE store is not
proof of end-to-end format/provider parity. The
[qualification matrix](../configuration/connectors.md#object-storage-and-table-format-qualification-matrix)
distinguishes private local SDK evidence from public Native and real-cloud
qualification. Follow the [large object and streaming design](../architecture/large-object-streaming.md)
for memory, transport and versioned-read limits.

### Data storage and publication order

| Data | Storage contract |
|---|---|
| Structured records | Typed rows, stable table/row identity and exact snapshots |
| Text/documents/media | Original governed bytes/references, typed metadata, caller-supplied page/region/time relationships |
| Labels/features/vectors | Externally generated typed derivatives, immutable source and producer/version evidence |
| Large payloads | Documented typed arrays or governed bytes with schema, checksum and bounded access |
| Datasets | Frozen source map or immutable materialized output, schema, membership, lineage, checksums, split identity and retention |

Existing configured model functions remain documented as external provider
contracts, not bundled model services. See
[AI functions](../sql-reference/functions/ai-functions.md) and
[filesystem ownership](../architecture/file-storage.md).

### Shared lifecycle

1. Bind authorized source identity, versions, schema, checksum and operation.
2. Stream bounded bytes and verify complete exact object receipts before publish.
3. Publish through the existing fenced metadata authority, recording coverage
   and lineage. Reconcile unknown outcomes rather than blindly replay.
4. Read the same version with current authorization; metadata-only reads
   should not fetch payload bytes.
5. Retain live dependencies and reclaim exact revisions only after verified
   ownership, reachability and drain. Preserve uncertain receipts for reconciliation.

Materialized Dataset reclamation now seals original export receipts, including
zero-row files, and processes four objects per page. A PostgreSQL test retired
257 objects in 65 pages and verified indexed lookups on the last page. After a
restart the Coordinator honors the stored retry time. A pre-V240 publication
requires one bounded verification of its original manifest before indexed
reclamation. [Dataset lifecycle](../architecture/training-dataset-read-adr.md)

### Python and training contracts

Expose authenticated parameterized SQL, bounded Arrow batches and file reads,
catalog/query/job inspection, cancellation, versioned datasets and projection.
A dataset definition describes selection and publication policy; an immutable
published version identifies exact inputs, membership or materialization,
schema, checksummed manifest, lineage, splits and retention.

A published `SNAPSHOT` Dataset can select one retained source or a vector of
independently retained sources. Each SQL read starts from the beginning,
recompiles the published selection and verifies the original references, plan,
manifest and current authorization. PostgreSQL integration tests commit new
snapshots to two Iceberg tables, reopen the Dataset service and verify that
both members still select their published snapshots. An independent CLI,
Coordinator and two Workers queried a published two-source join over REST and
Arrow Flight after both Iceberg tables advanced. The join returned the historical
rows. After the query drained and retention elapsed, both source tags were released.
A Dataset can also publish a single accepted Paimon snapshot on versioned S3 and
read its historical rows over Flight. Explicit `MATERIALIZED` exports support
immutable ordinal range reads. The mixed-format Paimon snapshot-vector path now
has per-member accepted-publication and retention-owner checks; independent E2E
acceptance is pending. OSS Paimon Datasets, exact snapshot row counts, stable
ordering and resumable snapshot cursors remain open. See the
[Dataset read strategy](../architecture/training-dataset-read-adr.md) and
[Python reader](clients/python-training.md) for current contracts.

External Lance registration can retain its original S3 manifest and observed file
versions as internal evidence. PostgreSQL and MinIO tests check owner isolation and
PyLance reads both historical versions after current objects change. Public external
Lance Dataset reads still require complete source membership and a storage retention
agreement. See [Lance compatibility](connectors/lance-compatibility.md#external-registration-evidence).

Provide a runnable **external PyTorch loading example** using the public
Python client. The application controls rank assignment, shuffle, batching,
prefetch policy, training, and model checkpoints. Pangrova provides bounded
data delivery and stable immutable identities rather than a training scheduler.
The external consumer example and [live Python acceptance](clients/python-acceptance.md)
are available; a successful independently deployed high-volume run remains
required.

### Delivery phases

#### 0. Contracts and compatibility

Qualify the execution foundation, official SDK/Native boundary, provider ×
format × operation matrix, and exact object and snapshot lifecycle.

Public `FOR VERSION AS OF` queries over managed Iceberg v2 on S3 now
carry the committed object versions through split planning to the Velox
Parquet reader. A PostgreSQL and versioned MinIO test replaced the metadata
and data at their original keys, then queried two snapshots and verified the
rows in each. This covers whole Parquet data files. Delete files,
index-assisted reads and lifecycle qualification remain open.

Paimon's read-only `metastore=pangrova` catalog on versioned S3 serves
current and retained main-branch append snapshots. Public SQL returned the
same rows as the Paimon SDK for two snapshots after every current object was
replaced. Removing an original data version caused the historical query to
fail. The query released its holds after drain in both cases. Public writes,
indexes, maintenance and OSS scans remain open for this catalog.

#### 1. Python, dataset delivery and managed pilot

Deliver the first authenticated retained-source publication and streaming
path. Use an isolated corpus of text and media with externally provided
metadata, labels and vectors. Verify exact import, metadata-only projection,
bounded file reads, eligible retrieval and dataset replay. Demonstrate an
external consumer through public interfaces using the
[multimodal storage example](clients/multimodal-pilot.md).

#### 2. Open-format and multimodal lifecycle

The Rust read adapter can stream a selected byte interval from a historical
Lance Blob, including values packed at a nonzero offset in a shared sidecar.
Four official 14.0.3 SDK snapshots cover this behavior in the adapter tests.
Public Blob v2 reads still require the upgraded Native SDK, Worker ownership
and accepted object inventory. Stable row identity through mutation, external
import, supported writes, schema/version changes and maintenance remain open. Qualify Paimon and external Lance dataset references through mutation and cleanup.

#### 3. Retrieval and incremental computation

BM25, HNSW, IVF-PQ and DiskANN retrieval can share one candidate set across
disjoint byte ranges of the same source object. Native tests compare the
physical row positions and BM25 scores with a whole-object scan. Parquet
row-group tests verify the selected rows across splits. Public SQL tests
compare published DiskANN results with an independent recall calculation
and exercise filtering and duplicate physical rows.

RRF and linear fusion charge retained input batches, encoded keys and ranking
scratch to the operator and task candidate-byte limits. Tests cover shared
grants across operator pools, a task cancelled between output batches and
concurrent tasks where one exhausts its grant while another finishes. Ranking
releases batches with no selected rows, and cancellation releases pending
winners. Spill, end-to-end resource isolation under load and full accounting
of transient allocations remain open.

Qualify incremental index publication, coverage, freshness, and supported
scalar/vector/text/hybrid plans. Reuse durable versioned publication for
continuous queries, generated values, dynamic tables and materialized views
only where their execution contracts support it.

#### 4. Performance and production operations

Optimize Velox, I/O, projection, runtime filters, exchange, memory and spill
against real measurements. Use the [multimodal storage benchmark protocol](../testing/storage-performance-benchmark-methodology.md)
for fair comparisons and measured resource costs. Qualify storage lifecycle, resource isolation,
deployment, release artifacts, backup/restore, upgrades and failure recovery.
Use independent local processes and real provider/cross-host environments
when available, clearly separating simulated and real deployment acceptance.

### End-to-end acceptance

Trace imported files, exact table versions, eligible retrieval, manifest
publication and external loading. Verify bounded streaming, complete results,
lineage, restart, retained readers, retries, unknown commits, mutation and
cleanup. Compare correctness, latency, throughput, I/O, resource usage,
retrieval quality and coverage separately on equivalent workloads. Run the
affected Java/Native/JNI/protocol and deployment checks; update public docs
alongside each supported workflow.

## Other open work

| Direction | Remaining scope |
|---|---|
| Continuous queries | Interval and constrained Iceberg CDC paths have implementations; affected-key and exact acquisition/drain/release cohorts have focused private evidence. Public runtime dispatch/publication, watermark and cross-source ordering still need qualification; see [streaming](../architecture/streaming.md). |
| Model metadata | Durable dependency reservations and lifecycle reconciliation for configured models |
| Paimon catalog and system tables | Public SQL reads all 12 partition statistics columns for current and historical filesystem snapshots. Deletion-vector indexes, mixed bucket counts, additional partition key encodings and external catalog partition properties need qualification. |
| Session and catalog | PostgreSQL startup seeds and durable session revisions exist; complete receipt compaction, independent-host recovery and supported Native execution remain open. See [sessions](../sql-reference/session.md). |
| Partition-scoped reclustering | Iceberg v2 admits constrained identity and aligned year/month/day DATE or microsecond TIMESTAMP ranges; local staging/publication/journal coverage does not prove independent-host or mixed-version rollout. See [maintenance](../sql-reference/maintenance.md#recluster-table). |
| Iceberg CDC | Bounded stable identity partition mutations have qualified local cohorts; transformed/evolved partitions and further source ordering require independent evidence. |
| SQL retrieval and engine performance | Eligible query shapes, exact correctness, measured Native/Velox acceleration |

## Qualification goals

Billion-entry directories, 100 GiB transfers, PB-scale workloads and
comparative performance need workload-specific evidence. A component test or
same-host run cannot prove cross-host, cloud or release qualification. Record
measured support limits and remaining gaps; follow the production checklist.

Track priorities and upstream compatibility gaps in project issues.
