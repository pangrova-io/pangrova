---
title: "Roadmap"
description: "Storage-first roadmap for open lakehouses, versioned datasets, governed multimodal data, and retrieval"
---

# Roadmap

Pangrova is an open lakehouse data foundation: distributed SQL, durable data
publication, governed files and tables, and snapshot-aware indexing and search.
It makes existing lakehouse data easier to discover, curate, query and deliver
to downstream applications, including external AI and training systems.

This roadmap describes priorities and target acceptance criteria, not a statement
that all listed capabilities are implemented or production-ready. The
[SQL reference](../sql-reference/index.md),
[connector guides](connectors/index.md), and
[production checklist](../deployment/production-checklist.md) describe current
behavior, support limits, and release evidence.

## Product scope

The [Product Boundary](../architecture/product-boundary.md) defines mandatory
core ownership, external integration seams and architecture admission criteria.

| Pangrova owns | External platforms own |
|---|---|
| Connector access, table and file metadata, snapshot identity, ingestion and publication | Source-specific business workflows and application logic |
| Governed Stage/Volume, `FILE`, format-owned Blob storage, retention, lineage and reclamation | Modality-specific annotation, transcoding, document understanding and media production pipelines |
| SQL curation and immutable, reproducible Dataset versions with snapshot or explicit materialized reads | Dataset sampling policy, epochs, shuffle, rank/worker topology, training checkpoints and model lifecycle |
| Scalar, full-text, vector and hybrid search bound to the selected table and index generations | Model training, deployment, inference serving, evaluation, application orchestration and online feature serving |
| SQL, JDBC, REST, Arrow Flight and SDK interoperability | Distributed training, data-loader frameworks, GPU scheduling and experiment management |

An existing bounded, authorized model invocation or generated-column path can
produce a data derivative through an external model provider. It is not a
commitment to host models, build a Feature Store, orchestrate AI jobs, or own
training infrastructure. Integrations should be model- and framework-agnostic
and remain optional.

## Priority 0: Reliable storage and execution foundation

The foundation takes precedence over adding new modalities or AI workflows.
AWS S3 and Alibaba Cloud OSS are equal-priority storage providers; Iceberg,
Paimon and Lance are mainline formats. Qualify all six provider/format
combinations for their applicable operations, with independent evidence in the
[storage qualification matrix](../configuration/connectors.md#object-storage-and-table-format-qualification-matrix).
Large file and tabular access must use bounded streaming, explicit backpressure,
exact object versions and recoverable transfer ownership; see
[Large object and streaming data access](../architecture/large-object-streaming.md).
Measure the actual packaged runtime using the
[Multimodal storage performance protocol](../testing/storage-performance-benchmark-methodology.md).

| Area | Existing engineering foundation | Target work |
|---|---|---|
| Open table formats | Iceberg, Paimon and managed Lance connector paths; per-format SQL and write constraints, not complete provider parity | Exact snapshot/schema identity and compatible reads/writes; safe external registration, managed append/overwrite, mutations, schema evolution and maintenance where supported. [Connectors](connectors/index.md) |
| Object and file storage | Stage/Volume access, FILE references, and storage provider components | Explicit catalog/tenant storage authority; version and checksum receipts; directory metadata; resumable imports, bounded verified byte/range access, consistent S3 and OSS object-store capabilities and format qualification matrix. [File storage](../architecture/file-storage.md) |
| Durable metadata | Publication, journal, leases, generation manifests and snapshot retention | One authoritative commit/retention decision per resource; exact owner fencing, recovery of uncertain effects, complete reachability, and version-specific reclamation. |
| Native execution | Calcite planning, Velox Workers, canonical task protocols, Arrow Flight and distributed writes | Consistent execution/commit/drain behavior across query, indexing, ingestion, derived data and maintenance; bounded resource and failure handling. [Architecture](../architecture/overview.md) |
| Access and governance | SQL/CLI/JDBC/REST and installable Python SDK paths, Arrow result streaming, query lifecycle and authorization components | Qualify authenticated streaming, cancellation, current permissions, tenant isolation, row/column policies, audit and lineage across independent deployed services and every relevant entry point. |

**Official format SDK interoperability:**

- Use the published Apache Iceberg 1.12.0 SDK, not a Pangrova-built replacement.
  The connector scopes JDBC bootstrap metadata to the exact physical catalog and
  schema, including literal pattern characters and case. Local PostgreSQL and
  real Iceberg Parquet verification cover isolated schemas and concurrent V0-to-V1
  initialization. Independently hosted catalog startup remains a release gate.
- Preserve standard Avro FIXED byte representation and distinguish ordinary data
  columns from manifest partition fields. The official public Avro data codec
  passes independent byte/projection checks. The 1.12.0 internal FIXED partition
  manifest encoding does not pass an independent Apache Avro decoder. Block
  affected physical partition writes and selected manifest reads; qualify them
  only after interoperable upstream behavior is verified. Ordinary FIXED data
  columns and non-FIXED partition results, such as bucket, remain independent.
  Ordinary Avro data scans are a separate unsupported execution route; the
  existing metadata Avro path is not ordinary data-file support.

**Acceptance:** independently deployed Coordinator and Workers against real,
configured storage and metadata services; reproduce exact data and metadata
across retries, concurrent mutation, source replacement, process failure and
recovery. Old snapshots and live readers must survive cleanup until every
required retention root and physical execution owner has been resolved.
Unsupported providers and ambiguous receipts must fail closed. Qualify the real
JVM, Native, JNI, protocol and packaging paths on the same committed revision.

## Priority 1: Versioned data curation and open data access

The Dataset is a storage-native, reusable logical data product, not a training
job. It captures what data was selected and which versions are retained. The
development candidate has two explicit modes: ordinary snapshot SQL and
materialized export with verified immutable range reads. Ordinary snapshot SQL
reuses the retained connector source, normal query execution and Flight; it does
not imply an exact count, stable order or resumable split cursor. The initial
snapshot cohort covers one retained Iceberg source or accepted managed Lance
source with a deterministic projection or filter. Managed Lance has an
independently deployed test gate; hosted production qualification is pending.
Paimon retained-source ownership, selected SDK schema/file inspection and
protected physical source compilation have private local verification; public
Paimon Dataset enrollment, Native read and Flight delivery remain gated.
Explicit private singleton Paimon and multi-source enrollment, qualification
and protected compilation do not activate publication or data reads. Public
multi-source publication and reads, stable split ordering and resumable snapshot
cursors remain separately gated targets.
See the [Dataset read strategy ADR](../architecture/training-dataset-read-adr.md)
for the proposed contracts and ownership boundaries.

- **Definition and version:** bind the source table incarnation/snapshot(s),
  stable row or file identity where available, selection or deterministic
  transform, output schema, lineage, authorization identity and retention.
  Publish a new immutable version when those inputs change. Start with one
  proven retained source; add multi-source versions only after exact
  cross-connector retention and selection semantics are established.
- **Reference-first reads:** bind the exact retained source, compiled selection
  and current permissions to ordinary connector, Native execution and Flight.
  Require immutable split membership and stable order only for a separately
  advertised resumable cursor. Do not copy the underlying rows simply to create
  a version.
- **Explicit materialization:** optionally create reusable, verified tabular
  output for expensive transformations, unsupported direct-read semantics or
  independent delivery. Reuse generic durable generation and storage
  ownership; disclose storage and compute cost. Never silently transform a
  snapshot read into a copy.
- **Delivery and replay:** provide authenticated, projected and bounded
  streaming reads, immutable version and schema identity, and a versioned
  split/cursor contract where supported. Do not promise an exact global row
  count or ordering from estimates. A normal snapshot read reopens from the
  beginning; a materialized read can reopen an exact ordinal range. Reopening
  requires the same identity, active retention and current authorization.
- **Client integration:** the installable Python SDK and Arrow result streaming
  have source and installed-wheel fixture verification on Python 3.10 and 3.12,
  alongside existing clients. The external PyTorch consumer and
  [same-revision acceptance instructions](clients/python-acceptance.md#high-volume-arrow-and-external-pytorch-consumer)
  are available; a successful independent deployed high-volume run is still
  required. PyTorch, Hugging Face and other external frameworks own data-loader
  topology, shuffle, training and model checkpoint semantics; Pangrova exposes
  the verifiable data access boundary.

**Acceptance:** publish and inspect a curated dataset without unnecessary
copies, read it through public SDK/Flight entry points, and reproduce its
selection after source append, client interruption and Coordinator restart.
Test unsupported direct-read semantics explicitly; distinguish reopening from
position-based resume. Where materialization is selected, prove complete
publication and exact output identity. Verify current
permissions and source retention through the declared lifetime; never present a
stale or partial read as the published version.

## Priority 2: Governed multimodal data, moderately scoped

Extend the same storage, publication and SQL framework to mixed structured
records and files. The initial pilot focuses on text, images and documents, not
a complete multimodal processing platform.

| Capability | Target boundary |
|---|---|
| Discover and import | Stage/Volume directory metadata, immutable source object identity, checksummed import, explicit per-object outcomes and idempotent replay. |
| Store and reference | Typed SQL columns for metadata, labels and relationships; governed external or managed `FILE` references; format-defined Lance Blob storage where compatible. Distinguish external availability from managed retention. |
| Inspect and curate | Query metadata without fetching payload bytes; authorized preview or byte-range access; joins, filtering and reproducible selections. Store imported annotations, chunks and vectors with exact source identity and lineage. |
| Search | Scalar and full-text search over metadata/text, vector search over compatible imported or externally generated vectors, and filtered hybrid retrieval. Fetch media only for selected authorized results. |
| Lifecycle | Preserve live references from table snapshots, versions, datasets, indexes and in-flight work; protect externally owned data from managed deletion; reclaim proven unreferenced managed bytes. |

Audio, video, sensor streams and large arrays can enter through files and typed
metadata. Specialized decoding, transcription, frame extraction, annotation,
training sample generation and model-specific pipelines remain external.
Additional modality-specific storage features require a demonstrated need and
format-specific acceptance, rather than a broad media platform commitment.

**Acceptance:** use one governed corpus of text, images and documents. Exercise
discovery/import, typed metadata joins, snapshot publication, a selected preview,
filtered retrieval, a curated Dataset read, and retirement via public entry
points on independent processes. Repeat the import and historical reads after
source mutation; test object replacement, revoked access and corrupt receipts.
Verify that metadata-only queries do not fetch media payloads. A successful
single modality or simulated provider does not qualify the complete path.

## Priority 3: Indexing, retrieval and operational maturity

- Expand snapshot-aware scalar, full-text, vector and hybrid retrieval within
  documented connector and query-shape limits. Bind each derived index to its
  immutable source, input schema and compatible vector space. Report coverage,
  freshness and approximate-search quality separately; never mask missing
  coverage with unrelated current data.
- Improve deterministic index build, compatible incremental refresh, compaction,
  and exact reclamation. Reuse generic durable jobs and publication contracts
  for other storage-native derived data where appropriate. Keep ordinary
  materialized views and dynamic-table refresh as SQL/data-management work,
  not feature-serving or model pipelines.
- Extend connector interoperability and public access through Python, JDBC,
  REST and Arrow Flight; qualify external format readers and writers, storage
  provider capabilities, and clean rejection of unsupported format flags.
- Qualify deployment operations: resource isolation, HA recovery, diagnostics,
  backup/restore, access controls, maintenance and storage capacity. Add
  workload-driven caching and optimization only with measured evidence.

**Acceptance:** compare exact query results to an independent oracle; measure
ANN Recall@K separately from coverage, index freshness and query latency. Test
historical readers and concurrent writes, rebuilds, compaction and reclamation.
Demonstrate recovery and reader-first rollout/rollback on a same-revision
distributed deployment.

## Architecture references

These projects illustrate complementary storage and access designs; they are
not claims of Pangrova feature parity or external product integration.

| Reference | Design lesson |
|---|---|
| [lakeFS data versioning](https://docs.lakefs.io/guides/version-data/) and [data curation](https://docs.lakefs.io/use-cases/data-curation/) | Reproducible commits and references can identify retained data without duplicating every underlying object. Curated collections should bind source identity rather than application-specific training state. |
| [Lance table format](https://lance.org/format/table/), [versioning](https://lance.org/format/table/versioning/) and [Blob v2](https://lance.org/format/table/blob/) | Open table-format contracts coordinate fragments, schema, versions, indices and payload lifetime. Respect the format's compatibility and storage ownership rules. |
| [Snowflake directory tables](https://docs.snowflake.com/en/user-guide/data-load-dirtables) and [unstructured FILE type](https://docs.snowflake.com/en/sql-reference/data-types-unstructured) | File metadata can be joined with structured data; governed selected-file access is distinct from bulk payload reads. |
| [Databricks Unity Catalog volumes](https://docs.databricks.com/aws/en/volumes/volume-files) and [FILE type](https://docs.databricks.com/aws/en/unstructured/file) | File collections and managed/external references are data-governance boundaries that downstream applications can consume. |

## Other open storage and SQL work

Native materialization currently requires an actual transportable source
snapshot selection. A table with no data snapshot is not an unversioned or
latest selector: empty-source Dynamic Table and Materialized View refresh are
rejected until the protected Native plan can carry explicit empty-source
identity. Ordinary query-local empty reads retain their selected zero-split
semantics across a first append.


| Direction | Remaining scope |
|---|---|
| Continuous queries and CDC | Interval-scheduled continuous queries reuse append-only and partition-replacement incremental refresh. Bounded Iceberg v2 CDC mutations also support stable identity partitions. A bounded Iceberg affected-key proof and unregistered typed strategy match fresh PostgreSQL aggregates over independently read retained SDK targets. Local verification covers protected INSERT input, older selected base/target evidence, single-assignment admission/base publication receipts, and private exact FULL/affected-key control-plane predispatch with its original owner/split scope (including base-only empty membership). A private durable three-role acquisition cohort also checks original base publication, exact SDK held identities, and legacy cleanup/GC retention. A private positive execution-drain cohort also retains the original enrolled task and terminal evidence through exact anchor retirement, with a no-allocation remote cleanup convergence proof. The official Iceberg JDBC metadata-location CAS retained-release cohort (local warehouse only) consumes that retirement evidence after attempt settlement, commits per-role intents before exact SDK CAS tag removal, recovers a lost acknowledgement by re-observing the same physical table, and atomically releases the original base reader only after all three roles are confirmed. Hadoop metadata rename lacks qualified cross-process CAS and is rejected for release. Old collectors retain the original evidence conservatively. Remaining: runtime dispatch/publication, real provider/Native and allocated remote exchange drain qualification, before enabling affected-key refresh, watermark scheduling, transformed/evolved partition mutation or cross-source conflict ordering. |
| Paimon system tables | Existing typed metadata SELECT retains exact physical base provenance through Calcite, policy and Coordinator split dispatch; local Paimon SDK verification covers snapshots, historical files, and bounded exact local branch-directory selection. Remaining: extend metadata and filesystem coverage, integrate qualified catalog-owned views, and support quoted literal `$` names without conflating their Native identity. |
| Catalog and session management | Opt-in PostgreSQL startup seeds preserve SQL ownership and reject manifest drift. PostgreSQL SQL Session lifecycle and selected `SET` are now registered by authenticated, durable query Coordinators; local two-Coordinator HTTP/Arrow, quotas and signed receipt recovery are verified. Java REST, JDBC, CLI batch and Python share the exact revision contract. Remaining: physical receipt compaction, independent-host/crash recovery and Native data execution with selected sessions. |
| Partition-scoped reclustering | Iceberg v2 supports equality, IS NULL and ordered ranges on identity partitions, including exact signed microsecond timezone-free TIMESTAMP values, plus exactly aligned half-open DATE and timezone-free microsecond TIMESTAMP ranges on single year/month/day transforms. Real same-host JVM staging, publication and journal recovery are covered for p2/p3/p4/p5 with local Iceberg Parquet and PostgreSQL; qualify abnormal exit, independent hosts, authenticated Worker HTTP and mixed-version rollout. Hour and other transforms, timezone-bearing or nanosecond timestamp predicates and unproved historical specs remain unsupported. |
| SQL retrieval and execution | Expand validated predicate/aggregation shapes and measure Native execution, resource and caching improvements. |

## Release qualification

Billion-entry directories, 100 GiB transferable objects, PB-scale workloads,
cloud-provider parity and Linux production acceptance require workload-specific
evidence. Measure ingest and publication latency, p95/p99 query and read latency,
retrieval accuracy, bytes fetched/copied, incremental refresh, retention/GC,
recovery and storage cost. Record the actual supported formats, providers,
limits, hardware and source revision for each result. Do not claim physical
zero-copy across JNI, IPC, compression or network boundaries without proof.

Keep release gates mandatory. Update SQL, connector, SDK and operations
documentation alongside each public workflow; use the
[production checklist](../deployment/production-checklist.md) for release
acceptance.

Propose concrete data-foundation priorities through GitHub issues.
