---
title: "Roadmap"
description: "Integrated roadmap for production qualification, protocol and architecture, open-format storage, multimodal datasets, AI ecosystem and performance"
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

## Integrated engineering roadmap

The following 14 architecture milestones are the parent roadmap. The 12
protocol packages and 32 ecosystem tasks are assigned to those milestones,
not additional parallel implementations. The existing eight multimodal groups,
eight current mandatory original-source case qualifications (11 historical)
and 12 existing synthetic compatibility
recipes remain separately tracked. Stable
identifiers support issue and PR traceability. **Planned** means not yet
implemented; **in progress** includes source changes, fixtures or draft PRs
without final acceptance; **completed** requires the specified evidence.
Merged code, successful compilation and local test evidence must not be
reported as production qualification.

### Architecture constraints

- Preserve one Coordinator/Worker execution chain, original domain authority
  (catalog, task, publish, lease, index and retention), and a single internal
  wire epoch after a qualified cutover. Do not introduce a second execution
  engine, ledger or online dual protocol.
- Separate domain API/SPI and generated wire structures. The goal is to
  replace Pangrova-owned PB with FlatBuffers plus a typed internal plan IR,
  not wrap the old PB plan or copy all messages into one central schema.
  Keep external JDBC/REST, Arrow Flight/Flight SQL, OTLP and official
  format/SDK interoperability standards.
- Use Arrow IPC/C Data for column buffers, and exact original object ranges
  for media. FlatBuffers handles control metadata, grants, identities and
  receipts, not duplicate payload encoding.
- Keep PostgreSQL as transactional metadata and control authority, not as
  storage for business rows, media, embeddings or training buffers. Preserve
  CAS, leases, durable history and original physical revision identity.
- Preserve Connector API/SPI, official SDK and classloader/ABI boundaries.
  Worker must not depend on a Metastore implementation. Move shared
  abstractions to their actual owners, not indiscriminately into common.
- PyTorch, Ray and Daft are external framework consumers. JuiceFS/Alluxio are
  optional filesystem/access acceleration layers, not new format, metastore,
  commit or garbage-collection authorities. Original S3/OSS and table
  manifests remain authoritative. Qualify reads, writes, indexes and
  maintenance separately; a supported provider API is not format parity.

### Master milestones

| ID | Priority and state | Owner / implementation | Dependencies | Acceptance |
|---|---|---|---|---|
| A01 | P0, planned | Freeze merged source tree; inventory 21 internal schemas, module dependencies and domain/persistence owners; keep existing acceptance backlog. | Start | Exact field/consumer/history/test and dependency inventory, no duplicated authority. |
| A02 | P0, planned | Domain API/SPI cleanup: typed identity, immutable splits, resource and publication contracts in original API owners. | A01 | Static and runtime dependency checks; plugin bootstrap; no new cycles or generated-wire types in unrelated business APIs. |
| A03 | P0, planned | FlatBuffers toolchain, Java/C++/Rust codegen, executable codec/transport/JNI proof. | A01 | Cross-language golden vectors, malformed input verification, actual gRPC/JNI transfer and measured builder/verification/access cost. |
| A04 | P0, planned | Base schema/capability/security: roots, epoch, presence/defaults, signature transcript, original admission. | A02,A03 | Exact typed parity and bounded validation; invalid role/epoch/root/signature rejected. |
| A05 | P0, planned | Calcite→typed internal Plan IR→Native Velox conversion, original types/expressions/relations and extensions. | A04 | One SQL-to-Velox chain; original positive/negative plans, resource grants and cancellation; no internal PB passthrough. |
| A06 | P0, planned | Coordinator/Worker task/runtime/result and private HTTP: network/task-local roots and single dispatcher. | A04,A05 | Real lifecycle/multi-process task, wrong lease/role/epoch, late receipt, exact drain and recovery tests. |
| A07 | P0, in progress with current wire; migration planned | Connector, filesystem, Lance FFI, exact S3/OSS version and six format/provider combinations. | A04,A05 for new wire | Official SDK, Native, Flight and installed-client nested/tensor reads; qualify write/index/maintenance separately. |
| A08 | P0, current lifecycle in progress; migration planned | Metastore, FILE/Blob/Dataset retention, publication, index/CDC/quality/lineage and durable history. | A01,A02,A04 | Real PG/provider races, immutable historical proof, exact pin/cleanup, zero duplicate publish and premature deletion; migration rollback. |
| A09 | P0, planned | Nine private Shuffle FBS RPCs on existing gRPC + Arrow payload; original credit and receipt owners. | A05,A06 | Multi-Worker stream, backpressure, retry/mTLS, exact coverage/terminal; retire old private service. |
| A10 | P1, in progress | Native/scheduler budgets, time-series/adaptive execution, bounded network I/O and measured performance. | Existing runtime; A05,A06,A09 for new wire | Equal results, resource/spill/cancel/failure recovery, no reliable measured regression. |
| A11 | P1, planned after evidence | Narrow Metastore and common dependencies, safe history/manifest/cache optimization; storage acceleration. | A01,A07,A08 | Real lock and WAL/IO evidence, exact cache and role isolation; avoid arbitrary module consolidation. |
| A12 | P1, cases in progress; new adapters planned | Multimodal cases and external framework/FS integration; use E tasks below. | A07,A08,A10 | Exact inputs and derived results, process/node failure, installed framework, authorization, recovery and case evidence. |
| A13 | P0, in progress | CI, contributor tooling, docs, release qualification and old internal protocol removal. | A01 onward; final retirement requires A04–A12 | Exact source/build artifacts, existing performance/security/Native/SDK gates, short affected checks and docs. |
| A14 | P0, planned | Single-epoch release cutover, production scale, long stability, upgrade/rollback and operator handoff. | A01–A13 | Four native platforms, true provider/format/operation and cross-host workloads, historic acceptance and real rollback. |

A01 precedes A02/A03 and A04. A05–A09 form the migration critical path;
independent A10–A12 work may proceed against stable original contracts and
must be requalified under the new wire. A13 is continuous. A14 is the
production gate, not a substitute for earlier evidence.

### Internal protocol replacement (FlatBuffers)

Re-freeze the inventory after merging in-flight work. The initial scope
comprises 21 Pangrova-owned Proto files, five official Substrait imports and
nine private Shuffle RPCs. All 12 packages below are **planned** for migration,
even where the current PB behavior already exists.

| ID | Parent | Implementation and independent acceptance |
|---|---|---|
| F01 | A01 | Inventory messages, fields, oneof/optional/default, enums, roots, callers, durable records, signatures and RPCs. Capture exact original goldens and negative behaviors, distinguish external standards. |
| F02 | A03 | Pin flatc/runtime/Maven/CMake/Cargo; identical Java/C++/Rust code generation, root/epoch/manifest, real unary/stream gRPC, JNI lifetime, sanitizer and A/A/A/B performance proof. |
| F03 | A04 | Base common types, catalog, capabilities, authority, schema manifest and canonical signed transcript. Verify evolution, explicit presence, false/zero/empty/absent, invalid tags/root/epoch/offset and bounded validation. |
| F04 | A05 | Calcite lowering into unique typed internal Plan IR: full relational/expression/type/function/extension graph, sorting, distribution and nullability. Preserve official Substrait conversion only at real external boundary; no PB payload fallback. |
| F05 | A05 | Native/JNI/C++ direct IR reader and Velox PlanNode/expression conversion, runtime command/result and callback ownership; exact ABI, cancellation, memory and full supported operator/error parity. |
| F06 | A06 | Task/Connector/execution binding, private HTTP Task/COPY, network vs local roots, dispatch DAG, lease/grant/fence, terminal and drain; verify invalid attempt, root, role and late callback. |
| F07 | A07 | Migrate native filesystem/Lance Rust C ABI internal control. Keep official SDKs. Test exact version/scope/schema/read/write/range/cancellation in three formats × two providers, four platform bundle. |
| F08 | A08 | FILE multipart/ordinary publication, exact cleanup, index/official search/realtime, model references, Dataset/Blob/temporal/CDC. Original owner and receipts, replay, unknown result, pin/GC and approval withdrawal. |
| F09 | A09 | Migrate all nine Shuffle RPCs using same gRPC transport and Arrow payload, typed marshalling, strict mTLS/role/epoch, backpressure, ordered partition coverage, commit/finalize/observe and retry. |
| F10 | A08 | Offline migration and verifier for durable old PB: preserve original bytes, hashes, signatures, schema/manifest and evidence; new semantic identity mapping, real PG/object inventory reconciliation and rollback rehearsal. |
| F11 | A13 | Remove old internal Proto, generator, serializers/stubs, private service and plan fallback once conversion and all parity evidence pass. Scan source/bytecode/native/Cargo/registered services; external allowlist and full regression. |
| F12 | A14 | Drain and fence old roles. Same-version release and single internal epoch, independent Native/Worker/provider/client and historical/scale qualification. Test rollback; no permanent dual online codec. |

| Owned schema files | Target typed domains |
|---|---|
| common.proto, catalog.proto, capability.proto, protocol_manifest.proto | Exact identity/types, catalog references, capability inventory, root manifest |
| connector.proto, execution_binding.proto | Split/source, version, authority, resource binding |
| task.proto, runtime.proto, result.proto | Network/local tasks, lifecycle commands, terminal/coverage/receipt |
| plan_extension.proto, model.proto | Plan relations/extensions, model references and governed invocation |
| index.proto, lance_index.proto, lance_official_index.proto, lance_official_search.proto | Index generation, original SDK qualification and search |
| lance_realtime.proto, lance_realtime_control.proto | Event slots, initialization, merge and retention |
| remote_shuffle.proto | Private RPCs, partition/stream/receipt framing |
| http/generation_multipart.proto, http/ordinary_publication.proto, http/task_submit.proto | FILE/ordinary publication and task admission roots |

Each root has a manifest, identifier, bounds validator and semantic validator
before authorization. Maintain explicit field/union ID evolution and original
signed identity transcript. Third-party Flight, OTLP, Substrait if used as an
external standard, and official Lance/Iceberg/Paimon format requirements must
remain interoperable; do not claim removal of all transitive third-party PB.

### External framework and storage acceleration roadmap

The following 32 task IDs are the original eight ecosystem batches mapped to
the master milestones. Development implementations and qualification
fixtures exist for parts of the roadmap; these are not production release
claims. Reuse the original Python Dataset/FILE/physical reader/Arrow APIs
and existing commit owners. See the [Python ecosystem guide](clients/python-ecosystem.md)
for exact usage, tested scope and unsupported operations, and the
[storage acceleration qualification](../architecture/storage-acceleration-qualification.md)
for authorization and provider boundaries.

| Batch | Implemented development contract | Additional acceptance required |
|---|---|---|
| E1 | Exact selection, stable shards, worker-local factory, bounded logical/physical readers and same-row local application CAS checkpoint. Optional independent packages. | Cross-host application checkpoint authority and original production service qualification. |
| E2 | PyTorch adapter, exact sample/shape/null checks, rank assignment and CPU model/optimizer/RNG local checkpoint reference. | Pinned hosted CPU DDP plus genuinely independent hosts, GPU, elastic global application commit, measured throughput. |
| E3 | Independent pinned Ray Data adapter, exact ordered/physical read tasks, original TLS fixture and receipt-only sink. Ray Train and map_batches actual pinned local CPU two-rank fixture with independent model/source oracle. | Multi-node Data/Train failure recovery, GPU deployment, distributed performance and authorized production workloads. |
| E4 | Independent pinned Daft DataSource, async owning-thread read, exact projection/qualified physical reader and receipt-only sink; actual pinned local Ray-backed distributed runner on exact TLS/Flight rows. | Multi-host behavior, additional representable Arrow types and distributed performance; original binary/list tensor layout is explicitly unqualified in pinned Daft; unsupported pushdowns remain explicit refusals. |
| E5 | Reference exact authorized read-cache path and read-only synthetic mount preflight. | Real JuiceFS/Alluxio deployment, version/ACL/metrics/cold-warm attribution and fault qualification. Enterprise/expanded paths are not enabled. |
| E6 | Known-positive original FILE ACK/reopen/content verification, Stage exact request GET recovery, pending attempt in the existing local CAS row and Ray/Daft receipt-only validation; bounded ordinary non-paged Stage-to-derived Dataset publication and protected output readback fixture. | Unknown FILE and Dataset SQL outcomes, automatic payload sink, real deployed lineage/approval/revocation and distributed commit remain unresolved. |
| E7 | Exact optional wheels, original mandatory SDK suite, isolated framework qualification, common exact TLS BIGINT fixture across all three adapters, exact variable-tensor bytes in Ray/PyTorch, strict Daft unsupported-schema admission, and migrated example paths. | Complete original CI, additional cross-framework typed and failure matrix, release and security acceptance. |
| E8 | Existing original bounded FILE observation/receipt campaign and performance-comparison tools, documented in [production acceptance](../testing/production-acceptance.md). | Actual six format/store combinations, multiple deployment hosts, 1 TB/10 TB/100 TB/PB workload, fault recovery, 24h/72h/7-day evidence and rollback. No production tier inferred from local fixtures. |

The fixed task rows below remain the acceptance checklist, not a count of
implemented or passed production capabilities.

| ID | Parent | Task | Dependency and exit gate |
|---|---|---|---|
| E1-01 | A01 | Freeze current source; inventory Dataset/FILE/physical reader modes, examples, owners. | Exact baseline, capability and gap matrix; no duplicate authority. |
| E1-02 | A02,A12 | Common input contract with immutable manifest, selection, shard and budgets. | E1-01; invalid mode/version/auth rejected, no new wire. |
| E1-03 | A12 | Stable logical shards, paging, feature admission, worker-local ClientFactory and cancel/close. | E1-02; zero/one/many, no overlap, bounded Flight, no credential leak. |
| E1-04 | A08,A12 | Application-confirmed cursor, checkpoint/replay and generation fencing. | E1-02; prefetch/read is not consumption, crash/reopen and two-owner race. |
| E1-05 | A13 | Optional extras, version compatibility locks and independent builds. | E1-01; fresh minimal SDK no ML framework deps; isolated framework imports. |
| E2-01 | A12 | Formal PyTorch adapter reusing reader/example, ordered/qualified physical modes. | E1; identical existing output, one code path. |
| E2-02 | A07,A12 | Numeric/dense/nullable/binary/fixed/variable tensor, media batches and collate. | E2-01; dtype/shape/endianness/null/budget, real decoding and negatives. |
| E2-03 | A12 | Stable rank/loader shards, seed/epoch, explicit DDP step policy. | E2-01; no hidden duplicates/padding/loss; empty shard opens no stream. |
| E2-04 | A12 | Joint model/optimizer and cursor checkpoint, elastic ownership. | E1-04,E2-03; fault before/after prefetch, step, save; no incorrect commit. |
| E2-05 | A14 | Two-host PyTorch and actual GPU qualification. | E2-02–04; real ranks/loaders, failures, measured GPU idle and effective rate. |
| E3-01 | A12 | Ray Data Datasource/ReadTask, projection, limit, schema and ordinal. | E1; real Ray context, bounded blocks, no driver full materialization. |
| E3-02 | A10,A12 | Stable physical/ordered shards, task/actor retries, backpressure budgets. | E3-01; kill/reopen, memory and exact results, spill and replay. |
| E3-03 | A12 | Ray Train and map_batches CPU/GPU inference recipe. | E3-01–02; one layer sharding, source/result identity reconciliation. |
| E3-04 | A14 | Real multi-node Ray Data/Train. | E3-02–03; two Ray nodes and two Pangrova workers, failures/recovery. |
| E4-01 | A12 | Optional Daft dependency, Arrow PyCapsule/Reader and typed schema. | E1-05; real pinned import/read/lifetime/copy checks. |
| E4-02 | A12 | Daft DataSource, async get_tasks, bounded DataSourceTask.read. | E1,E4-01; actual streaming/cancel/close, task credential isolation. |
| E4-03 | A05,A12 | Projection, predicate capability and residual, count/limit/clustering. | E4-02; equal SQL results; unsupported pushdown residual or reject. |
| E4-04 | A14 | Daft local/distributed runner, API version/failure matrix. | E4-02–03; same output digest, network and memory limits/recovery. |
| E5-01 | A11 | Common controlled cache identity, tenant/grant/lease, range checksum and state; existing cache first. | E1/FILE; both hit and miss authorized; no new version authority. |
| E5-02 | A11 | JuiceFS CE authorized POSIX replica; Alluxio exact-read miss qualification. | E5-01; immutable version, ACL, publish visibility and bounded prewarm/reclaim; read only. |
| E5-03 | A10,A11 | Direct vs existing cache vs extra acceleration cold/warm same-condition benchmark. | E5-02; fill cost/auth/revoke/negative/failure; true source GET/HEAD and CPU/RSS/copy. |
| E5-04 | A11 | Optional enterprise JuiceFS import or Alluxio DORA, shared cross-node Native/Java/Rust read qualification. | E5-03; licensed environment, exact versions, isolation, node failure; disable unqualified capabilities. |
| E6-01 | A08,A12 | Unified staging writer through original scoped API, transform input identity. | E1,E3,E4; frozen source and unreadable draft before publish. |
| E6-02 | A08,A12 | Ray DataSink/Daft DataSink use existing publication owner. | E6-01; commit receipt, idempotence, conflicting/lost response. |
| E6-03 | A08,A12 | Derived Dataset, approval, lineage and revocation; preserve original GC identity. | E6-02 plus M25/M26; conflict, failure, re-open and withdrawal. |
| E6-04 | A12 | Batch inference, embodied/spatial/multimodal derivation E2E. | E6-03; original input, output, transform/model/parameters and versions reconciled. |
| E7-01 | A02,A13 | Module dependencies, role isolation, packaging, affected CI. | E2–E6; Python core independent, no server ML scheduler, original gates. |
| E7-02 | A12,A13 | PyTorch/Ray/Daft exact cross-framework data and failure matrix. | E2–E6; same immutable source and result, int64/ragged/null, order, restart/authorization. |
| E7-03 | A13 | Version compatibility docs, actual examples, release checklist and repeatable commands. | E7-01–02; fresh install and verified vs planned support. |
| E8-01 | A14 | Six format/store combinations and true multi-Worker first production tier (1 TB). | E1–E7 and M27; 1M files/samples, 8 concurrent consumers. |
| E8-02 | A14 | 10 TB/100 TB, cross-host stability, fault injection and cost. | E8-01; 10M/32 and 100M/128, actual 24h/72h/7-day tests. |
| E8-03 | A14 | Independent PB-scale, capacity planning, rolling upgrade and recovery/rollback handoff. | E8-02; actual workload and provenance, no extrapolation. |

Freeze source before dispatch, assign shards independently of parallelism,
and advance the application cursor only after confirmed consumption. Flight
EOF and resource drain do not mean the trainer committed a step. A task may
not serialize cloud tokens in closures or read underlying physical data
outside original permissions. Tests cover type precision and null/empty
differences, exact coverage, cancellation, recovery and result equivalence.

#### Acceleration boundaries

| Layer | Responsibility |
|---|---|
| Java metadata cache | Original metadata TTL/generation only, not payload storage. |
| Existing Native memory/SSD cache | Reuse actual eligible exact Parquet range cache before adding another tier; preserve lookup authorization and byte accounting. |
| Optional Alluxio | Shared read-through on a proven exact Worker miss, not a versioned object authority or replacement S3 service. |
| Optional JuiceFS | Explicitly authorized POSIX/FS hot replicas and local workspace. Do not assume a mount preserves original object version and revocation. |
| S3/OSS and official format SDKs | Authoritative immutable objects/manifests and original write/retention/retirement roles. Cache eviction is not authoritative delete. |

Cache keys must bind true tenant/scope/version/range and content evidence;
read eligibility is verified before hits and misses. Count first fill cost,
maintenance, authorization, cache miss and failure recovery. Source bytes,
logical bytes, cache traffic, GET/HEAD and decoded/GPU transfer are separate.
Do not enlarge authorized ranges to prefetch. Use the existing
[cache design](../architecture/caching.md) rather than a second registry.

### Current multimodal foundation

Keep the original eight groups visible and independently accepted before
marking the whole feature complete. Format interoperability is not feature
parity: Iceberg/Paimon can contain tabular features, tensors or labels;
Lance is the multimodal-native focus for Blob and retrieval workloads.

| Group | Scope and qualification |
|---|---|
| M19–M20 retention/revocation/GC | Exact source/provider/version and original owner, shared/sibling/ancestor pins; late read/publication/cleanup races, cancellation and drain; no premature delete or uncertain retirement success. |
| M21 typed data | Nested/fixed/variable tensors, nulls, byte order and schema; Iceberg/Paimon/Lance × S3/OSS, official SDK and exact historical Native→Flight→installed client; distinct operations independently qualified. |
| M22–M23 spatiotemporal | Timestamp/clock/frame/coordinate layout, nearest/as-of ties/partition, original bounded task resources, spill, skew/cross-Worker recovery, reject over-budget without partial publication. |
| M24 data supply | Exact FILE/Blob windows, bounded streaming/deadline/retry, multipart thresholds/receipts and performance, source authorization and failure recovery, real full-size and deployed load benchmarks. |
| M25 quality | Frozen membership, labels/split, actual slice hash and near-duplicate evidence, independent exact ANN recall/coverage, quality report thresholds, producer attestation distinct from authorized validation/model execution. |
| M26 annotation/derivative/feedback | Original and derived owner, exact transform/source and approval versions, withdrawn ancestry denied through public SQL/Flight and FILE; managed Stage/Lance custody and intact original readability. |
| Cases (8 current required real-source cases; 11 historical) | The original C08/C09 capabilities form one historical full multi-sensor driving source target. C09 remains an optional compatibility identifier, not a second production requirement. Each lawful actual source, synthetic compatibility recipe and formal deployment run is separately recorded with provenance, exact byte/row/metadata validation, public consumption, recovery and negatives. |
| M27 production | Genuine cross-host storage tiers, high-load concurrency, bounded consumption, long-running stability, fault injection, restart, upgrade/rollback and production handoff. |

| Case | Detailed minimum contract |
|---|---|
| C01 text/SFT | Original docs and span citations, exact source bytes, frozen sample/selection and replay, wrong span/identity denied. |
| C02 image/text | Lawful original pixels, labels/caption and metadata; independent decode dimensions and exact sample mapping. |
| C03 OCR/document | Original page/PDF, page/region geometry, text and independent renderer; invalid page/region refused. |
| C04 audio | Original container/sample clock/rate/channel, independently decoded PCM and exact half-open segment. |
| C05 video | Original version/codec timebase and clip PTS/frame oracle; truncated or misaligned range rejected. |
| C06 LeRobot | Real episode, sensor/media/action and timestamps/sequence, exact schema, sample and split replay. |
| C07 ROS2/MCAP | Lawful recorded or explicitly labeled simulated same-source RGB, depth and joints, topic/message/time/CRC proof and exact episode consumption. |
| C08 multi-sensor driving (includes former C09 capabilities) | Lawfully authorized real, synchronized multi-camera/LiDAR samples, source sensor timestamps, calibration/extrinsics, ego pose, labels, membership and reproducible split; exact synchronized read and independently validated projection/coordinate transforms. KITTI and nuScenes remain optional format-compatibility targets, not required datasets. |
| C10 industrial visual inspection | Lawfully authorized real normal and defect images paired with exact nonempty pixel mask/category, original source/split, shape and pixel integrity, and train/test leakage rejection. MVTec AD remains optional format compatibility; a lawful equivalent such as VisA may qualify. |
| C11 EuroSAT | Two original Forest/River 13-band TIFFs; CRS and independent 16×16 spectral windows, wrong band/CRS/replacement/truncation rejected. |
| C12 DICOM | Authorized anonymous/non-personal physical CT phantom, exact pixels/series/geometry, privacy and license admission. |

Synthetic corpus tests, lawful actual source cases, and formal deployment
cases are distinct evidence tiers. A candidate PR does not establish a
released feature. Track current qualification in the existing matrices and
actual PR test results. Never use restricted or privacy-uncertain datasets
or unrelated substitutes as completed cases. The historical mandatory industry-case
set was C01–C08 and C10–C12 (11). VisA PCB3 original-source qualification
and two independent local FILE/TLS restores brought the historical local
count to 8/11, production 0/11. The current mandatory original-source set
is C01–C06 and C10–C11 (8), local 8/8 and formal production 0/8.
C07, C08 and C12 were excluded after bounded eligibility/source attempts;
none passed. C09 remains optional. All 12 synthetic compatibility selectors
and original strict minimum contracts are preserved. Restore any excluded
real-source target only after lawful complete equivalent source qualification,
license/privacy admission and original-byte/semantic replay.

### File transfer, Native performance and engineering

A continuous evidence-driven workstream supplements A10/A13. It does not
require multipart for every object, claim theoretical zero-copy for the full
network/device path, or tune away safety.

| ID | Work package | Independent qualification |
|---|---|---|
| P01 | Profile actual upload/download/part/commit, TLS, CRC and buffers. | CPU/alloc/copy/I/O/lock/phase baseline, correct receipts and negatives. |
| P02 | Single streaming PUT vs bounded multipart, optimal private draft/cache buffer, reduce repeated local copy/syscalls. | Same bytes/CPU/TLS/provider, repeated A/A+A/B/BA; checksum/ACK, short/extra part, abort/retry; small and large sizes. |
| P03 | Exact FILE/Blob ranges and deadlines, backpressure, cancellation. | Framing/truncation/slow responses, concurrent unrelated read unaffected, bounded memory, socket/lifecycle released. |
| P04 | Arrow/Flight/Shuffle payload, vector and memory ownership. | Actual copy count, throughput/tail, CPU/RSS, credit, failure and data equivalence. |
| P05 | Native eligible cache and external read-only FS if qualified. | Cold fill + warm, direct baseline, miss/eviction, scope/auth/version, actual GET/HEAD/network/cost. |
| P06 | Temporal/adaptive execution with original grants and bounded spill. | Skew/hot groups/limits, stage/Worker failure, exact row/receipt and drain, no silent cap increase. |
| P07 | Optimize Native/Java/Rust/SDK build graph, trusted artifact/cache and CI critical path. | Same SHA/compiler/flags/ABI, cold/warm, affected/full coverage; unchanged sanitizer, JMH, deployment standards. |
| P08 | Contributor feedback and production engineering. | Fast affected-only static/docs/schema tests; honest queue/build/test/upload times, no unproven full-native five-minute claim. |

Use [storage performance methodology](../testing/storage-performance-benchmark-methodology.md).
Pre-register workload, sizes, concurrency, CPU/hardware, region, versions,
config and warm-up; measure equivalence, P50/P95/P99, CPU, allocations, RSS,
syscalls, network/storage bytes, failure/recovery and sample count. A/A
instability must be diagnosed, not ignored. A local warm-page copy or sparse
logical FILE test is not cloud full-upload throughput. Do not reduce TLS,
CRC, authorization, retention, JMH correctness/qualification or coverage to
get a favorable result. Retain original cold/failed runs and reject
credible regressions.

### Execution and release sequence

1. Preserve and finish the in-progress feature and CI backlog on the
   original contracts. Freeze existing correct owners, actual behaviors and
   evidence; verify the latest merged tree before claiming completion.
2. A01→A02/A03→A04/F01–F03. Require actual generator/runtime/verification
   feasibility, versioned semantic identity and exact ownership before
   broad migration.
3. F04–F09 after the boundary freeze; design and test F10 evidence conversion
   from the first schema. Independent performance and framework integration
   can advance on stable existing contracts, with combined requalification
   under the new wire. One writer per schema/lock and overlapping provider.
4. Finish ecosystem/cases/engine and CI acceptance; apply F11 legacy cleanup
   only after every original domain and private RPC has parity.
5. A14/F12 release migration through a single epoch, full deployment and
   scale/long running/rollback evidence. Track qualification rather than
   asserting completion based on the count of submitted changes.

Each issue/PR should carry the stable ID, exact base/head/merge commit,
component owner, implementation change, affected paths/roles, test selectors,
source/pin/artifact identity, hashes and raw evidence, status and residual
risk. Distinguish code complete, local fixture, formal CI, independent
deployment and production qualification within the three roadmap states.
Pull latest code and deduplicate before verified batches; use normal push,
verify the remote commit and start the next independent batch. Preserve
history, original gates and external compatibility throughout.


## Other open work

| Direction | Remaining scope |
|---|---|
| Continuous queries | Interval, affected-key and snapshot CDC refresh paths are wired through the public Native CTAS route for qualified exact Iceberg grouping aggregates. Watermark, cross-source ordering and wider connector coverage still need qualification; see [streaming](../architecture/streaming.md). |
| Model metadata | Durable dependency reservations and lifecycle reconciliation for configured models |
| Paimon catalog and system tables | Public SQL reads all 12 partition statistics columns for current and historical filesystem snapshots. Deletion-vector indexes, mixed bucket counts, additional partition key encodings and external catalog partition properties need qualification. |
| Session and catalog | MetaServer persists session revisions and SET receipts. Receipt compaction, independent-host recovery and Native execution with selected sessions still require qualification. See [sessions](../sql-reference/session.md). |
| Partition-scoped reclustering | Iceberg v2 admits constrained identity and aligned year/month/day DATE or microsecond TIMESTAMP ranges; local staging/publication/journal coverage does not prove independent-host or mixed-version rollout. See [maintenance](../sql-reference/maintenance.md#recluster-table). |
| Iceberg CDC | Bounded stable identity partition mutations have qualified local cohorts; transformed/evolved partitions and further source ordering require independent evidence. |
| SQL retrieval and engine performance | Eligible query shapes, exact correctness, measured Native/Velox acceleration |

## Qualification goals

Billion-entry directories, 100 GiB transfers, PB-scale workloads and
comparative performance need workload-specific evidence. A component test or
same-host run cannot prove cross-host, cloud or release qualification. Record
measured support limits and remaining gaps; follow the production checklist.

Track priorities and upstream compatibility gaps in project issues.
