---
title: "AI-Native Architecture"
description: "AI execution contracts, governance, and current implementation limits"
sidebar_label: "AI-Native Architecture"
---

# AI-Native Architecture

This document describes the intended execution boundary and implementation contracts
for Pangrova AI SQL, model invocation, generated values, retrieval, and multimodal data.
Pangrova is the governed data and retrieval foundation, not a model hosting,
training, serving, evaluation or data-loader orchestration platform. Model
invocations are optional, explicitly configured external integrations. A
contract or operator does not prove that every SQL shape or lifecycle is wired
and qualified.
Current implementation evidence and open admission gates are tracked in the
[Roadmap](../getting-started/roadmap.md).

## Architectural Boundary

Pangrova has one control plane and one data plane:

```text
SQL/API
  -> Coordinator JVM: parse, authorize, resolve, plan, admit, schedule, fence
  -> canonical v2 TaskRequest
  -> Worker JVM: node lifecycle, JNI, governed provider callback
  -> C++ Native: scan, build, retrieve, fuse, rerank, fill, write, stream
  -> canonical TaskReport/result stream
  -> Coordinator JVM: validate state, publish metadata, expose endpoint
```

The architectural constraint forbids the Coordinator from receiving candidate rows,
query vectors, document bytes,
model batches, training batches, score arrays, or merge heaps. A singleton final
Top-K stage is still a Native Worker stage; "coordinator" in search literature
does not mean the Pangrova Coordinator process.

The Worker JVM is not a second query engine. It owns process-local lifecycle,
resource admission, JNI, secrets, policy enforcement, and provider networking.
Row-dependent relational computation belongs in the Native plan. Governed provider
callbacks run in the Worker JVM; known migration gaps do not expand this boundary.
A Java implementation
must not intercept a task and return feature-specific results.

The boundary is absolute: the Coordinator never transports, deserializes, scores,
fuses, reranks, or materializes query candidates. The Worker JVM never bypasses Native
execution with a Java retrieval path or exposes a feature-specific candidate endpoint.
The Native engine owns scans, local and hierarchical global reduction, bounded model
batches, candidate fill, spill, and result streaming. Index and background-job state
is durable Java-owned metadata, while data-dependent build, refresh, compaction,
backfill, and export run as Native tasks. Model and Search Service objects have
independently governable lifecycle, capacity, freshness, usage, and audit state;
provider endpoints are never inferred from arbitrary strings.

## One canonical protocol

All Java/Native boundaries use generated messages from
`pangrova-protocol/src/main/proto/pangrova/protocol/v2`. There is no vector,
embedding, text-search, or model-specific transport protocol.

The shared building blocks are:

| Contract | Purpose |
|---|---|
| `CapabilityRef` | Exact capability ID, semantic version, and signature hash |
| `CapabilityDescriptor` | Signature, execution mode, modalities, determinism, batching, retry, privileges, and limits |
| `OperatorBinding` | Typed operator parameters and required resources |
| `ModelBinding` | Exact model object/version/signature, output `LogicalType`, and invocation limits |
| `ArtifactBinding` | Immutable generation, source snapshot, format, object checksum, and row-locator contract |
| `ArtifactWriteBinding` | Durable build page identity, attempt, fence, staging target, and output contract |
| `StageResourceGrant` | Memory, spill, candidates, provider concurrency/attempts/request and response bytes/items, media bytes, and object-store I/O. Former token-budget fields are reserved, not active grants |
| `ExecutionPolicy` | Completeness, retry, fallback, freshness, and approximation policy |
| `TaskReport` | Attempt identity, output endpoint, coverage, artifacts, usage, and classified failure |

For retrieval tasks, dispatch caps candidate bytes at the smaller of native
memory and an explicit stage candidate-byte limit. If a candidate operator
does not specify its own byte requirement, it shares that stage budget.
Dispatch rejects combined requirements that exceed the admitted bytes or an
explicit stage row limit.

`SubmitTaskRequest` is only an encoded canonical `TaskRequest` envelope. The
Worker validates it and forwards the exact bytes to Native. REST DTO fields do
not mirror or reconstruct protocol state.

Protocol source ownership is enforced by the descriptor gate and JNI symbol
symmetry gate. Generated sources are never edited manually.

## Capability publication and admission

A capability is advertised only after its implementation and dependencies have
initialized successfully. Human-readable names are insufficient: planner,
Worker, and Native must agree on ID, version, signature, execution mode, format
schema, and hard limits.

Admission is fail-closed:

1. The Coordinator resolves catalog objects and immutable versions.
2. It selects Workers whose canonical inventory contains every required exact
   capability and compatible artifact format. For a governed model it first requires
   the invoking principal to hold `USAGE_MODEL` on that exact model, and inventory
   decoding rejects a model-invocation or rerank capability that does not declare
   `AI_MODEL_USAGE` as its required privilege. See
   [Governed AI model authority](./security.md#governed-ai-model-authority).
3. The Worker validates task identity, ownership epoch, resource grant, model
   binding, and artifact binding before JNI execution.
4. Native validates the same bindings before opening data or allocating an
   operator.

Unknown relations, capabilities, options, formats, model versions, or protocol
epochs fail before data-dependent work. There is no compatibility shim, version
sniffing path, or silent implementation substitution.

## AI SQL and model invocation

AI SQL expressions compile into ordinary Substrait expressions. Native batches
their inputs and invokes the process-local Worker callback. The callback is the
only provider egress path:

```text
Native batch
  -> exact ModelBinding
  -> authorize capability/model/principal
  -> apply input and egress policy
  -> reserve concurrency/request/token/media execution limits
  -> provider request with deadline, cancellation, and idempotency key
  -> validate output count/order/schema/model identity
  -> reconcile provider-reported usage
  -> audit and trace
  -> Native output vector
```

Model names are not provider endpoints. A configured model has one exact
provider model ID, version, endpoint, secret reference, signature, modalities,
resource limits, and lifecycle state. Unknown, disabled, unauthorized,
incompatible, over-budget, or secret-resolution failures cause zero provider
requests.

Batch results must preserve item order and cardinality. A provider cannot return
a partial batch as success. Embeddings additionally validate finite values and
the exact declared dimension before any row is made visible.

Model output types use the same canonical `LogicalType` carried by every other
operator binding. `AI_EMBED` is therefore bound as `VECTOR(n)` (a required FP32
list plus an exact dimension constraint), not as a vector-specific task message
or an unbounded array. Planner, Worker advertisement, Coordinator admission,
JNI/Native callback and the provider-result validator compare that same type.

Provider credentials and prompt/file payloads never enter Coordinator memory or
the canonical plan. Per-invocation results and audit records retain actual
provider usage and request identity; generic Native task reports carry physical
resource usage, not a separate LLM token/fee ledger or sensitive content.

### Catalog authority versus Worker presence

Model resolution needs two independent authorities to agree: the durable model catalog
proves the caller may invoke the name, and the live Worker inventory proves a deployment
actually serves it. Only the second is a topology fact, so only the second is reported as
worker absence. An absent catalog name (`AI-0001`), an unwired catalog (`AI-0009`), or a
missing `USAGE_MODEL` grant is permanent for the query, and surfacing it as a transient
scheduling failure would let the dispatcher retry a fragment that no Worker can ever
accept. Callers that reschedule on worker absence therefore cannot mistake a governance
refusal for a departing Worker.

### Model signature versus deployment binding

Two digests guard an AI invocation, and they are deliberately different values:

| Digest | Commits to | Purpose |
|---|---|---|
| Model signature | provider model ID, routing and execution semantics, capability envelope | Which model a plan is allowed to call |
| Deployment binding | signature inputs plus endpoint, the digest of the opaque credential reference, and the operation's advertised capability contract | Which serving deployment the Worker actually calls |

Because the signature excludes credential material, two deployments of the same
model behind different credentials share a signature but advertise different
bindings. The Coordinator copies the selected deployment binding into the
durable `ModelBinding`, and the Worker recomputes it from its live serving
configuration at invocation time. A governed call is refused when the two
differ, so a plan cannot execute against a deployment whose provider route,
endpoint, or credential reference moved after dispatch. Inventory validation,
generation-stage templates, rerank intents, and the Native binding projector all
reject a deployment binding that merely repeats the public model signature, and
batch grouping key includes it so rows never batch across serving deployments.

Credential references are never transported or persisted in a plan; only their
irreversible digest is. A deployment that explicitly requires no authentication
still produces a stable binding.

## Generated values and embeddings

MetaServer owns the model registry. Each tenant and logical model name selects
one current revision in a shared namespace: legacy embedding revisions keep
their original `EmbeddingModelRevision` record and digest unchanged, while
AI_COMPLETE and MULTIMODAL revisions use a newer versioned record carrying the
exact kind, immutable incarnation, provider and upstream model identity,
capability set, output-token and media-byte limits, endpoint, optional
credential reference, serving limits and the exact Worker deployment fence.
A logical name cannot be registered under two kinds. Each text field is
bounded to 1,024 UTF-8 bytes. Credential references use `scheme://key` syntax.
The registry never resolves the credential value. A new model starts at
revision zero. ALTER checks the previous revision digest, incarnation, kind,
provider, model contract and capabilities, allowing only serving endpoint,
credential-reference and rate-limit changes, then commits the next revision
and receipt together. A repeated original command returns its receipt without
another update. Governed feature/dataset exports resolve the exact registered
kind from the same original tenant, principal and deadline before freezing a
model snapshot; an absent or wrong-kind registration fails closed.

Authorization is checked before revealing a name and again at commit
using the selected tenant membership and MODEL grants. `MANAGE_MODEL`
covers management and `USAGE_MODEL` covers lookup and invocation. An
unrelated catalog grant cannot authorize a model with the same name.
The Coordinator checks the Worker advertisement before publishing a model
and the scheduler verifies the deployment fence before dispatch.

For a foreground text embedding, the Coordinator binds one literal call to
its accepted SQL, Worker identity, plan, model digest and serving contract.
Its signed approval and dispatch window use an independent embedding purpose.
The Worker reconstructs the permitted plan from the wire values before
presenting the seal to MetaServer. MetaServer verifies the original admission,
live dispatch, tenant grant and model digest together in one read view.
A revoked grant or changed revision invalidates the pending approval.

### Managed Iceberg generated columns

For an authenticated SQL `CREATE TABLE`, the Coordinator compiles the entire
declaration and resolves each distinct model with the principal’s
`USAGE_MODEL` grant before opening the SDK writer. Each target must be nullable
and have the model’s exact vector dimension. Only `ASYNC` declarations qualify.
The SDK stores the declaration in native metadata. Before signing, the
Coordinator reads the new S3 object by its exact provider version and verifies
the table UUID, root and generated declaration using the Iceberg SDK. A fresh
table has no snapshot, sequence advance, reference or metadata history. The
signed CREATE binds this empty state, the original SQL owner, metadata URI,
scope, object key, immutable version, size, content digest, declaration checksum
and each model’s incarnation, version, dimension and digest. The empty head
does not authorize a snapshot read.

At apply, MetaServer checks the schema grant and every model against the same
committed view. A stale model or revoked grant prevents publication. One batch
installs the live name, UUID, storage root and tenant-scoped reverse model
references. Renaming a table preserves its references by UUID. Dropping the
live table removes its references while retaining the native UUID and root.
Recovery checks both directions and rejects a missing or replaced model.
Ordinary pointer commits, quality proofs and CDC permits cannot replace
a generated table’s metadata. A replacement must bind its own declaration
and model dependencies. The SDK file upload remains an external effect. An uploaded file alone cannot
publish a table or authorize a generated write.

A managed generated `INSERT` requires a separate administrator-signed write
policy. The policy names the deployment, database and table, declaration
checksum, principal, role list, authorization revision and every field. The
first successful CREATE consumes the slot for its UUID in the same atomic
batch. A later table at that name cannot reuse the grant. The writer also
needs current `INSERT`, `ALTER`, `SELECT` and model usage grants. Hidden
columns, masks, row filters or a changed authority block publication.

The initial write selects the original empty metadata without a snapshot ID.
The Worker checks the exact metadata and emptiness again before opening the
sink. The next head must be a direct SDK append with unchanged model bindings,
schema, generated declaration and object scope. The query journal binds its
original signed proposal and the quality decision to this same commit.

Before allocation, the selected Worker inventory must contain a single
Worker that can execute both the exact model version and the generated-value
artifact writer. Each committed generated append records an ordered work
index by tenant, table UUID and head revision in the same batch. The index
identifies the original query owner and proposal digest. Recovery checks both
directions against the journal and receipt. The index grants no execution
rights. Generating and publishing the deferred values requires separate
execution evidence.

An exact `MANAGE_MODEL` read can check for a managed Iceberg reference without
exposing table names or counts. Directory and inference reads omit this field.
Both forms of `DROP EMBEDDING MODEL` fail with `AI-0007` for an existing model.
An empty Iceberg index cannot certify that every other connector is clear.
CASCADE also requires a recoverable operation to coordinate edits to all
affected native definitions before the model can be removed.

```text
DDL metadata
  -> DML admission verifies exact model/materializer/format capabilities
  -> connector durable commit log
  -> maintenance leader creates immutable-snapshot ArtifactBuild pages
  -> Native generated-values build operator
  -> fenced TaskReport with generated-value and row-locator objects
  -> atomic generation publication
  -> query resolves source-object-scoped ArtifactBinding
  -> Native scan overlay joins by physical row position
```

Build jobs and pages are persistent, leased, retryable, idempotent, cancellable,
and fenced. Publication uses target generation plus exact source snapshot; a late
attempt may never replace a newer generation. Missing, duplicate, mismatched, or
wrong-snapshot overlay rows fail the task.

The generated segment and its row-locator object are immutable and checksummed.
The Coordinator handles their metadata only and never joins the values to rows.
Native derives each durable artifact object ID as a bounded SHA-256 identity over
the artifact, generation, source scope, role, and content checksum. The full
source-object ID remains a separate field, so long connector paths do not
overflow the metadata primary key or lose source-snapshot provenance.
Publication retains the checksummed build split bytes. Query attachment verifies
the same immutable connector, source snapshot, object, location and physical
range identity; query-only scan predicates and schema detail may differ.

`QueryMaterializationFactory` activates generated-value materialization for catalogs
registered by the local indexing bootstrap with the durable commit processor.
A query-only Coordinator can start with indexing flags present. It serves published
generated values through the separately configured persistence path.

The complete diagram describes the required contract, not a blanket capability
acceptance result. A focused SQL ASYNC regression has exercised authentic commit events,
durable queue consumption, Native generated-value/row-locator reports, atomic
publication, and a final public SQL SELECT against the actual provider result;
the complete E2E suite and release-scale qualification remain pending. Production query wiring now inserts
the exact generated binding at the physical READ, restores the complete scan schema
before scan filters, and preserves downstream filter/mask/aggregate ordinals.
Task-local objects still use the common checksummed artifact binding path.
Protected historical SDK schema verification is shared with relational exports.
FULL reads use the actual current SDK schema and declaration, while a declared
time-travel read uses its exact pinned declaration even when current generated
columns have been removed. `ConnectorTableReadMetadata` distinguishes `EXACT`
declaration evidence (including proven absence) from `UNAVAILABLE`; unavailable
history is an explicit unsupported operation, never an empty declaration.
Paimon uses the snapshot's schema ID and its versioned options. Pangrova Iceberg
commits store the existing canonical generated-property pair (including explicit
absence) and only logical-type properties in immutable snapshot summaries.
Third-party Iceberg snapshots can instead use the exact adjacent metadata-file
boundary where that snapshot first appeared, checking table UUID, location,
schema and snapshot identity. Expired, missing, cyclic or inconsistent metadata
history cannot be replaced by current properties; time travel then requires
retained declaration evidence. These SDK/PG regressions do not by themselves
establish public SQL overlay visibility.

The Iceberg read binding owns the historical declaration proof. Split enumeration
verifies the live table and the selected snapshot, then takes the physical
projection from its schema ID. Metadata history traversal stays at declaration
resolution.

Distributed Iceberg write handles now capture the actual SDK UUID, location,
full schema, partition specification, format version and canonical generated/vector
declaration in one immutable metadata observation. The sole output-handle codec
preserves this observation inside the journaled write-binding fingerprint. Every
SDK base before publication is checked against that declaration; a data-only
metadata revision may rebase, but a schema/spec/declaration change cannot. The
commit then uses the backend's complete-metadata CAS, not a check followed by an
unfenced append. Currently admitted backends are the exact SDK JDBC catalog and
verified local-file Hadoop operations; other backends explicitly reject this
write capability. Successful CAS is a known publication: later SDK cleanup
refreshes cannot revoke it, and the guarded operations cannot commit again.
The compiled mutation retains its planning-time `ConnectorTableMetadata`, rather
than querying a newer declaration and calling that compilation evidence. The
protected-plan observation carries its ordered SPI schema and canonical generated
declaration digest through admission; both the current connector observation and
the returned authorization receipt must match it before allocation. An unbacked
planner table is unknown and cannot authorize a production write. This SPI-level
comparison does not prove SDK constraints absent from the SPI, such as nullability;
the allocation-to-commit fence separately compares the full frozen SDK metadata.
Paimon generated targets are rejected before write allocation because its SDK
catalog lock expires without an owner/fencing token. Ordinary Paimon DML remains
available, but its schema/declaration-versus-snapshot atomic fence is not accepted:
a true shared SDK/catalog commit gate is still required, not a longer lock timeout
or a Pangrova-only PostgreSQL check. SYNC generated DDL remains rejected.
The shared SQL/AST Planner mutation conversion now injects typed `AI_EMBED`
expressions from its frozen canonical declaration before masks and row filters.
INSERT uses NEW values; affected UPDATE/MERGE assignments use simultaneous NEW
values, while the existing COW action branches preserve old vectors for physical
survivors. DELETE and updates that do not assign a declared source invoke no model.
Explicit writes to generated targets, including NULL placeholders, are rejected.
This is preparation for SYNC, not its activation: DDL and admission still reject
SYNC pending actual Worker/SDK write-commit acceptance. Both inline and durable
expressions share ordered unit-separator concatenation and strict NULL propagation.
The generated-value sink and scan overlay use one segment-v2 contract: a
LSB-first validity bitmap, dense little-endian FP32 payload, and an independent
physical-row locator for every row, including NULL. NULL payload slots are
canonical positive zero but are never exposed as a zero embedding: the overlay
restores the array's NULL bit. Readers reject old formats, nonzero padding and
invented NULL payload; Java/Native build and overlay capabilities both advertise
version 2.0.0 and the same exact format fingerprint. Dense materialization is
checked against the memory grant before allocation. Native component acceptance
alone does not imply broad public SQL/provider end-to-end qualification; focused
generated-value SQL acceptance has passed.
A syntactic source assignment may recompute even if its value is equal.
Lance dataset scans now request the SDK row-address metadata through the canonical
manifest-partition read unit. Each address is checked against the exact fragment
and physical row bounds; deletion holes retain their original offsets and cannot
be replaced by a contiguous batch counter. Native/Rust tests and matching-ASan
regression have run, but the final public SQL query path still requires acceptance;
these are not distributed deployment proof.
Dataset partitions must not be disguised as physical-file byte ranges. External SDK declaration
CAS at commit remains a separate, unclosed requirement from PostgreSQL
current-authority fencing; the latter cannot lock an external SDK metadata commit.

## VECTOR, ANN, BM25, and immutable artifacts

`VECTOR` is a first-class typed value with a declared element type and dimension.
Exact distance executes with Native SIMD kernels. HNSW, IVF-PQ, DiskANN, BM25,
and Lance storage are Native-only implementations behind the same artifact and
capability contracts.

Index DDL creates durable work rather than a JVM index object:

1. Resolve the typed column and algorithm to an exact build capability and
   immutable format.
2. Pin one source snapshot and enumerate bounded work pages.
3. Lease pages to capable Workers through normal task scheduling.
4. Build and validate source-object artifacts in Native.
5. Reduce/finalize where the algorithm requires global state.
6. Validate every report, checksum, row locator, and expected output.
7. Publish the complete generation through one fenced atomic transition.

Queries bind one published generation for their lifetime. The Native artifact
cache is keyed by immutable identity and verifies size/checksum/format before
use. Lance is a mandatory packaged dependency and initialization failure prevents
the Worker from advertising compatible capabilities. The production read path
resolves physical projection from the dataset schema and applies rename, widening,
missing-column/default, and partition evolution in the Native connector. It does
not serialize a Velox expression string into Lance SQL; exact residual filtering
remains a typed Native plan node.

`CREATE INDEX` submits an asynchronous generation; `ALTER INDEX ... REBUILD`
requires the initial generation to reach `READY` (or a later generation to be
`STALE`). Live distributed queries bind each exchange consumer to the exact
canonical output schema of its dispatched producer plan. All producer partitions
must agree, and the consumer's declared types must match before the plan is
dispatched. SQL result labels remain separate from these internal wire names.
Retrieval scans may append only the four fixed physical source-row identity
fields to the exact declared table schema, in canonical order and with required
types; generated-value reads reject any other schema difference.

The managed Lance connector has bounded create, append, overwrite and snapshot-read paths through Native file allocation and fenced connector publication. See [Lance](../getting-started/connectors/lance.md) for current constraints. This is not proof of row mutations, column evolution, general external import, or production-scale qualification.

JVM scalar artifacts remain separate from Native ANN/BM25 retrieval. Current Native scalar hints are eligible BLOOM_FILTER and single-column BTREE; other strategy payloads are not proof of Native pruning.

## Distributed retrieval

The planner emits typed retrieval source, merge, rerank, and fill relations. The
JVM schedules their stages but does not execute their row semantics.

```text
source shards
  -> Native local bounded candidates
  -> ordinary columnar exchange
  -> one or more Native bounded reducers
  -> Native global fusion/rerank
  -> Native candidate fill
  -> normal result stream
```

Candidate rows carry stable row identity, score value, score direction, source
identity, rank, snapshot, generation, and coverage metadata. `source_id` is an
opaque identity; semantic type comes from the exact capability, not a string
prefix. Value-field fusion compares the underlying text or binary bytes across
flat, dictionary and constant inputs, including embedded zero bytes.

RRF, calibrated linear fusion, cross-encoder reranking, and cascades are explicit
typed operators. Score direction is never inferred from a field called
`distance`. Tie ordering is deterministic from stable keys.

During global RRF and linear fusion, the Velox operator's memory pool owns the
encoded candidate keys and source IDs, candidate and input row arrays, source
rank lists, aggregation hash table, and rank-selection workspace. The selected
positions and scores refer back to their input rows. The input byte limit
covers the larger of each loaded batch's flat estimate and retained buffer
size, including backing buffers held by dictionary vectors. The merge enforces
the bound input row count and charges retained batches and pool-aligned fusion
allocations to both the operator limit and the task's shared candidate-byte
grant. Concurrent tasks have separate grants. The operator checks task
cancellation during input, sorting, fusion and output. After ranking it releases batches with no selected rows. It releases
the remaining input references as their rows are copied into output batches.
Candidate rows/bytes, rescore and task resources have bounded admitted contracts. Broader fusion, model reranking and reduction-tree behavior are target design unless the exact execution path is qualified; reserved provider-token fields are not active accounting guarantees.

Retrieval follows the same boundary. SQL semantics live in the Substrait physical
plan; task protobuf carries control-plane bindings only and does not duplicate the
query vector, full-text query, ranking expression, or merge semantics. The
Coordinator resolves capabilities, snapshots, index manifests and placement, then
schedules the DAG, but never fetches candidate buffers, builds a JVM Top-K, infers
physical index paths from names, or converts a missing shard, timeout, or parse
failure into an empty candidate list. Vector and BM25 are implementations of a
generic retrieval-source capability; RRF, linear fusion, cross-encoder and cascade
are merge capabilities. Index generations publish through an atomic manifest whose
BM25 corpus statistics are global for the pinned source snapshot. Coverage
completeness, retrieval quality, and exact-fallback status are separate states and
must not be collapsed into one `COMPLETE` flag.

## Completeness, fallback, and freshness

A successful retrieval has an explicit state:

- `COMPLETE`: all required source partitions at the pinned snapshot contributed.
- `PARTIAL`: permitted only by an explicit query policy and accompanied by exact
  expected/responded coverage and failed-partition metadata.
- `FALLBACK_EXACT`: every uncovered row was scanned at the same snapshot and the
  result is equivalent to the exact oracle.

The default policy rejects incomplete Top-K. Timeout, corrupt artifact, missing
partition, stale generation, checksum mismatch, or reducer failure cannot be
converted into an empty candidate list. Approximation profile, index freshness,
source snapshot, and active generation are visible in reports and audit.

## FILE/BLOB and multimodal data

`FILE` represents a governed immutable object reference, never arbitrary
unbounded inline bytes. A valid reference includes opaque object identity,
version, storage scope, MIME type, size, SHA-256 checksum, owner/tenant policy,
and creation metadata.

Creation must persist and verify bytes before returning the reference. External
imports require scheme/host allowlists, DNS and redirect revalidation, private
address denial, bounded connect/read deadlines, content-length and streamed byte
limits, MIME sniffing, checksum validation, encryption, audit, and orphan cleanup.

`GovernedBlobStore` owns this single reference and integrity contract; durable
storage is supplied by the configured `BlobStorage` provider (local, S3 or OSS under the documented governed FILE contract). S3-specific conditional publication, HEAD metadata and encryption evidence apply only to that provider path. Distinguish governed FILE support from Stage, generic COPY, Native scans and exact cleanup parity; see [file storage](file-storage.md).

Foreground FILE callbacks consume the canonical task's media-byte grant. The
Coordinator supplies a FILE baseline of at most 64 MiB per task, capped by
available task memory; a larger governed model binding may raise the shared
grant. The baseline survives model-operator resource aggregation. Before
publishing each object, the Worker debits its actual staged byte count against
the task's cumulative media ledger; an exhausted grant cannot publish another
object. The FILE function's per-object limit and storage policy remain
additional bounds.
The internal Substrait/Native output schema retains physical field identities,
while Flight uses the SQL root's depth-first names for returned nested FILE
fields. Result rebinding changes schema metadata without copying payload bytes.

Reference capabilities are derived per tenant from one cluster key obtained via
an external secret reference at Worker startup. Workers neither generate their
own signing key nor persist key material beside objects, so a reference created
on one Worker verifies on every Worker configured for the same fleet. Missing,
short or non-base64 key material fails startup.

Workers resolve every allowlisted HTTPS host once, reject the entire answer set
when any address is non-public, and pass the validated addresses into the transport.
The pooled transport connects to that exact address while retaining the original
host for the HTTP authority, TLS SNI and certificate verification; it never performs
a second DNS lookup. Pool size, per-route concurrency, connection lifetime and idle
eviction are bounded by `file.url.max-connections`,
`file.url.max-connections-per-route`, `file.url.connection-ttl-ms` and
`file.url.idle-eviction-ms`. Redirects and automatic retries remain disabled.

Provider egress resolves a reference to a provider-dialect-specific input through
a bounded, permission-checked and checksum-verified stream or short-lived URL.
Internal storage URIs are never copied directly into provider payloads. The
chat-completions dialect accepts only TEXT/IMAGE and emits a verified image data
URL. The `openai-responses` dialect emits verified `input_image`/`input_file`
data URLs for IMAGE/DOCUMENT. The `openai-transcription` dialect uploads exactly
one verified AUDIO FILE as multipart `/v1/audio/transcriptions`; it never routes
audio through chat or Responses.
If the exact dialect and governed content path are unavailable, that modality is
not advertised and admission fails.

## Durable dataset and derived data infrastructure

Dataset versions are catalog objects that identify immutable source selection,
schema, lineage and retention. The storage engine owns version identity and
governed access; external training and evaluation systems own sampling policies,
rank topology, epochs, training checkpoints and model lifecycle. A retained
snapshot or selection is preferred where the access contract is proven.
Materialized outputs are an explicit strategy, not a requirement for every
logical version. See the proposed [Dataset read strategy ADR](training-dataset-read-adr.md).

Existing tenant-scoped Feature View create/publish/materialize supports one
source pinned to a snapshot via the shared Native `TABULAR_EXPORT` artifact
job. The catalog export link, job, dispatch spec and pages are recorded
transactionally; zero-row input publishes the schema-bearing empty object and
manifest. These general derived-data capabilities are not a commitment to
build a separate online Feature Store or model-serving system.

A Dataset version is a logical retained source selection, not a training job.
The existing SQL command name remains compatible, but new definitions choose
an explicit read strategy. `SNAPSHOT` publishes retained logical metadata
without an artifact warehouse or export job; ordinary authenticated query,
Native execution and Flight deliver the selected rows. Scalar SNAPSHOT reads
require a proven deterministic projection or filter. Public multi-source
SNAPSHOT definitions publish two to sixteen exact selections together and
reopen each original source under its own retained owner. It does not promise dense row ordinals, total rows, shuffle or resumable
split ordering. Managed Lance direct reads require the generic accepted-source
execution-retirement proof before activation. External training/data loaders
own their own sampling and checkpoint semantics.

```sql
CREATE TRAINING DATASET lake.ml.customer_dataset VERSION 1 AS
'{"source_snapshots":{"lake.raw.customers":"42"},
  "source_query":"SELECT customer_id, label FROM lake.raw.customers",
  "schema":{"customer_id":"BIGINT","label":"VARCHAR"},
  "lineage":["lake.raw.customers"],"retention_until_epoch_ms":1893456000000,
  "read_strategy":"SNAPSHOT"}';

ALTER TRAINING DATASET lake.ml.customer_dataset PUBLISH VERSION 1;
DESCRIBE TRAINING DATASET lake.ml.customer_dataset VERSION 1;
ALTER TRAINING DATASET lake.ml.customer_dataset RETIRE VERSION 1;
```

The actual snapshot and retention deadline must be selected from the source
catalog; the values are illustrative. The version's logical fingerprint commits
the exact source/catalog deployment, selected connector binding, compiled
projection, source and output schema, definition, authorization and retention.
Snapshot reads reauthorize before ordinary query submission and verify the
actual ordinary compilation and split binding before dispatch. The version's
source pin remains held until retention, retirement and normal durable query
retirement conditions all converge.

Select `"read_strategy":"MATERIALIZED"` explicitly for a reusable tabular
realization. This strategy submits the generic durable Native export
asynchronously; `PUBLISHED` requires verified checksummed objects and the
committed generation manifest. The canonical projected NamedStruct digest is
an independent generation dependency, not the Arrow format ABI signature.
Native terminal fragments and complete work receipts prove the same projected
schema. Managed and externally registered Lance are not admitted by this
cohort until the relevant retained source authority is qualified.

Existing persisted metadata definitions without an explicit strategy retain
their historical materialized interpretation; no canonical JSON or digest is
rewritten. New definitions need no training-specific label, feature version
or split field. All these paths remain subject to actual hosted verification.

The first storage profile is the exact active source catalog revision and
configuration fingerprint. The configured artifact root must be within that
catalog's warehouse; it is not silently moved and no URI or credentials are
accepted from the SQL definition. S3 requires object versioning and the exact
backend version from the creation acknowledgment. An explicit ordered-chunk
terminal contract permits up to 1024 independently decodable Arrow IPC objects
per work unit, each bounded by 64 MiB and the Worker native-memory grant. The
full staged cohort is bounded by the smaller of the durable spill and write
allowances (4 GiB per terminal work unit with the current planner defaults).
Oversized rows or a cohort exceeding those budgets fail before acceptance;
an incomplete remote write does not produce a partial page receipt.
The page stores the original bounded Native report (4 MiB), atomically accepts
all dense chunk ordinals, and revalidates those exact receipts on publication.
Legacy Feature View exports retain their singleton output layout.

The compiler must prove a single-stage scan/filter/project before the dataset
planner may increase its independent partition count. It canonically sorts
source splits, sizes a bounded deterministic weighted cohort at 256 MiB
estimated scan bytes or 64 splits per page, and binds the exact allocation
digest into the generation identity. These are sizing targets, not output
bounds. Aggregate, ordering and exchange topologies remain unchanged; skewed
or indivisible source objects may still require an explicit different plan.
The current metadata reader limits a generation to 65,536 objects; it does
not pretend to provide an unbounded paged manifest index.

The manifest commits the
receipt along with object size, checksum and canonical object order. The Native
Worker verifies selected objects before exposing ordered half-open ranges;
clients acknowledge their own consumed positions rather than inferring server
consumption. Epoch 0 and `artifact-manifest-order-v1` are the initial order
contract.

Retirement fences new reads immediately but preserves the retention promise and
all live read/build ownership. A client close or expiry is not evidence that a
Worker has drained. Source pin release requires durable drain and the deadline;
artifact reclaim then verifies the original exact backend version and checksum,
deletes only that version, and records exact absence. The
`training_dataset_cleanup_holds` view exposes ambiguous pin mutations, missing
storage-generation evidence, unproven prior attempts and pending reclaim. Local
or legacy objects without a durable version receipt are retained, never deleted
by prefix or inferred current identity. Catalog replacement/change also fails
closed rather than granting access to a different backend.

Multi-source feature overlays, random/temporal/entity split assignment, elastic
training and independent artifact storage profiles are not admitted by this
initial cohort. The production claim remains gated on actual Native distributed
execution, hosted versioned object-store and end-to-end Flight tests; component
tests and migration validation alone are not completion evidence.

## Cache, optimization, and governance

Semantic reuse is non-authoritative. Its partition key includes tenant,
principal/policy hash, capability, exact model version, normalized input,
locale, safety policy, source snapshots, and artifact generations. Similarity is
searched only inside that authorized partition. Partial, nondeterministic,
side-effecting, unknown-policy, and empty results are not cacheable.

Automatic optimization produces durable proposals with evidence, expected
benefit, resource cost, quality profile, shadow result, and rollback condition.
Only a fenced, evaluated proposal may schedule the same durable Native artifact
workflow used by manual operations.

Existing evaluation metadata can identify data versions and external run
records; it is not an executable evaluation service. Model training,
evaluation, serving and promotion remain external platform responsibilities.
Pangrova supplies retained data identity, access, provenance, and independent
data-plane quality measurements such as exact query equivalence, index
coverage and retrieval accuracy.

## Scale and failure invariants

- Every queue, batch, buffer, candidate set, merge heap, cache, and artifact read
  has an admission-derived bound.
- Foreground query and background build/export capacity are isolated.
- One query/job owner and fencing epoch guard every externally visible mutation.
- Retries use stable work identity and new attempt identity; stale attempts are
  unable to publish.
- Worker loss after shuffle production either recovers from explicitly durable
  output or fails; it never silently drops coverage.
- Adaptive scheduling may change topology and fan-in, but not snapshot, model or
  artifact version, policy, score semantics, or completeness requirements.
- Cancellation and deadlines propagate through exchange, Native operators, JNI,
  provider calls, object storage, and publication.
- No lock is held during provider, network, or object-store I/O.

## Required verification

Production completion requires all of the following:

1. canonical descriptor and JNI symbol symmetry gates;
2. mandatory Lance build and Release Native build;
3. all Native tests, including artifact corruption, coverage, cancellation,
   resource bounds, and distributed equivalence;
4. ASan with no finding;
5. packaged Native library and Java loader/JNI tests;
6. full Java reactor compile and tests on JDK 17;
7. public-entry Testcontainers E2E using PostgreSQL and Ollama where applicable;
8. smoke tests for SQL-to-Native-to-result connectivity;
9. scale, chaos, security, and soak qualification for release claims.

Skipped, assumed, constant-true, component-direct, or "runtime unavailable is
acceptable" tests are not end-to-end evidence.

### Indexed immutable Training Dataset pages

A Training Dataset publication verifies the full canonical export manifest once and atomically commits a bounded row-range index with its lifecycle state. Positive-row segments retain the exact ordered object receipt identity; schema-bearing zero-row objects remain in the original manifest but do not occupy nonempty ranges. The index root commits the version, source incarnation and snapshot, generation, manifest, order version and storage authority. Each selected segment proves its immutable ordinal, global row offsets and complete receipt against that root. Page discovery and range admission use the same indexed seek and contiguous proof validation, charging all bytes of each referenced object. A missing or changed receipt/proof fails closed instead of silently rebuilding or returning a partial page.

The database lookup seeks by (tenant_id, job_id, row_stop) and selects at most the page object limit plus one boundary segment (256 + 1). The one-time publication index construction is bounded by the 65,536-object manifest limit. Pre-index published versions can build the projection once under the exact lifecycle lock after full manifest validation and current authorization. Current reader ownership, source pin, storage authority, publication state and execution/read fences are revalidated independently on every request; this index never caches authorization. Retirement continues to use original generation outputs and physical drain, not the derived range index.
