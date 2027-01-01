---
title: "Indexing Architecture"
description: "Index contracts, build and maintenance paths, and pruning boundaries"
---

# Indexing Architecture

> **Scope.** Managed Iceberg separates the SQL declaration, physical build
> and publication. Each stage has its own authority checks. A declaration
> alone provides no evidence of a completed build or a pruned scan.

## Index storage

MetaServer owns SQL index declarations. Each directory key contains the
tenant, catalog incarnation and physical table UUID. Renaming the table
preserves the directory. Recreating a table with the same name gives it a
separate directory. A single Raft operation checks the SQL execution owner,
authorization revision, catalog, table root and expected directory revision
before changing a declaration and recording the receipt. Active names are
unique. A directory holds at most 64 identities, including retained drops,
and must fit the source record size limit.

On a managed Iceberg table, CREATE INDEX and REBUILD bind the exact snapshot,
selected columns and schema fingerprint. The commit rejects a changed head,
a row filter, or unauthorized or masked build columns. SHOW INDEXES reads
active declarations from the selected table. DROP retains the original
identity, so a new declaration with that name cannot accept the old receipt.

A BUILDING result confirms the declaration only. A Coordinator with indexing
enabled and the maintenance role can submit a scalar build when it can read
the complete authorized snapshot and has a qualified output location.
The builder reserves each artifact before writing it, records the original
output receipt, and confirms every source cursor has closed. The receipt for
that final drain advances the claim revision even when the heartbeat time
stays the same.

The publisher presents this last revision with the original Coordinator
enrollment, build attempt, directory revision, source snapshot and ordered
file mappings. MetaServer verifies current ALTER and SELECT authority, the
source head, each sealed mapping and the manifest digest. It stores the
immutable generation and advances its active pointer in one Raft operation.
Scalar publication accepts up to 2,048 mappings within 384 KiB. Native
retrieval segments use a separate publication path.

SHOW INDEXES reports READY only when the active pointer still matches the
current declaration and the caller may use the selected source. Looking up
a superseded generation requires mutation authority on that same physical
table. A historical mapping cannot authorize a scan. Before releasing the
claim, the publisher checks the active row against the original physical
table, declaration, committed revision and full mapping list. If recovery
finds an active row, it reopens that exact generation and verifies its
manifest before treating the build as complete. SHOW INDEXES WITH STATUS
restricts coverage details.

- Scalar `.idx` objects live under `indexing.base-path` using
  `v3/{catalog}/{schema}/{table}/{indexId}/g{generation}/{attemptId}/{hash}.idx`.
  The Coordinator assigns each successful file a zero-based position within
  its build attempt. Flushing a batch preserves those positions. A batch
  spanning multiple indexes or attempts is rejected. A queued cancellation
  completes without claiming files. Once dispatch wins, cancellation is
  cooperative. If cancellation wins before publication, the builder skips
  publication and settles after cleanup. Once publication starts, cancellation
  cannot overwrite the commit outcome. Failures to confirm publication or
  release of the original claim remain visible to the caller. Interrupting the
  dispatcher does not discard other queued builds.
  The Coordinator JVM builds them. A successful build records artifact coverage
  for a generation. Establishing that a query used an artifact also requires a
  scan plan and a Worker that can open that exact artifact.
- HNSW, IVF-PQ, DiskANN and BM25 segments are written by Native Workers to the
  generation's staging URI under `indexing.base-path`. `NativeIndexArtifactLayout`
  derives the persisted attempt path, job ID and idempotency key from one immutable
  identity; current paths are
  `v2/tenants/{tenantHash}/artifacts/{indexId}/attempt-{attemptId}/generation-{generation}`.
  Legacy submission paths omit the attempt component and remain unchanged.
  Objects are named `{role}-{sha256}.bin`; only their immutable metadata returns
  to the Coordinator. Before dispatch, MetaServer records the generation
  page lease, Worker incarnation, attempt, canonical request digest, admission
  seal digest and deadline together. Only the initial entry grant permits a
  send. Looking up a lost receipt cannot issue a second grant. At admission
  the Worker verifies the signed generation approval against that same page
  and its live lease. Native reports identify the tenant-scoped execution
  using its stable execution ID.
- `worker.native.cache.artifact-path` is a per-Worker, content-addressed local
  cache at `{sha256-prefix}/{sha256}.bin`. It is quota-bounded and disposable;
  warm entries are revalidated against the published binding before use.
- Native build scratch is task-local. Index payloads never become JVM heap
  objects, and the Worker cache is never a metadata authority.

### Generated vector indexes

When the indexed column is an asynchronous embedding, the accepted DDL must
hold the original generated values before submitting a Native build. Iceberg
derives the producer snapshot and the authorized read identity from the same
metadata object. The latter also binds the exact object version and digest.
Swapping the metadata receipt invalidates the selected read even when the
physical snapshot has the same identifier.

The index records the source snapshot, selection and owner alongside the
generated column, artifact and generation, manifest, schema, declaration,
model artifact and model signature. At dispatch the Coordinator reopens the
held publication under the page lease and compares the original source
splits and catalog deployment. A query requires the original index and
generated publication for the same reader. Before issuing the task, the
Coordinator verifies the model, dependencies and Native consumption receipt.
The Worker verifies its task seal with MetaServer before opening storage.

### Remote scalar objects

Remote scalar publication requires a reservation bound to the tenant,
catalog revision, destination, byte length and SHA-256 digest. For S3 and
OSS, the publisher must record the exact version returned by storage and
verify the bytes at that version. The publisher compares each exact object
revision when reading back the committed mappings. Identical bytes at a
different version fail this check. Configuring an object-store root alone
cannot enable this path.

Remote reads and reclamation require the original catalog
incarnation and revision, storage scope, key and object version. An interrupted
upload with no recorded version cannot be recovered by opening or deleting
the latest object at that key. Preserve the reservation for investigation.

The base path must be durable and shared by every process that reads or writes
scalar artifacts. The Coordinator uses one validated root for scalar and Native
artifact storage; conflicting bootstrap and indexing configuration roots are
rejected. Native artifact staging must use a filesystem/object-store URI
supported by the Worker. Production installations must isolate tenant access,
configure retention and backups.

The Coordinator owns the single maintenance lease. Index services start without
acquiring a second lease. At election, the Coordinator runs index recovery and
checks that the same epoch still holds before enabling periodic work. Losing
leadership stops new recovery work. An already claimed snapshot pin can finish
its exact ledger transition. Closing index services leaves lease release to the
Coordinator. Keep automatic maintenance disabled until the lifecycle gates pass.

Native retention requires the original dispatch authority and a verified
connector pin. A missing actor or pin prevents the generation from being
used. An index declaration binds the exact names, canonical types, type
parameters and source field IDs of the selected columns. Only an authorized
rebuild can renew an invalid schema binding. The fingerprint format is
`v2:<64 lowercase SHA-256 hex digits>`.

The v2 digest uses a binary, big-endian grammar. A frame is a four-byte byte
length followed by that many octets; text is exact UTF-8. The outer digest
contains a frame of `pangrova:index-schema:v2`, a four-byte ordered column count,
and one frame per column. A column declaration contains frames for exact name
and canonical type enum name, one presence byte and optional four-byte field
ID, then one presence byte and optional structured type signature. A signature
contains a frame for its base name and four-byte parameter count; each parameter
contains a named-field presence byte and optional name frame, a numeric-value
selector byte, and either an eight-byte integer or recursively encoded signature.
This contract does not use Java `toString`, display type text, or available-column
ordering. CREATE resolves an exact spelling first, otherwise a unique
case-insensitive user spelling; ambiguity is rejected. An already bound
column must match its exact persisted connector spelling, including on rebuild
and query dispatch. The fingerprint is a schema declaration binding, not proof
of physical table incarnation or field-ID lifetime across a format's history.

Current hard bounds are 50 MiB per scalar Bloom artifact, 100,000 retrieval
candidate rows per plan and 1,000,000 source objects per Native build. These are
fail-closed resource limits, not capacity claims. Oversized inputs retain the
ordinary SQL path where one exists or fail before dispatch with a specific
validation error; they never produce a silently partial result.

## Scope and execution boundary

Pangrova has two deliberately separate index families:

- JVM file-pruning indexes (B-tree, Bloom, prefix, N-gram Bloom, bitmap, hash,
  sparse, R-tree and GIN) implement `IndexStrategyProvider`. They produce small
  per-file metadata used to decide whether a split can be skipped.
  For Iceberg, each reported column's `totalSizeBytes` comes from the data
  file's physical size metric for that field ID. Missing or invalid sizes
  are recorded as `-1`. Position deletes change the live row count while
  the physical bytes stay unchanged until the file is rewritten.
- Retrieval indexes (HNSW, IVF-PQ, DiskANN and BM25) are immutable durable
  artifacts. Their build and query data plane runs only in the C++ Native
  worker.

`IndexType` owns the immutable `IndexPhysicalProfile` that selects the scalar or
Native family for DDL, lifecycle, coverage, cleanup, and persistence guards.
This classification does not advertise algorithm support: installed strategy
providers and the Native capability catalog remain responsible for their own
capabilities. Existing index type names, stable IDs, persisted paths, artifact
formats, and publication authority are unchanged.

An optional private connector SPI keeps format-owned index publication out of
both Pangrova index families. The Lance connector implements that boundary for
typed IVF_FLAT L2 and UTF-8 BM25 requests against an exact accepted snapshot.
The connector's original publication owner still requires independently
qualified build and observation workers. The trusted embedded Coordinator uses
the existing query journal and requires unfiltered SELECT on the original
column and ALTER on the original table before invoking the plugin. The
private ranked-plan compiler can add a score to a single, untransformed
projection of that exact snapshot. The private execution path uses one live
output stage and enumerates the original whole-source splits before binding a
qualified Worker. The existing read owner must supply the retained snapshot
pin; the stage does not register a public SQL capability.

The Coordinator is a control plane. It resolves metadata, chooses a canonical
Native capability, pins a source snapshot, creates durable work pages and
dispatches ordinary canonical v2 tasks. It never builds, loads or searches an
ANN graph in the JVM.

## Code ownership

Index state and index orchestration have separate owners:

- `pangrova-indexing` separates API/SPI, common Codec, builtin strategies and Core
  orchestration (see `pangrova-indexing/README.md`). Persistence ports and their
  immutable values live in `pangrova-metastore-indexing-api`. The Coordinator uses MetaServer
  for build claims. Renewal and release must identify the original holder
  and generation. Backend failure leaves ownership unresolved.
- Serving a built index requires an authorized published revision with its
  original artifacts. A build claim alone cannot make a descriptor readable.
- Planner derives scalar predicates with one physical scan as their provenance.
  Self-joins and unions retain their full split sets when provenance is ambiguous.
  Coordinator looks up READY descriptors for the bound tenant and matching columns.
  Indexing evaluates predicate compatibility and applies pruning.
- `org.pangrova.coordinator.indexing` handles SQL entry, split dispatch and
  lifecycle integration. Vector search recognition and retrieval-plan selection
  belong to Planner; the Coordinator supplies the authorized index descriptors
  through the existing lookup. Indexing Lifecycle owns index build, publication
  and maintenance and does not need Planner or Calcite.
- Index generation has exactly one owner: the indexing store allocates and
  fences generations, and the coordinator adapter may only advance them through
  that store.

## Protocol descriptor boundary

`index.proto` defines descriptor-only interchange vocabulary. `IndexManifest`,
`IndexGenerationRef`, and protobuf `GenerationState` do not own runtime index
state, active-generation selection, publication epochs, checksums, analyzer
identity, or corpus statistics. MetaServer owns the scalar index directory, the
original generation transcript and the revision that made it active.
`IndexDescriptor` and `IndexGenerationManifest` are projections of these facts.

Workers receive the narrower `ArtifactBinding` projection of a published
generation. Native BM25 reads analyzer identity from binding properties and
corpus statistics from the `BM25_CORPUS_STATS` artifact. The descriptive proto
fields must not be used as a second manifest implementation. Clarifying this
boundary changes comments only: the wire schema and canonical protocol
descriptor hash are unchanged.

## Canonical retrieval contract

Every retrieval algorithm is identified by the existing generic protocol
objects:

- `CapabilityRef` identifies the exact build or retrieval semantics, version
  and signature.
- `ArtifactFormatRef` identifies the immutable binary format and Native writer
  build.
- `ArtifactWriteBinding` fences a build work page and its staging output.
- `ArtifactBinding` binds a published generation and its source-object-scoped
  objects to a query task.
- `RowLocatorContract` defines how candidate ordinals map back to source rows.
- `ExecutionPolicy` defines coverage, retry and fallback policy.

There is no vector-specific task, heartbeat, result HTTP endpoint or Java
serialization format. Algorithm names in SQL catalog properties are resolved
fail-closed to canonical references from `BuiltInCapabilityCatalog`; unknown
names are rejected before dispatch.

## Durable build flow

For CREATE INDEX and ordinary rebuilds, the Coordinator resolves the
tenant-visible catalog deployment and borrows the query's connector handle.
It checks the deployment again after reading the table schema and collecting
snapshot inputs. A catalog replacement during either read invalidates the
selection, even when the name is unchanged. Format B-tree metadata reads
also require the original deployment. Publication still checks the execution
owner and source identity at commit.

The indexing service subscribes to connector commits through the catalog
registry. The registry installs the same durable sink on existing serving
handles and on each new or reloaded connector before exposing it to queries.
Generated writes require the current handle to have acknowledged that sink.
Dropping a catalog revokes its admission immediately. Reusing the name or
changing the provider requires a fresh registration. A connector without
commit notifications can still serve ordinary reads.

<!-- behaviour: index.build-claim-ownership -->

A managed scalar declaration and its build identity enter MetaServer together.
The identity consists of the table root, index UUID and generation. Each work
claim adds a fresh attempt ID and the current Coordinator enrollment. Claiming
an occupied generation fails even for the same attempt. A different generation
has independent ownership. Heartbeat and release require an exact match, so a
delayed operation cannot change a replacement. Heartbeat time comes from
MetaServer. Communication failures propagate to the caller. A claim conveys
neither permission to read source data nor the right to publish output.

Only a complete active scalar manifest can supply split hints. Its source,
snapshot, generation, format, mapping digest and selected deployment must
agree. A replacement becomes visible as a whole. Staged files cannot
participate in pruning.

1. Index DDL stores an `IndexDescriptor` in `BUILDING` state.
2. `DurableIndexBuildService` validates the indexed column and resolves the
   declared algorithm to a canonical build `CapabilityRef` and
   `ArtifactFormatRef`. The Coordinator must have a versioned output role
   for the writing tenant. It binds the staging root and transfer limits
   to the original build attempt.
3. The service records a durable snapshot-pin intent, pins the immutable table
   snapshot through the authorized connector, validates the pin, enumerates source
   splits and persists source-map, reduction and finalization pages in
   `GenerationJobStore`. An empty table uses a logical empty-snapshot pin without
   connector I/O. Job creation and the PINNED ledger binding commit in one
   transaction.
4. `DurableGenerationDispatcher` leases pages and dispatches normal v2
   `TaskRequest` objects with an `ArtifactWriteBinding`.
5. A Native worker verifies capability, format, fencing token and resource
   grant before building an immutable artifact object.
6. The Coordinator validates task reports and checksums, then atomically
   publishes the complete generation. Failed or superseded attempts cannot
   publish.

Native reports staged outputs for successful attempts. A cancelled attempt
reports its physical execution drain even if staging had already finished.
The Worker preserves the same cancellation outcome in the seal response and
the terminal status report. During shutdown, the dispatcher stops issuing work
and keeps its task identities until it receives exact drain receipts. A drain
timeout leaves those identities in place and fails shutdown.

Retries reuse stable work-unit identities while attempt IDs and fencing tokens
advance. No in-memory build state is authoritative. Publication revalidates the
exact durable and connector pin; cancellation of an expired or revoked job is
fenced by the current publication owner, epoch and token. Dropping an Iceberg
source table makes its pinned snapshot unavailable, so the dispatcher cancels
the affected job. A maintenance scan is only a candidate list. Cleanup rechecks
the current build binding, active
generation and execution references while claiming the exact ledger row. The
durable transition to `RELEASING` prevents new job binding and retention before
the connector release happens outside the cleanup transaction. An uncertain
connector outcome remains `RELEASING` for exact, idempotent recovery.
With automatic rebuilding disabled, the leader consistency scan still retires a
READY Native generation when the authorized connector reports a different
current snapshot and validated inventory is available. Retirement atomically
marks the descriptor STALE and its exact ACTIVE manifest RETIRED, unless a
replacement build is already reserved. The retired index is no longer selected
for new queries, including new explicit historical reads; those queries use an
ordinary scan where available or fail closed if an exact index is required.
Existing retained executions keep their immutable generation and pin. Separate
pin maintenance can release it after the normal grace interval and only after
all durable execution references have drained. An explicit rebuild can reserve
a replacement from the STALE descriptor; this scan does not submit an automatic build.
Unknown source state and failed validation never trigger retirement.
The retirement record stores the retirement instant and reason on the immutable generation
manifest itself, in the same transaction as the pointer change. Later descriptor
edits do not reset its grace interval. The upgrade conservatively starts grace
at migration time for previously retired manifests whose exact time is unknown.
A maintenance release claim stores a 15-minute retry due time before connector
I/O, and due candidates are ordered by their effective due time, not permanently
by creation time. A failed oldest connector operation therefore cannot
monopolize the bounded batch. Neither grace nor retry expiry overrides live
execution references or releases an ACTIVE generation of a live index.
Periodic READY/STALE consistency and grace-expired DROPPED cleanup walk separate
durable keyset sweeps, ordered by immutable index ID. Each page uses a
fixed upper bound and database LIMIT; DROPPED candidates also use the strict
database grace cutoff. Progress is acknowledged only after processing a page
and a monotonic revision prevents competing or pre-wrap completions. A restart
can replay the last unacknowledged page, while new or newly eligible descriptors
behind the cursor are visited on the next sweep. This cursor is only scheduling
progress and never substitutes for state, generation, lifecycle or pin fences.

Operator pressure observations sample at most 1,001 Native ledger rows per
unreleased state with the existing state/creation-time index. The reported
count is a lower bound when the per-state 1,000-row cap is exceeded, with an
explicit truncation indicator, oldest unreleased intent age, and sample age.
The maintenance leader caches observations; stale, failed, or demoted samples
are not reported as live counts. Metric collection reads only cached samples. These are Native intent-pressure gauges, not physical retained
bytes, scalar counts, tenant quota enforcement, or an estimate of reclaimable
data.


Scalar index snapshots are construction holds, separate from query-owned snapshot
references. The pin owner must persist an exact attempt-owned pin intent before the connector
operation. A successful synchronous scalar build must exhaust each source cursor
and seal the engine's wrapper against further row reads, then records durable drain evidence
before releasing its build claim. An acquisition failure before reading can
also record drain. A failed cursor close prevents the entire attempt from
recording drain, even if the cursor reports itself drained or a later file
closes successfully. The leader releases a drained hold only after the exact
generation is durably published or terminal and the attempt no longer owns a
claim. Release attempts are fenced and retried with a durable retry timestamp.
An expired claim is not proof the reader has stopped; exceptional or legacy
attempts without positive drain evidence are not newly released by this
scheduler and require explicit reconciliation; the existing legacy DROP path
is unchanged. A revoked or changed source scope may defer cleanup.
This evidence covers the engine's synchronous source-reading stack; it is not a
general-purpose proof of connector-internal asynchronous resource closure.
Query-owned and unrelated table snapshot references are never released by this
scalar construction cleanup.

Ordinary query snapshot identity is not itself proof of a connector-owned
physical hold. In particular, Iceberg's process-local query snapshot registry
pins the selected identity for planning continuity but does not create an
Iceberg table tag. External snapshot expiration can therefore race ordinary
historical reads unless an independent connector retention obligation protects
them. A future physical query hold must persist an exact execution/source/
snapshot intent under the admitted execution-anchor fence before worker
dispatch, validate the connector-owned hold, seal read admission before
release, and retain uncertain holds until the actual readers drain. Neither
elapsed time nor coordinator lease expiry alone proves physical read drain.

A persisted unbound submission is recoverable only if its exact generation,
source snapshot and durable authorization still match a live build reservation.
Online replacement resolves the staging reservation rather than the active
descriptor's generation. Recovery does not synthesize a missing submitter or
release a pin when the current source obligation remains uncertain. A stale
reservation with neither a durable pin intent nor a job is fenced as failed
after rechecking the same reservation, allowing an authenticated explicit
rebuild; recovery does not issue connector operations for that reservation.

Native submission identity is distinct from the logical index generation.
The initial descriptor or staging-generation reservation persists a unique
submission ID; restarting a failed staging reservation creates a new ID,
even for the same snapshot and logical generation. Admission retries and
unbound recovery reuse the existing ID, job, page identities and artifact
directory. DDL and refresh capture the attempt before the admission transaction
and carry it through submission and failure; a late callback cannot look up
or fail a newer reservation, even when timestamps coincide.
New submissions use a per-attempt directory; terminal attempts
remain in history and are cleaned up by their exact pin owner. There can be
only one live or published Native job per logical generation; other artifact
types retain generation uniqueness. Recovery never reattaches a superseded
unbound pin to a replacement reservation.

The original owner, job, path and publication authority must remain bound to the attempt.


Snapshot holds in Iceberg and Paimon use one canonical persistent owner tag:
`pangrova_index_<sha256-index-id>_v3_<generation>_<hex-attempt>_<hex-token>`,
with lowercase UTF-8 hexadecimal fields. Acquisition, validation and release
operate only on the exact canonical owner-and-snapshot tag and verify its actual
SDK snapshot reference. Repeated acquisition and release are idempotent, and a
separate owner's hold remains independent. Unknown tag names cannot supply
owner evidence or authorize release. If an index namespace contains such a
tag, owner enumeration fails closed so the cleanup coordinator retains the
descriptor for reconciliation. Table-wide retention observation conservatively
retains the actual SDK snapshot reference of unknown Pangrova-prefixed tags,
never the token guessed from their name. Unknown tags are not rewritten or
removed. Connectors verify physical references; the coordinator's durable
scalar or Native pin ledger alone authorizes index-owned detach. A canonical
tag without that exact ledger owner is not proof of drain and is retained.
A bound INTENDED job is not eligible for automatic acquisition or query
retention; current recovery replays only unbound, admitted reservations.

Paimon checks the actual tag and its retention duration. The SDK's grouped
snapshot view omits this duration. A finite lifetime cannot qualify an index
pin, even when another permanent tag retains the same snapshot. Index
acquisition, discovery and release check the individual owner tag. A
case-ambiguous name or a tag still visible after SDK deletion leaves the
owner unresolved. Ordinary Iceberg and Paimon reference mutations cannot
replace or detach tags in the reserved owner namespaces.

Scalar construction pins also persist the exact selected physical owner before
the connector operation. The drain and terminal-generation fences still apply.
Iceberg acquisition and release compare the original owner against one actual
table metadata base and use its atomic metadata CAS. A same-name replacement
cannot acknowledge release of the original hold; an absent canonical tag is
idempotent only on the verified original owner. Historical scalar pin rows
without physical owner evidence remain unresolved, even if their historical
state says RELEASED; this does not assert that an actual provider hold remains.
No historical state or owner proof is rewritten from current names. Ordinary Paimon scalar acquisition and reads remain supported,
but its current tag mutation has not qualified incarnation-atomic release.
Such holds are retained until a qualified provider-specific release proof is
available; this can delay physical snapshot reclamation.

Paimon stores tags as `tag-<name>` filenames. With the current decimal
signed-long snapshot ID (at most 19 digits), non-negative integer generation
(at most 10 digits), and the longest controlled generated attempt (39 ASCII
bytes), the filename occupies at most 215 ASCII bytes, within the common
255-byte component limit. This does not imply an unlimited opaque-token
storage capacity: future connectors with longer or nonnumeric tokens must
validate the storage limits and version their canonical encoding deliberately.

The durable commit log and elected consistency scheduler are the single
index-maintenance lifecycle. Workload advice does not infer index health,
coverage, recall or rebuild work from invented descriptor counters or default
memory and vector-size estimates. Algorithm quality and operational
recommendations require independent qualification.

Incremental index maintenance observes lineage before opening the snapshot file inventories. For a forward commit, the Connector uses one bound table observation, reads each immutable inventory once and derives the file delta from the same target inventory used for coverage validation. Replayed or superseded snapshots require only the lineage decision.

`IndexGenerationCoverageReader` is the shared coverage authority for periodic consistency checks and commit-driven refresh. Scalar indexes read exact `index_file_mappings` for the active generation. VECTOR and INVERTED indexes instead read the active generation's atomically published `artifact_build_jobs` record and validate its pages, source allocations, output roles, counters and canonical manifest digest before returning source-object paths. Zero-row source partitions remain part of that coverage; scalar mapping counts are never used for Native indexes. Missing, unpublished, corrupt or incomplete Native evidence fails closed and cannot be interpreted as exact coverage.

For a published Native generation, each output must belong to the staging
directory for its original page and fencing token. Coverage checks the
provider, object key, byte count, version and common storage scope against
the persisted receipts and compares the manifest digest with the accepted
publication. A later read still needs its
own storage authorization and the exact published object versions.

A READY scalar publication at the current snapshot is checked using the exact
selected source identity, indexed declaration and verified inventory, not a
path-only listing. A missing or extra physical file in its published mapping
set fences the descriptor to STALE even when automatic rebuild is disabled.
The existing generation, references and pins remain intact. When enabled, the
STALE phase reserves a complete replacement without copying untrusted mappings.
An unknown source observation is not proof of a coverage deficit.

Periodic scalar checks, status reporting and admission of incremental reuse
validate the exact ACTIVE generation and its complete mapping metadata in one
repeatable-read snapshot. The verifier uses the same canonical digest transcript
as publication, checks aggregate member/row/byte counts, and compares known
physical row counts with the selected connector inventory. A changed publication
is a deferred observation, not an inconsistency. A proved inconsistency fences
the base without releasing retained ownership. Common metadata reads stream the
ordered mappings; a Unicode ordering difference requires the original Java
ordering. Ordinary hot-path query artifact lookup does not scan the whole
manifest. This metadata proof is not verification of physical object bytes.

A missing current snapshot ID does not itself establish an empty source.
Scalar maintenance admits EMPTY only from an exact connector-selected read,
matching declaration and incarnation, and a proven complete zero-file
inventory. A healthy zero-member publication is unchanged. Inconsistent
aggregates or mappings enter the same fenced STALE and complete replacement
lifecycle, with the selected EMPTY identity rechecked before publication.
The first nonempty snapshot can replace that empty publication without
reusing mappings only when the connector proves the canonical empty identity
of the same physical source. Unknown ownership, missing exact evidence and a
changed incarnation require explicit authorized rebuild; maintenance does
not adopt a same-name replacement table or release old ownership.

A Native build captures the selected snapshot, schema and physical source
owner from one exact connector selection and revalidates that owner against
the connector before pinning, after pinning and after enumerating inputs.
The canonical generation dependency set includes SOURCE_SNAPSHOT,
SOURCE_SELECTION and SOURCE_OWNER; the same digest follows the job, dispatch,
publication and query dependency comparison. The physical owner is distinct
from the selected source hash and identifies the connector-observed table
incarnation and location; admission separately revalidates the catalog
deployment. Neither proof is inferred from a table name or snapshot number.
A publication missing the complete source proof cannot establish ownership or
admit retrieval. Status separately verifies the immutable artifact publication
and ACTIVE index manifest before counting source allocations; source authority
alone is not evidence of Worker artifact health or ANN recall.

A READY Native generation whose source snapshot and validated source inventory
are unchanged does not schedule a replacement on repeated consistency cycles.
An exact original published job and manifest establish the owner of a future
full replacement even after retirement and legitimate expiry of the original
snapshot. The selected target must still have the same physical owner and
acquire an independent live pin. This does not authorize reading or reusing old
artifacts, releasing old ownership or adopting a different table incarnation.
An original publication lacking the owner proof requires explicit authorized
rebuild.

## Query flow

1. The planner recognizes `ORDER BY <distance>(vector, literal) LIMIT k`.
   Candidate lookup must read the READY descriptor and its ACTIVE publication
   in one consistent view of the selected source snapshot. Native
   candidates must also match the exact source, artifact role/format and writer
   identity. Among compatible candidates, the planner checks metric, dimensions,
   filter eligibility and the existing bounded work budget before choosing in
   deterministic index-ID order. An ineligible candidate cannot suppress a
   qualified alternative; the order is not an ANN quality ranking.
2. The plan carries the canonical Native retrieval `CapabilityRef`, a bounded
   search budget and the index generation identity.
3. The Coordinator resolves that generation through
   `PublishedGenerationBindingResolver`, checks source-snapshot coverage and
   materializes source-object-scoped `ArtifactBinding` objects for each task.
4. Normal distributed task routing selects workers advertising the exact
   capability and compatible artifact format.
5. Native operators load the immutable artifact, execute local retrieval and
   emit canonical candidate rows. Native merge operators produce the global
   bounded Top-K. BM25 resolves equal-score ties by the source object's
   immutable physical row position before local truncation, not by postings
   build order. Hybrid fusion compares the same lexical source, snapshot,
   object and numeric position tuple as Native Top-K; the task-local encoded
   key preserves that ordering and is not a persisted artifact format.
   Existing artifacts require no rewrite; mixed-version retrieval producers
   and reducers are not qualified for identical boundary ties during rollout.

When one indexed Parquet file is scheduled in several byte ranges, Native
searches its artifact once per retrieval node. DiskANN, HNSW, IVF-PQ and BM25
share the selected file-global row positions across that file's ranges. BM25
also shares exact scores by row position. Each reader emits only the selected
rows in its own row groups. Ranges must identify the same physical file at the
bound snapshot and must be disjoint. Overlapping ranges fail before artifact
reads.

An unindexed SQL distance query, including one with no eligible index at its
selected snapshot, remains an ordinary Native Substrait scan/sort. Explicit
MATCH/BM25_SCORE still requires a qualified Native BM25 publication; an index at
another snapshot cannot satisfy that contract.
It does not enter a Java brute-force implementation. Missing, stale,
incompatible or incomplete artifacts follow the explicit `ExecutionPolicy`;
they never silently return an empty or partial Top-K.

## Schema evolution fencing

Schema changes require a durable operation record. The following rules
apply before a connector mutation can affect index eligibility.

1. Before connector DDL starts, the Coordinator claims the canonical source
   table scope (and the rename target), inserts an `INTENDED` operation, and moves
   affected non-dropped descriptors to `STALE` in the same transaction.
2. Only a successful connector mutation records `COMMITTED`. The Coordinator
   applies the exact operation before returning SQL success. Descriptor transitions
   require the original fence, state, generation and update timestamp to match.
3. The maintenance leader recovers bounded batches of unapplied `COMMITTED`
   operations. It cannot infer success from connector schema equality
   or from a missing table. A crash leaving `INTENDED` or an uncertain connector
   result leaves the scope claimed and requires authoritative outcome evidence.
4. An exact post-operation table identity allows table and column renames to
   rebind descriptor coordinates. Confirmed table drops and observed indexed
   column drops drop the affected index. Other compatible changes keep the index
   `STALE` for rebuild; text-sensitive `INVERTED` and `GIN` indexes are dropped on
   confirmed incompatible type changes. Missing or mismatched identity retains
   the old binding conservatively as `STALE`.

The journal states are `INTENDED`, `COMMITTED`, `APPLIED`, `ABORTED` and `UNKNOWN`.
Only failures proved to occur before connector mutation may abort and release
claims; generic connector failures are `UNKNOWN`. Descriptors remain fenced
until explicit rebuild. The periodic consistency and failed-build recovery paths
do not reserve generations for these schema-fenced descriptors or for STALE
descriptors without a current v2 fingerprint. The reservation operation must compare the persisted schema fence
and the descriptor in the same atomic update. Only explicit DDL that supplies a newly validated v2 fingerprint can reserve a
replacement once the journal has released its scope. Ordinary data-induced
STALE generations with intact schema declarations remain automatically
rebuildable. This leaves old manifests and snapshot pins intact until their
normal retirement barriers. Periodic reconciliation also inspects external schema
drift that bypassed Pangrova DDL and durably fences missing tables, missing
indexed columns and mismatched types. See the schema ownership details below.

Query dispatch independently verifies the descriptor fingerprint against the
exact `ConnectorReadSchemaIdentity` captured by the planned scan. Scalar pruning,
vector search and Native BM25 all use this guard. Missing schema evidence, a
missing indexed column or a fingerprint mismatch excludes the index for that
read. Selected read declarations may be historical or superseded since
planning; only independent current-source reconciliation may persist a fenced
`SCHEMA_MISMATCH` journal entry. Multiple scans
of the same table are eligible only when their selected schemas agree, so a
self-join across different snapshots or declarations never borrows the first
scan's index binding.

## Algorithm and format identities

The built-in catalog currently defines these independent contracts:

| SQL algorithm | Build capability | Retrieval capability | Artifact format |
|---|---|---|---|
| HNSW | `pangrova.artifact.build.hnsw` | `pangrova.retrieval.vector.hnsw` | `pangrova.hnsw.segment` |
| IVF-PQ | `pangrova.artifact.build.ivf_pq` | `pangrova.retrieval.vector.ivf_pq` | `pangrova.ivfpq.segment` |
| DiskANN | `pangrova.artifact.build.diskann` | `pangrova.retrieval.vector.diskann` | `pangrova.diskann.segment` |
| BM25 | `pangrova.artifact.build.bm25` | `pangrova.retrieval.text.bm25` | `pangrova.bm25.segment` |

Capability signatures and format schema hashes are compatibility boundaries;
matching a human-readable algorithm name is insufficient.

## Selected scalar source identity

The semantic scalar writer `pangrova-scalar-selected-source-owner-v4` stores
the connector's exact selected immutable source identity in the existing
generation manifest `source_id`, together with its independently validated
physical owner and canonical source-authority header digest. Numeric snapshot
IDs, table names and file paths are not table incarnation identities. The
single full manifest digest begins with that same canonical header and commits
the exact mapping transcript; owner qualification is constant-sized and does
not scan the old mappings. Query admission requires the current writer,
verified header, exact selected identity, snapshot and indexed-column schema;
the repeatable-read L2 lookup checks the exact ACTIVE publication and its header
once per selected index, not once per data file. Unavailable or mismatched
evidence preserves the ordinary scan. Native retrieval retains its separate
qualified-table source and artifact contracts.

The owner witness is obtained from the connector's exact selected read before
build and rechecked before publication. It survives ordinary expiry of an
older scalar construction snapshot. Maintenance may then fully rebuild the
complete current inventory only under the same authenticated physical owner;
it cannot silently bind a replacement table or infer a previous owner from a
snapshot number, path, table name or selected-source hash. Unknown historical
writers and invalid owner headers remain unqualified and require explicit
authorized rebuild. Previous scalar manifests and Native manifests have no
invented owner witness, and the scalar artifact bytes themselves are unchanged.

The old generation and artifacts remain under the established retention
lifecycle. A compatible READY forward refresh may reuse immutable scalar file
mappings only with the retained source identity, same physical/schema owner and field-ID
namespace, connector-proved pairwise scalar values, and a complete forward file
delta matching both inventories and published base coverage. Iceberg uses its
immutable physical file values.

For Iceberg tables with original publication receipts, automatic scalar
refresh can reuse the previous generation's file mappings across successive
appends. Enable `indexing.consistency.auto-rebuild-enabled` to run
the periodic refresh. The previous index must be READY and fully cover its
original snapshot. Both SDK snapshots must share the same physical table,
field namespace and schema, have no delete manifests, and prove the same
number of data files as their exact selected inventories. Every original
Parquet file must retain its row count, size, storage revision and checksum.
The service builds new artifacts only for added files and publishes the
complete successor generation. A changed object version at the same path,
a missing parent, a schema change or a non-append operation disqualifies
reuse. Each parent link must account for a positive number of added files.
The check reads the selected metadata and follows at most one link per
added file. A full replacement still requires independent source authorization.

Paimon permits append-only reuse only with both
exact selected raw snapshots, the same physical owner, schema ID, declaration
and options, no merged/deletion-vector read, and equal complete retained SDK
file metadata. Selected-source field IDs alone are not reuse evidence.
When the original physical owner is verified, an unavailable retained mapping
proof, unsupported reuse contract or unqualified mapping set takes the full
replacement path. STALE generations normally rebuild in
full. The sole destructive reuse exception is a scalar Iceberg v2 generation
invalidated by a source DELETE/MERGE commit: complete forward selected
inventories, unchanged file metadata and sequence numbers, and ordinary
unencrypted Parquet position-delete-only scans must all be proven. Equality
deletes, Puffin/deletion vectors, unknown formats and schema/incarnation
changes cannot authorize reuse. Ordinary READY forward refresh also checks
actual selected delete manifests rather than assuming every source commit was
observed: if live deletes exist, the same position-delete proof is required.
Scalar artifacts only prune absent files;
ordinary retained splits still apply the target snapshot's row visibility.
This does not enable row-visibility-sensitive Paimon reuse or new Native
retrieval routes; hosted Native execution/provider qualification is separate.

Install migration V224 and the current scalar semantic writer together. Only
the v4 owner-qualified publication participates in scalar index admission.
There is no legacy writer compatibility path, artifact wire change or change
to the Native source identity.

## Scalar build attempts

Each scalar build submission owns a UUID. The claim owner and the physical file
path both carry that identity. A writer uses
`v3/{catalog}/{schema}/{table}/{indexId}/g{generation}/{attemptId}/{dataFileHash}.idx`
relative to the index root. Reads and mapped-file cleanup use the stored path.
A delayed write by an expired owner can finish in its own directory after takeover
without changing the replacement’s bytes.

Before writing, the owner persists a scalar artifact intent bound to its exact
generation, attempt UUID, source file and canonical artifact path. A successful
physical close transitions the intent to `DRAINED`; publishing a file mapping
consumes the intent within the same mapping transaction. A rolled-back mapping
therefore leaves durable ownership evidence.

The collector considers only drained intents older than the grace interval,
with no exact owner claim or mapped reference. Under the index lifecycle lock
it checks the canonical path and persists `DELETE_PENDING` before removing the
artifact. A failed delete or acknowledgement leaves a retryable intent. Each
bounded poll durably advances a separate monotonic queue priority, not the
drain evidence or deletion authority, so an unavailable oldest batch cannot starve
later eligible work across collector restarts. A dropped
descriptor cannot be purged before its outstanding intents retire.

A crash before recording a successful close, including an uncertain write or
a crash immediately after close, leaves `WRITING` quarantined. Time alone cannot
prove the writer stopped. Reconciliation requires independently confirmed
writer quiescence; this implementation does not automatically reclaim those
files or infer ownership for untracked pre-migration artifacts.

Obsolete mapped scalar artifacts use a separate durable retirement handoff. The
generation-fenced mapping transaction records the exact last unreferenced path,
source file and original descriptor scope before committing. A path-scoped
transaction fence prevents new mappings or scalar pre-write intents from
referencing a pending or deleted retirement. The collector rotates a bounded
durable queue, rechecks references and descriptor authority, and confirms
idempotent physical deletion before recording a permanent completed receipt.
No mapping-removal response alone authorizes deletion. Completed receipts are
retained until a separately proven namespace/nonreuse contract permits removal;
unknown delete outcomes remain retryable. A dropped descriptor cannot be
purged while a pending retirement still requires its authority.

Only the verified v3 attempt-scoped layout is reclaimed automatically, including
a path copied into a later generation. Unknown legacy layouts, changed roots or
scope mismatches retain their durable receipt for explicit reconciliation.
Path reuse requires an atomic absence check against the current metadata revision.

### Native text and vector artifact retirement

The Coordinator needs a separately signed retirement role for the tenant
and storage root that produced the index. Supply all three deployment
arguments together, `--native-index-retirement-trust-key`,
`--native-index-retirement-release` and `--native-index-retirement-settings`.
The signed configuration binds the storage route and the retirement
credential reference. Keep this credential separate from the Worker read
credential. On versioned S3, scope it to read and delete specific versions
under the original artifact prefix.

`DROP INDEX` retires the active Native manifest in the same transaction as
the descriptor. Existing readers keep their original pins. After the
grace period, the collector matches the retired generation to
the original published job and snapshot pin. An outstanding reader blocks
reclamation. Each pass examines at most eight publications and four
outputs per publication. It records absence for the exact version of each
object, preserving newer versions at the same key. A subsequent pass can
seal the job only after confirming the published object count, total bytes
and all version receipts. Intermediate work files such as BM25 statistics
shards are outside the published manifest totals. They still require their
own exact deletion receipts. A successful SQL drop alone cannot establish
physical removal.

### Scalar failure and recovery

Initial and online scalar build failures use one reason-preserving generation
fence. An initial failure moves only the exact `BUILDING` descriptor to `STALE`;
an online failure marks only the matching staging row `FAILED` and leaves the
active manifest readable. A DROP, publication, or replacement that wins the race
causes the late failure to lose its fence, with no unconditional state-update
fallback.

Scalar DDL registers every submitted build completion with its executor, and
closing that executor drains the registered completions within the existing
shutdown timeout. Closing an executor therefore cannot abandon an admitted
build with its descriptor still `BUILDING`. A failure while processing a
completed build is recorded through the same reason-preserving failure fence as
a build failure, so a publication error never leaves a descriptor `BUILDING`
without a recorded reason.

Startup and periodic recovery inspect initial `BUILDING` descriptors, failed
initial-generation rows left by a committed failure fence, and `READY`/`STALE`
descriptors with online `BUILDING` rows. The stuck threshold uses
the later of the generation timestamp and claim heartbeat. Recovery must recheck
that threshold with the descriptor, staging row and claim in the same atomic
operation that fences the failure and expires the claim. Mapping writes and publication
serialize on the same descriptor authority, so an old attempt cannot write a
mapping or publish after takeover.

After the failure fence commits, cleanup atomically removes the exact failed
generation's mappings and records the same durable path retirement receipts
used by mapped-artifact GC. A replacement reservation that restarts the same
failed generation performs that handoff in its own transaction. An older
recovery pass cannot retire mappings belonging to a newer reservation or DROP;
observed paths alone never authorize external deletion. Recovery can submit a
snapshot-pinned replacement once the durable handoff commits, without waiting
for unrelated physical deletion. Startup recovery runs before GC, consistency
and commit-driven refresh schedulers start. Native retrieval jobs retain their
own durable dispatcher/publisher recovery protocol.

After DROP and snapshot-pin checks, the collector retires every exact mapped
path through the same transaction; shared references remain intact. The
descriptor is retained until mapped rows and pending receipts have drained.
Physical deletion happens in a later bounded GC pass, not in the descriptor
purge transaction. Direct descriptor purge refuses remaining mapped rows rather
than relying on cascading deletion.

The collector prepares one mutation per index and binds typed arrays for each cohort. Cohort size changes only the bound data.

Obsolete mappings are removed in bounded batches under the observed descriptor
row lock. Removal checks the exact mapping identity and verification timestamp.
The transaction reports only the paths with no remaining mapping, so a current
generation can keep using a shared physical file. File deletion follows commit.

## JVM encoded-data ownership

Indexing API owns encoded index data and pruning hints. Bloom and N-gram arrays,
bitmap payload snapshots, bounding-box coordinate snapshots and row-group BitSet
snapshots cannot mutate their owning object. Bloom evaluation uses independent
read-only ByteBuffer views; Common decodes those views into owned words without
retaining an input alias. Bitmap membership and R-tree coordinate access use
focused methods, avoiding bulk copies in predicate evaluation and tree building.
Serialization may request owned snapshots. The binary layouts are unchanged.

This boundary does not yet establish immutability of arbitrary Comparable keys
or runtime wiring of every statistics DTO. The verified scope and remaining work
are bounded by the current Codec and evaluation tests.

Complete JVM BTree tuple keys now use `CompositeIndexKey` in Indexing API rather
than a Provider-private class. The generic comparable codec owns tag 11: a bounded
arity followed by typed scalar components. Keys require 2–1024 non-null components
of the exact supported immutable scalar classes (String, boxed numeric primitives,
BigDecimal, BigInteger and UUID). Nested tuples, mutable custom Comparable values
and incompatible comparison shapes are rejected. Existing scalar tags and the
common index envelope are unchanged; no historical data migration is introduced.

The builder skips rows with a null key component. Its payload does not prove
null-row coverage or the arity of an empty index. Consequently an empty key set
cannot justify `SKIP`, and a scalar predicate is not a complete tuple predicate.
Native split pruning currently handles single-column B-tree equality, `IN`, and
range predicates for exact String, Integer, Long, Float and Double wire values.
Composite tuple membership remains a JVM evaluation contract; composite B-tree
hints are not sent to the Native consumer.

## JVM indexing SPI

`IndexEngineRegistry` discovers the nine scalar strategies with ServiceLoader. Each
`IndexStrategyProvider` supplies the serializer for the raw data returned by its
builder. Server constructs the file codec from the same provider instances used
for building and evaluation. A duplicate type, a missing payload codec or an empty
production registry fails initialization. The common artifact envelope, checksum
and stable type IDs belong to Indexing Codec. The native VECTOR and INVERTED/BM25
paths use their own durable artifact formats.

## Scalar file-pruning query path

On managed S3 or OSS, a scalar hint for an ordinary Iceberg or append-only Paimon
scan needs two independently scoped object versions. The source receipt
identifies the data file. The active index mapping must match the artifact
receipt, tenant, catalog incarnation and revision, data path, size and
checksum. Only whole Parquet files without delete or merge dependencies
qualify. Both receipts must use the same provider. External registrations
and primary-key merges cannot use this route.

For OSS, the Worker acquires a read-only authorization for the original
task on its assigned Worker instance. All splits must belong to one managed
table, snapshot and storage scope. The Worker checks the task digest and
the active assignment before dispatch. The request cannot include writes
or operator bindings. A scalar hint additionally binds the original index
encryption settings (AES256 or KMS with the recorded key). This grant
does not authorize publication or a read on another Worker.

The Worker validates the index root under the authorized warehouse and
recomputes its storage scope separately from the table root. The Native
reader uses the recorded version ID under the task's read budget and
deadline. It never retries the current object at the same key. Index
evidence is optional for planning. A malformed version binding attached to
an exact scan is rejected before storage access.

During a single split's pruning pass the Native Worker opens a provider
session on the first admitted remote hint. Later hints can use the session
only under the same Worker storage binding, index root and scope. Each hint
still opens its own recorded version under a fresh read lease. All ranges
count against the same task budget. Cancellation and deadline checks apply
before each open and read. A failed read or checksum mismatch discards
the session without replaying the hint. The session ends with the pruning
pass, including early exclusion of the split.

Predicate analysis retains the selected immutable index descriptor. The ordinary
query dispatch path derives its snapshot from the already admitted
`ConnectorReadSelection`, not the optional time-travel override map. The typed
canonical Iceberg/Paimon data split must agree with the exact qualified source
and snapshot in both its outer identity and format detail. Only complete
snapshot reads qualify; ambiguous, unbound, mixed-generation or incremental
reads retain ordinary scan execution. Paimon bound physical split enumeration
uses the verified metadata owner's catalog identity and emits the same fully
qualified source identifier as Iceberg, without changing wire fields. Direct
SDK readers without that metadata owner retain their legacy leaf identity and
do not qualify for this hint path.

The Coordinator selects only the exact active artifact generation and snapshot.
It attaches the qualified L2 `IndexEvalHintDetail` values to canonical v2
file splits; it does not load scalar index artifacts. The older persisted L0
statistics and connector L1 path-only bounds cache lack selected schema
provenance and are not used for query-time skipping. Their component evaluation
contracts remain available for separate qualification; snapshot plus column
name alone cannot establish that bounds belong to the selected stable field
identity across schema evolution.

During commit processing the Coordinator accepts optional file statistics
only for the event's snapshot and requested paths. A duplicate, an unrelated
path or a different snapshot invalidates the entire statistics response before
persistence. A connector may omit files with no measurements. The Coordinator
keeps them unknown and takes build inputs from the selected file inventory.
A failure to authorize maintenance keeps the commit pending.

The Native Worker validates the hint's data-file identity, reads the mapped
artifact through its configured filesystem, and verifies its exact byte length and
SHA-256 against the published mapping. It checks the envelope version and CRC
on those same bytes, then evaluates membership or the sorted B-tree pages
before enqueuing the split for scan. Only a proven negative result skips a split;
missing, corrupt, incompatible or unsupported indexes retain it. Equality and
`IN` on canonical string, integer and boolean keys participate in the Native
Bloom path. Single-column B-tree equality, `IN`, and range predicates support
exact String, Integer, Long, Float and Double values. Java UTF-16 and
signed-zero ordering validates the serialized pages; predicate comparisons use
Velox SQL ordering (UTF-8 byte order, equal signed zeros, NaN above other values).
For NGRAM_BLOOM_FILTER the planner admits ordinary positive `LIKE` without
an escape clause. The Worker can use an ASCII literal and optional outer
percent signs. It validates the gram width and Bloom block geometry first.
HASH checks occupied slots and published cardinality using canonical
fingerprints. BITMAP checks the complete typed dictionary for string and
integral values and leaves Roaring row positions to the artifact reader.
Both support equality and up to 1024 values in an `IN` list. Partial
dictionaries, unsupported key types and ambiguous patterns keep the file.
BSI has no
registered scalar strategy. Paimon deletion vectors use their connector-owned
row-deletion path.
Calcite's [string literal wrapper](https://calcite.apache.org/javadocAggregate/org/apache/calcite/util/NlsString.html)
literals are unwrapped with `getValue()` before creating a hint: its
`toString()` returns quoted SQL with charset notation, not the stored value. Native
membership is checked against a Java-generated positive/negative byte fixture.
DATE, TIMESTAMP, DECIMAL, floating-point Bloom keys and other index types retain
the split until their cross-language value and artifact contracts are verified.
Multi-scan plans do not receive scalar hints until predicate provenance is
bound to a specific scan, because matching columns by name across joined
tables is insufficient to justify pruning either table.

`NativeTaskStats.index_splits_evaluated` and `index_splits_skipped` report
actual Worker decisions. An index-performance claim must use these counters
or scan I/O, not the Coordinator's earlier split-filter counters or Iceberg's
own manifest pruning statistics. The E2E regression reads the counters from
the Coordinator's accepted drain reports for the query's exact attempts.
Overlapping file min/max ranges distinguish native index pruning from
connector pruning.
This placement follows [Velox's split queue contract](https://facebookincubator.github.io/velox/develop/task.html):
the application decides which splits to add before the scan operator reads
them. [Iceberg's planning statistics](https://iceberg.apache.org/docs/nightly/performance/)
can independently remove data files using upper and lower bounds, so those
connector decisions must be measured separately.

## Distributed correctness invariants

- Every query and build uses one immutable source snapshot.
- Index builds that enumerate the current files select the snapshot and read its
  file set through one connector observation. Iceberg opens the catalog table
  once. Explicit historical reads continue to use the requested snapshot.
- Artifact generations are immutable and atomically published.
- Every object checksum, format identity and row-locator schema is validated.
- Workers must advertise the exact capability signature and compatible format.
- Work-page leases use the expiration in the authoritative lease record. Lease and publication fencing reject stale attempts.
- Durable snapshot-pin intents survive connector/job crash windows. Published
  retrieval pins are retained by exact live execution anchors while candidates
  hydrate source rows; superseded, dropped and terminal builds release them only
  after references drain.
- Candidate and merge budgets are bounded by the task resource grant.
- Global Top-K completeness is explicit; partial results are never silently
  presented as complete.
- Coordinator restart recovery uses durable jobs and manifests, not JVM graph
  state.

## Test gates

Changes to this path require:

- planner tests for algorithm-to-capability resolution and bounded parameters;
- protocol descriptor and capability inventory gates;
- Coordinator tests for snapshot binding, page fencing, publication and worker
  capability matching;
- Native build/query tests for every advertised artifact format;
- packaged JNI end-to-end tests that prove ordinary task routing, distributed
  local retrieval and global Top-K merge;
- static checks that no Java ANN engine, vector ServiceLoader provider,
  vector-result HTTP endpoint or algorithm-specific transport contract exists.

Index state-update contracts must preserve the requested fence and stale reason. The
legacy unconditional overload is not an implementation of optimistic concurrency.
The default timestamp-CAS, state/generation-CAS and reason-preserving overloads reject
unsupported calls before mutation; they never delegate to a weaker update or return a
synthetic success. The comparison and update must be atomic. A successful
fenced STALE update persists its reason atomically; non-STALE transitions clear it in
the reason-aware operation. Lifecycle transition validation remains the domain owner's
responsibility. Other persistence ports and remaining optional defaults still require
the planned domain/backend split; this state-update correction does not complete that work.

### Durable table schema operation ownership

An operation must claim the source and any rename target, capture the exact
descriptor revisions and fence conflicting builds before connector I/O.
The claim must identify the physical table and catalog incarnation. Recreating
a table cannot transfer the old claim to its replacement. Registration,
reservation and publication must check the relevant scope at commit.
The external connector call runs outside the state machine.

The connector DDL caller records COMMITTED only after the actual operation
returns success, capturing source and post-operation identity where supported.
A generic connector error is UNKNOWN, not an abort: it may follow an external
commit. A process loss can leave INTENDED; neither state is runnable work.
The bounded recovery loop applies only confirmed COMMITTED records, compares
the exact observed post-operation identity, and applies changes only to the
original captured descriptor fence. Missing/mismatched identity conservatively
keeps the descriptor STALE without rebinding to a replacement table. A failed
observation is deferred behind other committed operations. A connector without
an exact operation-outcome receipt cannot safely infer completion from a current
schema, so automated UNKNOWN recovery is intentionally unavailable. An operator
must inspect the operation ID and connector-side authoritative operation history;
the persistence inspection APIs distinguish unresolved from runnable operations.
No generic override or fabricated connector authorization is provided. Explicit
rebuild is required after an uncertain descriptor identity.

The operation record retains the claim across process loss.

A future connector can extend outcome recovery with an exact operation receipt
adapter, but only a receipt bound to the original operation and physical owner
may discharge an UNKNOWN claim. Observed column names, schema equality or
elapsed time alone are not sufficient. Until generation records carry their
physical owner, completed schema changes leave previously active indexes STALE
and explicitly rebuildable rather than automatically restoring READY.

The SQL coordinator emits `index_schema_operation_outcome_uncertain` with the
operation ID when the caller cannot establish the result. Inspect the durable
record rather than inferring its state from the log (a commit response may have
been lost after persistence). Under elected
maintenance, `index_schema_operations_unresolved` reports a read-only oldest-
first sample of up to 25 operation IDs, operation kinds, states and ages; an
additional row detects a truncated sample. UNKNOWN records are reportable
immediately; INTENDED records are reported after five minutes to avoid alerting
on ordinary in-flight DDL. Repeated reports are limited to every fifteen
minutes. These timings are observability only, never evidence of completion or
permission to release a claim. The diagnostic path does not call the connector,
change journal state, or prevent confirmed recovery on a diagnostic read error.

Iceberg's schema update commit and catalog rename return normally or throw;
its SDK's unknown-commit-state exception expressly leaves the outcome uncertain. Its
catalog drop boolean is not a durable no-mutation receipt across supported
implementations: the Hadoop catalog can purge data before returning a failed
filesystem deletion, and the JDBC client pool retries connection failures
including unknown transaction resolution. A false result therefore fails
closed rather than being logged as a successful drop. SQL `DROP TABLE IF EXISTS`
still returns a no-op for an initially absent table, before any mutation is
attempted; it does not conceal an uncertain result after the mutation call.
Paimon catalog alter, rename and drop provide no persisted operation receipt.
Neither connector's schema/metadata history by itself identifies this journal
UUID. The existing distributed data-write commit context is not a DDL receipt.

An eventual receipt-capable adapter must bind a caller-generated journal UUID
and canonical mutation digest to the exact format table incarnation, catalog
version, expected source identity and requested target scope. It must durably
and atomically record the mutation's result (committed or definitively no
mutation) with the connector operation, and support lookup of that exact
receipt following process loss. A missing receipt without a provider guarantee
of definitive non-execution remains unknown. Table-local metadata markers alone
cannot cover catalog rename/drop or survive deletion of the table; those need
catalog-level outcome authority. Do not implement a generic manual release or
infer success from schema equality, timestamps, or a subsequent absent table.

An authorized metadata operator may inspect unresolved records using the
read-only query:

```sql
SELECT operation_id, tenant_id, catalog_name, schema_name, table_name,
       event_type, state, created_at, updated_at
FROM index_schema_evolution_outbox
WHERE state IN ('INTENDED', 'UNKNOWN')
ORDER BY created_at, operation_id
LIMIT 100;
```

For the operation ID from a diagnostic or the result above, inspect its exact
claimed source and target names using a bound operation ID parameter:

```sql
SELECT catalog_name, schema_name, table_name
FROM index_schema_operation_claims
WHERE operation_id = :operation_id
ORDER BY catalog_name, schema_name, table_name;
```

Do not clear these records or their claims merely because the table appears
unchanged: the original connector operation could still be unresolved. This
journal is wired into the SQL coordinator's DDL path; other catalog mutation
entry points and third-party writers require their own integration with the
same ownership protocol rather than relying on schema observation as a receipt.

### Scalar key and value contract

The declared key order, exact selected source and typed value representation
are part of scalar index semantics, not merely the byte format. The single
current scalar writer is `pangrova-scalar-selected-source-owner-v4`. A manifest
without a verified selected-source/owner header cannot admit pruning, mapping
reuse or automatic rebinding. Ordinary scan, explicit authorized rebuild where
required, complete same-owner replacement and existing retirement barriers
remain the authoritative behavior. Native retrieval retains its separate
format and provenance gates.

The JVM selected scalar decimal contract preserves SDK precision and scale
as BigDecimal, with equality/range B-tree keys and scale-independent Bloom,
Hash and Bitmap keys. DECIMAL is admitted only for these qualified strategies.
Temporal/binary/typed-array scalar keys, Boolean Bitmap serialization, and
decimal Sparse/R-tree predicates require separate key-format and evaluation
qualification. Unqualified index definitions fail validation; old such
descriptors remain STALE with `scalar_value_contract_unqualified` and
require explicit authorized rebuild after qualification. Normal SQL types and
ordinary scan execution are unaffected. Native scalar pruning still excludes
decimal keys until the separate cross-runtime contract is verified.

A complete automatic rebuild first verifies the original physical owner, then
enumerates the exact target snapshot and writes all keys into a new generation.
Only separately qualified incremental maintenance copies reusable mappings.
Unknown owners or source declarations require explicit authorized DDL. Older
generations are retained under the ordinary publication and reclamation
barriers.

### Physical files versus logical pruning units

Scalar build and replacement resolve the persisted indexed-column fingerprint
against the connector's exact selected read declaration before copying or writing
mappings. The source-specific reader receives that selected immutable snapshot
and the exact requested file subset. It verifies membership, row counts,
sizes and format in the selected inventory, then retains only requested paths;
it never searches other tables or the latest snapshot for a file. Iceberg reads
the selected field IDs and manifest-owned Parquet files. Paimon resolves one
selected scan per generation and reads only independently readable raw files;
merged/deletion-vector inputs fail closed. A durable scalar build also requires
that the strategy consumes its entire cursor and that the observed physical row
count equals the selected manifest before it may write an artifact.
The selected-source reader is the only scalar admission route.
Retained tag-only readers and non-Parquet scalar paths require separate
qualification rather than an implicit current-schema fallback.

A split's physical inventory is used for scheduling and locality; it does not establish that an index on one of those files can exclude the entire split. File-level pruning must use the connector's independently prunable paths. For Paimon, reads that merge primary keys, read changes or use deletion vectors keep the whole logical split. The coordinator still reports all manifest-owned LSM files for locality. Ordinary append-only splits can use file indexes. For joins and runtime Top-K, every independently prunable file must supply complete, comparable bounds for the column; an unknown sibling keeps the split.
