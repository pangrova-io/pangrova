---
title: "Query Execution"
description: "End-to-end query flow, Calcite integration, exchange protocol, and write path"
sidebar_label: "Query Execution"
---

# Pangrova — Query Execution

> **Accuracy scope.** This is a living architecture document. Content explicitly marked
> draft, proposed, planned, phase, target, or remaining work is design intent rather
> than implemented support. For current behavior, code wiring and end-to-end tests
> take precedence.

> **Summary.** The end-to-end query lifecycle — parse, optimize, Substrait conversion, native execution — plus the REST API, the exchange protocol, and the write path.

The diagrams and interface sketches below are explanatory, not generated wire/API
contracts or evidence that all statement forms are supported. Native Flight serves
shuffle and results; the Worker JVM is not a result/shuffle batch relay. The canonical
v2 definitions and current JNI exports take precedence over historical snippets.

## Query session ownership

`pangrova-query` owns `api.session.QuerySession`. The immutable session borrows
its exact issued `ConnectorQueryAuthority`; copying a session never creates,
replaces or closes that lifetime. Tenant/property enrichment retains source
snapshots, incremental ranges and the trusted internal-materialization marker.
Only the Coordinator can supply these fields. The planner normalizes table
keys before binding incremental ranges. Conflicting ranges for the same key
fail planning, including keys that differ only in case. Quoted components
preserve literal dots, so a dot inside a name cannot change the source table.
SPI session conversion does
not authenticate a caller or derive a trusted tenant from a name. The Query API
exposes the journal session identity as a data record. Admission and recovery
JSON use the shared canonical mapper through standard Java value types.

Execution correlation is an Observability API snapshot. Entry services receive an
explicit `ExecutionTraceContextFactory`; Server selects the OpenTelemetry factory.
Capture preserves a valid current parent or creates a distinct unsampled root even
when telemetry export is disabled. Asynchronous execution activates/closes its
scope on the execution thread; no originating thread scope is retained. Query API
loads without the SDK, Coordinator, Worker, Client DTOs or provider implementations.
QueryManager and its lifecycle orchestration now live in `pangrova-query`'s
runtime package behind explicit execution, admission, audit, journal and tenant
ports; the Coordinator supplies the adapters. Query API still loads without the
SDK, Coordinator, Worker, Client DTOs or provider implementations.

The protocol source package defines the wire representation shared by task validation and storage consumers. For an exact Paimon logical read on OSS it checks the retained table root, member revisions and total bytes against the original task grant. For CDC event output it checks the original storage allocation, checkpoint and authorization digest. The catalog layer selects qualified readers and owns durable event receipts.

For durable artifact work the Coordinator computes the largest available Worker memory grant after outstanding dispatch reservations. PostgreSQL applies that bound before ordering and limiting runnable jobs. An oversized job remains pending with its attempt count intact while smaller jobs can run. Dispatch checks the selected Worker's current capacity again before submission.

## 1. End-to-End Query Flow


### Query submission and execution completion

Every authenticated HTTP submission returns a durable acceptance receipt. The candidate query first
passes admission and execution-owner acquisition, then atomically commits its initial
`QUEUED` journal fact with principal, key digest, request fingerprint, lineage, and a
`QUEUED`/`PENDING` acceptance receipt. PostgreSQL locks the exact execution grant
and checks its expiry against the database clock after acquiring the lock, in
the same statement as the journal insert. The grant's owner, incarnation, and
fencing token must all match. Any resulting lineage commits in the journal
transaction. Only that durable acceptance publishes the query into the
executable registry. If the predecessor's accepted insert committed before
takeover, replay of that exact event can return the original receipt.
An accepted query continues under the query and task deadlines after its
receipt is returned. A request without an idempotency key receives a fresh
journal identity derived from its query ID. A supplied key addresses retries
in the principal's client-key namespace.
The durable path enqueues one dispatch callback. Status and Flight publish
result readiness. A query cancelled in the queue can release its slot before
the callback is reached, and the callback then skips dispatch. A callback
that has started owns a dispatch operation until its execution and outcome
publication exit.
The receipt includes the issuing Coordinator
incarnation and HTTP origin. Matching retries return the original route and query ID
without a second execution; different fingerprints fail with HTTP 409.
Unknown commit outcomes reconcile the same authoritative row. Acceptance survives
restart and remains for at least ten minutes after the later of acceptance or
terminal completion. The expiry sweep and idempotency-key reuse retain the
receipt and task facts while the execution anchor exists, including during
takeover of an expired lease. Expired acceptance sweeping runs on the retention cadence,
independently of physical completion retries and drain. A failed sweep is logged and
retried on a subsequent retention pass. Pending candidates reserve drain capacity before blocking admission work;
cancellation requests are recorded until acceptance and registration complete, and a
replay releases its candidate admission and throttle reservations. Cancelling an observer does not cancel the admitted query.

Successful `USE BRANCH` returns `branch_selection` in the terminal state.
The same selection is stored in the terminal journal fact and available from
receipt recovery. A connection applies the selection once when observing
successful completion and sends the route in later query session properties.

Shared ingress can authenticate a user and relay a live query control to the
incarnation in its signed receipt. It uses one bounded async HTTP call. The
owner validates the delegated principal, destination incarnation, command and
deadline, then serves its existing local state or profile or applies the
cancellation. The ingress verifies the owner's status code and response bytes
before relaying them. Route resolution uses the receipt, so waiting and profile
operations avoid coordinator-registry, journal, and audit lookups. Explicit
history reads use the ingress's existing durable lookup. Startup binds the HTTP
listener before membership registration, so the registry records the actual
port and the same process incarnation used in the receipt. The listener serves
requests once Coordinator initialization completes.

When an owner cannot serve a signed receipt, the client can read its durable
outcome through another configured ingress or the same ingress after restart.
The recovery endpoint authenticates the principal and signature before accessing
PostgreSQL. One indexed statement checks the exact keyed acceptance, latest
terminal fact, and absence of the execution anchor in one snapshot. An existing
anchor keeps the recovery pending even after its lease expires. This lets the
successor finish Worker exits, write reconciliation and physical cleanup before
reporting a recovered terminal state. The regular live path continues to use the
owner projection without a journal read.

A recovered outcome includes durable drain evidence and omits the live status
version and Flight endpoint. `NONE` identifies a successful resultless
execution. `UNAVAILABLE` identifies successful execution whose stream can
no longer be served.
The SDK retains a recovered outcome on its query handle and does not resubmit
the SQL.

Query planning, scheduling, running and finishing states live in the owning
Coordinator's status projection. The MetaServer query journal retains
admission and terminal evidence. A profile reads the exact terminal record
under the submitting principal and current tenant membership. The Coordinator
does not publish a second query audit record to a separate database.
Dataset lineage uses that same owner and terminal evidence, checks dataset
roles before applying the page limit, and rejects requests outside 1–100
results. The optional external lineage backend receives frozen events through
the MetaServer delivery queue.

An explicit historical
lookup can show `QUEUED` until the outcome commits. Active status, result
readiness and operator progress come from the live owner.

Scheduled materialization refreshes register with the definer's identity and
freeze START lineage before catalog resolution. An early planning failure
can then persist its START and failure facts before retiring the execution.

Nonterminal Worker reports update the issued attempt, scheduling metrics and
speculation timestamps in memory. The receiver compares the issued grant
against the locally held grant for ordinary SQL progress. It transfers no
intermediate report to the journal. Durable records still include the exact
pre-HTTP task issuance, synchronous terminal reports and recovered exit receipts.

The query journal supports point lookups for retained query facts and signed receipts.
Recovery checks journal presence for only the claimed execution IDs. The
bounded statement probes the query and task indexes and returns IDs that have
evidence. It does not load historical plans, sessions, or report payloads to
construct an in-memory execution. Write reconciliation can defer an execution
before it is admitted for Worker drain. An exact claim with no query or task
evidence and no local projection can be released immediately.

Coordinator-hosted statements bind their original process incarnation to the
existing fenced work reservation. The expiry index excludes anchors with
unproven local work. On restart, the exclusive, persistent admission directory
proves which incarnations have exited. A single indexed startup update
synchronizes with their existing execution anchors, including a reservation
still committing in PostgreSQL after the JVM exits. A surviving original
Coordinator also records proof at actual local drain under its exact original
grant. This works after the lease expires and after heartbeat renewal evicts
the grant from the process cache. If the grant expires before the retirement
transaction, the original Coordinator records its exit proof and leaves the
journal facts available to the successor. A successor applies the remaining
drain gates before returning the tenant slot.

The bounded asynchronous submission executor runs SQL planning and starts the
distributed DAG. The DAG publishes its OUTPUT endpoint after Worker acknowledgement
and settles the execution through its completion stage. Each DAG dispatch cohort
commits the exact binary Worker admission seals and control addresses before
sending HTTP requests. PostgreSQL records up to 16 attempts in one
execution-fenced task-journal statement. The sender uses the frozen requests
for HTTP admission. Speculative copies and dead-Worker retries use the same
pre-send fence for their newly bound attempt. Failure to persist that fence
prevents transport entry. An attempt that may have crossed the HTTP boundary
still needs its exact drain receipt.

The Coordinator checks retained OUTPUT attempts against its in-memory Worker
view on the task liveness interval. If a same-name, exclusive successor
registers in the original admission domain before heartbeat expiry, a still
active query with the predecessor's published Flight endpoint receives
`WORKER_LOST`. The terminal cleanup path retains the tenant slot until it
receives the exact attempt drain receipt.

An acquired recovery claim starts an off-path scan of up to 16 outstanding
predecessor seals at a time, including terminal and orphaned executions. The
Coordinator sends the compact seals concurrently. It routes to the Worker that
owns the admission domain when the registry identifies an exclusive successor.
Only a canonical exit-only receipt whose attempt matches the seal is retained.
The journal writes a page of verified receipts in one statement under the
current claim. A later attempt or takeover skips the proofs already recorded.
HTTP 202, an unavailable Worker, and mismatched evidence leave the attempt
pending. Pending attempts yield to later pages before they are checked again.
Recovery admits one page per execution and up to four across executions.
The cleanup pool reads and records journal pages. Worker HTTP responses settle
asynchronously, so a slow Worker does not occupy a cleanup thread. A successor
claim waits for any in-flight page for the same execution, and the journal
fence rejects receipts from a superseded claim.
The original live Worker can prove exit for an expired exact attempt absent
from its admission registry. It checks for an owner and advances the admission
deadline cutoff under the same lock. A late delivery of that request remains
ineligible after a wall-clock rollback. An expired attempt with a registered
owner still requires actual drain evidence.

Before starting a Coordinator-owned statement, the statement dispatcher
reserves its exact execution grant in PostgreSQL. The update locks the
execution anchor and samples expiry after acquiring the lock. Takeover
preserves this reservation. It covers local Flight publication and control
work that may have catalog effects. Ordinary relational statements and Native
DML continue through fenced Worker issuance and the write journal without a
Coordinator statement reservation.

After the last receipt page, PostgreSQL locks the exact successor grant and
checks for a matching issuance and exit receipt for each observed attempt.
An admitted query with no Worker issuances, no unmatched reports and no
Coordinator statement reservation can also be retired. A late predecessor
cannot acquire either issuance boundary after takeover. The transaction
closes issuance and records a terminal event if one is still needed. A
durably committed catalog write ends as `FINISHED`. A drained read or
unpublished write ends as `FAILED`. An existing Coordinator statement
reservation requires separate exit proof. The successor keeps the anchor
and tenant slot in this case. A committed write row remains available while
the SQL execution is active, even after deferred work acknowledges it.

The remote Shuffle recovery path keeps the original SQL acceptance and
idempotency key unchanged. An explicit-key ordinary read can transfer
terminal authority to its exact replacement only after the owner seals
Shuffle and Meta verifies the original tenant, admission, proof and task
roster. Each prior window must be released. Each successor window also
requires its own exit receipt. A recovery lease alone cannot start more
work or authorize a write.

The terminal event records the successor separately from the first
Coordinator. Meta checks the live successor at reservation, provider start,
verification and commit. A previous starter can acknowledge only its
original transfer. A lost response requires looking up the original
operation. Snapshot recovery verifies both historical actors and keeps an
unfinished transfer pending.

Terminal Worker reports and query outcome inserts use the original execution grant in
the same statement that records the event. Journal retirement also checks that
grant. Local retirement seals journal admission and waits for its admitted
writers to exit. PostgreSQL then takes the admission and exact anchor locks,
and releases the execution anchor and slot together with journal retirement in
one transaction. A handoff retains the journal while recovery owns the
reservation. A former Coordinator cannot add a late Worker fact, rewrite the
successor's terminal outcome, or purge the successor's evidence. For a proven
predecessor without a live local projection, remote Shuffle must remove its
scope and record convergence under the terminal seal. The fenced retirement
then removes the predecessor's reader pins, task journal, acknowledged write
record when eligible, anchor, terminal seal and tenant slot in one transaction. Keyed query receipts
retain their journal retention. Query pin admission checks the live, fresh
execution anchor in the existing generation lock statement.

The collector has no idle database polls. Releasing the query's resources still
requires complete attempt coverage and the result and Shuffle drain gates.

A running query does not hold a submission thread while its
Workers produce or finish results. The
execution operation remains admitted through terminal callbacks, while task and
result owners account for their own physical drain.

The Coordinator parses SQL into one immutable syntax tree with named-relation
source positions. Statement dispatch, view lookup, snapshot selection, the
authenticated planner, and retrieval analysis use that tree. The syntax cache is bounded and keyed by
exact SQL text so aliases, quoted names, comments, and source positions retain
their original spelling. View replacement uses source positions and parses the
generated text. Published Dynamic Tables substitute the relation in the AST. The compiler resolves
explicit snapshot selectors before opening the authenticated schema and
verifies that each selected source has a bound snapshot. Catalog, publication,
snapshot, and policy decisions remain query-local. Calcite character types and
literals use UTF-8 to preserve the text passed to Substrait and Arrow Flight.

PostgreSQL returns the authenticated tenant's materialization publication revision
with the freshly acquired execution anchor. The Coordinator binds the numeric revision
explicitly to the query compiler. Planning uses it to share one immutable tenant directory
across Dynamic Table resolution and optional
materialized-view substitution. An unchanged revision reuses the local directory.
The first query that needs a newer directory loads the revision and publications
in one PostgreSQL statement. PostgreSQL advances the revision in the same
transaction that changes the materialization header. Queries without a durable
admission observation obtain an authoritative snapshot before resolving names.
Selected generations still require durable reader leases before planning can
expose them, and logical table authorization continues to apply.

Literal INSERT and INSERT OVERWRITE resolve the target metadata once during
statement admission. Column order, FILE MIME validation, managed-file validation,
and generated-column admission use that same observation. Iceberg reads the
current declaration directly by name from one catalog pointer and returns typed
schema and properties. Write allocation and
the final commit still validate against the current connector authority.

Native INSERT, UPDATE, DELETE, MERGE, and CTAS attach their result publication to
the fenced write completion. Connector and journal effects are resolved before
the statement publishes its control-plane result. Synchronous callers await the
same completion. Cancellation and the existing deadline settle the owned
execution and leave physical cleanup with the task and query owners.

For managed literal INSERT into an unpartitioned Iceberg v2 table on versioned
S3, the Coordinator seals one Worker attempt and budgets its local spool through
`coordinator.task.spill.max-bytes`. The Worker stages the Parquet file under
`worker.spill.directory` and returns a receipt binding the attempt, object
version, byte length and SHA-256. A rejecting quality gate preserves this
receipt in its protected measurement. The original owner may reclaim only
that version after MetaServer records the failed terminal and all writers
exit. It rechecks the selected table head, object route, execution grant and
digest first. Cancellation, an uncertain publication or loss of the original
owner leaves the object in place.

A qualified private Iceberg writer checks its release scope on both the
Coordinator and the Worker. The Worker uses the smaller of the deployment
spool limit and the task grant. Its mTLS request names only the registered task
and seal. The Coordinator rechecks that Worker process, the active SQL owner
and the current MetaServer table before returning the accepted metadata receipt.
The Worker rejects a different version, digest or location. This role grants
no CDC publication rights.

The MetaServer SQL host does not start a PostgreSQL staging listener. An
unconfirmed Paimon publication retains its original staging evidence until
an authorized recovery owner verifies the publication barrier, the execution
token and physical exit of every writer. Query retirement alone never permits
file removal. Remote Shuffle requires a dedicated cleanup authority at startup.
Without one the Coordinator rejects that role before opening dispatch.

For observed SDK files in the same Linux local storage namespace, the cleanup
holder verifies identity before unlinking.
The worker receipt binds the namespace to the kernel boot identity and the
database directory inode. The local file fingerprint also binds its inode and
creation and modification timestamps. Recovery checks that fingerprint and
length before unlinking. Older fragments without a file fingerprint can still
be published through the fenced commit journal. They leave reclamation pending.
Recovery verifies the namespace itself before treating any
missing path as absent, and uses directory-relative operations that do not
follow links beneath the database directory. A successor can repeat a partial
deletion under its new claim. The completion record covers only reported files.
An empty object receipt leaves the cleanup obligation pending.
Native physical output, external roots, unreported files, and an unavailable
original storage namespace retain the staging obligation.

![End-to-end query execution: client submission, Coordinator parse/plan/admit/schedule, canonical task binding, Worker JVM and Native execution, Output Worker result stream, and Coordinator terminal handling](../../website/static/img/diagrams/query-execution-flow.svg)

Note: the diagram above shows only the result path. Data from the Compute Workers is aggregated to the Output Worker via Arrow Flight Shuffle, and the Output Worker then streams the results back to the Client.

### Live split enumeration and published reads

The Coordinator issues source stages from the initial scheduling loop,
explicit probe releases and retries. Completion callbacks can schedule
stages that depend on those sources. This keeps an empty input that
finishes immediately from reserving resources on behalf of another
source while the initial loop is still placing it.

SQL `CHANGES BETWEEN SNAPSHOT` binds its range during authenticated compilation.
The ordinary distributed planner applies projections, filters, ordering and limits
to the selected connector delta. Workers read the split plan and stream results
through Native Flight. Connectors validate the selected upper snapshot and reject
an unsupported append range before returning splits.

For direct Paimon SQL, one pass validates each append snapshot and immediately
enumerates its delta manifests. The pass opens a single manifest at a time per
query and checks the remaining stage capacity before retaining its files or
opening the next object. The upper snapshot is reused for enumeration and read
fresh at the final identity check. The SDK still supplies table authorization,
manifest predicates, and split grouping.

`QuerySplit` in `pangrova-query` owns the immutable encoded split plus cache-affinity
locations. Enumeration and dispatch consume this value without depending on a nested
class of the catalog fetch implementation. It owns no connector session or buffer lease and does not grant publication or data-access
authority. Execution still validates the encoded connector payload.

The stage binding layer calls the typed `StageSplitSource` seam. Catalog enumeration
and index-aware enumeration are implementations; the latter owns pruning, not
Generation service discovery. A provider failure, cancellation or authorization
rejection propagates to the query. A real table scan without its configured catalog
registry fails; a source-free plan can legitimately have no connector splits.
Whole-table OVERWRITE/UPDATE enumeration keeps its unpruned path.
Calcite table copies that share one query-local read binding also share
the ownership check for that binding. Preparation revalidates it before
enumeration and again before dispatch.
For a bound Iceberg data scan, the split manager validates the chosen snapshot and
opens the file plan on the first batch request. Full, historical and incremental
scans convert only the splits requested by the consumer. The Coordinator applies a
single 30-second elapsed-time budget and a 100,000-split cap across the stage's
sources. A batch that arrives after the deadline or would exceed the cap fails the
stage and closes the source. An empty binding is still validated against its
admitted table identity before returning zero splits.

An Iceberg snapshot's existing file count and byte total estimate the available
scan parallelism. In parallel live SQL scan stages, the split source groups
adjacent Parquet row groups from manifest `split_offsets` using the table's
`read.split.target-size` (128 MiB by default). A file with usable boundaries
produces disjoint byte intervals under one data object and snapshot identity.
Each interval has its own split ID and carries the same position-delete
descriptors. Native applies deletes using file-global row positions. Files
without usable offsets, single-task result stages, writes and artifact-backed
reads retain whole-object units. The planner derives the ranges entirely from
manifest metadata. Scalar index pruning batches metadata lookups for distinct paths
and evaluates an immutable file once before applying its decision and hints to
the file's ranges. Each Iceberg data range carries the whole object length
from the same snapshot. The Worker checks the interval against that length
and passes it to the configured S3 reader, which can read the footer and
data ranges without an object HEAD per split. The Native S3 reader records
SDK attempts, retries and response body bytes in the exact task's read
statistics. The Worker resolves the catalog revision and its tenant-scoped
S3 settings before JNI. Scoped readers reuse one configuration across the
task's splits. Native qualifies data, metadata and delete objects against
that warehouse, and keys S3 clients and buffered data by the storage
authority. Worker-local qualified inputs continue to verify the stored bytes
against their exact size and digest.

Paimon historical read binding uses the selected snapshot object to resolve the
exact schema and locate its statistics. It reads the snapshot object directly
for initial selection and for the final identity check before publishing the
binding. The final check observes the file again so that snapshot expiration or
replacement during binding invalidates the selection.

The Coordinator passes the remaining split capacity and the same monotonic
deadline to the selected connector. Paimon checks the physical file count for
append and incremental scans, and the SDK split count for merge reads, before
allocating the connector split list or registering SDK readers. Conversion
rechecks the deadline and query lifetime while visiting files. The pinned
Paimon batch scanner checks cancellation and the deadline on manifest entry
admission, including the underlying scanner for data-evolution reads. The
connector retains the SDK's data-evolution wrapper and query authorization.
It submits one window of at most 32 manifest reads per source, constrained by
the configured scan parallelism, and consumes that window before submitting
another. Full scans reconcile file identities across all windows so a deletion
in a later manifest also removes an earlier addition. Append, primary-key and
data-evolution scans share this submission bound. Each planning table uses
its query-owned FileIO, which rejects serialization because its cancellation
and read budget belong to the running query. The connector rejects more
than one million candidate entries or an incremental range spanning more than
one million snapshots. A rejected scan fails as a whole.
The direct JDBC catalog reads the metadata pointer during load. Catalog wrappers
that can return cached SDK tables refresh that observation before validation.

With PostgreSQL table control, read-owner checks use one authority statement to
match the active name reservation, table identity, physical format identity, and
catalog deployment. The Coordinator compares the same deployment to its local
catalog handle before admitting the read. The checks bracket both snapshot binding
and split enumeration. A physical identity mismatch still follows the table
control quarantine path.

A generation role supplies the job, stage, exchange, multipart, submission and
publication stores as one unit. The Coordinator shares the stage store between
dispatch and Worker reports and uses the same publication source for generated
reads and training exports. Readers are passed into Query and DAG construction
independently of index pruning.

The generated-value owner checks the protected read policies, tenant, write
privileges, declaration and model contracts before allocating output. The SQL
dispatcher uses that owner's decision. The names in the approved model versions
must match the declaration exactly. A missing, duplicated or substituted version
prevents the receipt from being issued. The default MetaServer SQL host does
not supply a Generation role. A release requiring one fails at startup until
its owner is installed. Managed table INSERT retains its own original approval.

The Coordinator owns `StageSplitSource` and the stage binder. Their inputs include
live Planner and session types. Published generation binding resolves resource
totals from the same manifest used to validate source coverage.
Index descriptor caching, mapping persistence orchestration and evaluation metrics
now belong to Indexing Core; the catalog-scoped connector access adapter is separate
from DDL command handling.

### Durable client SQL session authority

SQL session defaults are not authentication sessions or tenant-wide preferences.
An explicitly opened client session has a server-issued UUID, authenticated
tenant/principal scope, a lifetime measured by the MetaServer command clock
and a monotonic revision. MetaServer's source authority owns the head and
immutable revisions. A revision records the exact accepted `SET` query ID and
assignment. The state machine commits the head advance and receipt atomically.
A competing
assignment against the same revision fails; a retry with the same query ID and
assignment returns the original revision, even after a later assignment or
closure. No closed identity is reopened.

QueryManager admission accepts an explicit session revision. It
resolves current authenticated tenant membership, reads that exact active
revision, and freezes the effective properties (stored defaults overridden by
the qualified per-request values) before dispatch. The durable query acceptance
fingerprint includes the resolved tenant, session ID and revision. The existing
query journal retains only the qualified effective defaults and identity.
A matching retained acceptance can replay without rereading a stale
session while the original Coordinator remains Ready. After it retires,
the signed receipt can recover the drained terminal state. Subsequent
`SET` or close does not affect an already admitted read. The current allowed
properties are `catalog`, `schema`, `timezone`, and `locale`. Generic or
authority-bearing request properties are not persisted. `SET` is a distinct
session operation, not catalog DDL or a cluster-wide cache invalidation.

The SQL host requires an authenticated tenant, signed peer routing, a durable
statement process owner and the selected MetaServer membership. Query admission,
the SET task and the HTTP lifecycle resource share the same session authority.
MetaServer checks issuer enrollment and tenant membership when applying a
command. The tenant roster limits active sessions. An exact replay does not
open another session. Source record and receipt storage have separate limits.

The two-host integration scenario exercises HTTP and Arrow Flight SET
results with independently enrolled Coordinators. The second host checks
that recovering the signed terminal does not reserve or commit another SET.
Stateless SET retains its original explicit unsupported response. Physical
receipt compaction, independent-host/crash behavior and Native data execution
with selected sessions remain release qualification work.

### Typed physical and metadata relation authority

The query-local table resolver retains the physical catalog/schema/table
identity and typed metadata leaf together. Calcite's display spelling
(such as `orders$snapshots`) is not a physical owner identifier. The
resolved planning table carries this authority into compiled scan policy
evaluation and split descriptors. Ordinary physical scan compatibility
does not infer metadata from a decorated string.

Policy evaluation uses the captured physical base for metadata authorization;
the split descriptor requires the already-selected metadata declaration,
and constraint replacement or deduplication retains the same authority.
The existing canonical Native split wire still uses the qualified relation
display and selected metadata object receipts. The original local Paimon
1.4.1, Calcite, RBAC and Coordinator split enumeration qualification verified
this handoff; the current SDK pin is 2.1.1. Literal
dollar-bearing SELECT relations and new catalog-owned/cloud metadata routes
remain gated pending the distinct identity and Native execution qualification.
The private catalog-owned metadata reader maps the exact accepted snapshot to
the pinned Paimon 2.1.1 system-table layout, including `operation` and
`writer_version`. Its direct retained schema path uses the SDK filesystem
schema manager and the admitted immutable FileIO. Ordinary append manifest
membership excludes Blob descriptor/view, video, BYTES-as-BLOB and external
object dependencies; it cannot infer a complete read from those declarations.
This private local SDK metadata qualification does not open a new Native route.

## 2. Calcite Integration

### AST package ownership

`org.pangrova.parser.api.ast` owns the shared expression/statement contracts, type
discriminators and query clauses. Built-in nodes declare their own `type()`;
the base interfaces do not import or register concrete statement/expression
classes. `ast.expression` and the `ast.statement` capability packages therefore
depend on shared AST contracts in one direction. `RerankClause` is a query clause
in `ast`, alongside `Query` and `WindowSpec`, rather than a concrete expression.

The `AlterTableStatement`, `ShowMetadataStatement`, grouping and select-item
sealed families retain their closed subtype sets. Parser extension statements
can still implement `Statement`; an extension without a built-in discriminator
continues to fail explicitly when `type()` is requested. Built-in kinds also cover
storage-profile DDL, table-control inspection and
subscript expressions. This discriminator does not grant execution support or
replace Planner validation.

### 2.1 The Role of Calcite in Pangrova

Stage serialization reuses the validated capability union while the active Worker inventory identities match. An inventory change rebuilds the union from the actual manifests. Worker selection and task admission still check the exact function, signature and execution identity.

![SQL Query](../../website/static/img/diagrams/generated/query-execution-01-60cdcff82f.svg)

After the Plan Fragmenter divides the Calcite tree into stages, the Coordinator
builds an immutable Substrait message. Live exchange and generated-value binding
use this message before creating task plan bytes. Worker submission carries
these bytes in the binary Protobuf
`TaskRequest.substrait_plan` field over HTTP. The Worker prepares and serializes its local
task request for JNI. Native decodes the enclosed Substrait plan once per task.
Retrieval preparation checks the plan version before any artifact lookup.
Velox conversion uses the same parsed plan. Ordinary scan splits stay in the
task configuration. Retrieval preparation owns only the overrides and their leases.
Native validates unique split identities when admitting the task. Velox borrows
those splits for initialization and attaches them to scan leaves without
rebuilding a duplicate split list.

The SDK-to-wire normalizer walks only Protobuf fields whose descriptors can
contain Fetch, hash join or merge join relations, including subqueries. It
reuses unchanged messages and rebuilds the ancestors of each corrected relation.
Native task admission retains typed Bloom and single-column B-tree index hints
and Paimon deletion-vector references for the in-process scanner. The Lance read
unit stays encoded for its Rust FFI call.

A direct projection of distinct table columns uses the standard Substrait
ReadRel output mapping. The Native scan assigns the selected columns and
keeps the canonical table schema for connector binding and schema evolution.
When the projected columns include every sort key, fragmentation moves the
projection before the sort and its gather. Sort direction, null ordering,
offset and limit retain their original semantics. A direct projection over a
single filtered table retains the output columns and the predicate dependencies
in the scan. The filter checks the predicate and discards its hidden input
columns before downstream operators. Split pruning uses the original Calcite
filter. The SQL authorization check
still covers the logical relation. [Trino projection pushdown](https://trino.io/docs/current/optimizer/pushdown.html#projection-pushdown) · [Velox table scan assignments](https://facebookincubator.github.io/velox/develop/operators.html#tablescannode)

For a set expression, the planner applies trailing sorting and pagination to
the combined relation. An offset without a limit produces a Substrait Fetch
with a canonical offset expression and an unset count. The Worker applies
the offset once in the final pipeline.

For a Parquet scan that requests at most half of the canonical top-level
columns, the Native reader uses a 64 KiB speculative footer read. It can
load the footer and selected column chunks separately above that size.
Small files can still load as a unit. Other scan shapes use the existing
buffering and asynchronous prefetch. [Parquet file layout](https://parquet.apache.org/docs/file-format/) · [Velox reader options](https://facebookincubator.github.io/velox/configs.html)

A current catalog check reads the catalog name, incarnation and revision. The
initial catalog load owns the deployment payload. The compact check keeps the
revision fence at each existing ownership boundary.

Managed cluster control clients use HTTP/1.1 to match their Jetty listeners.
This covers task submission, Worker reports, heartbeats and registration.
The private COPY client uses HTTP/1.1 with mutual TLS.

A stage with no retrieval or AI binding hints reuses its immutable bound plan.
Generated-value binding visits the live Substrait message in input order. Scans
of the same table share the exact source snapshot and declaration. Every scan
checks its schema. A publication lookup for the same generated column and snapshot
is shared, including absence, and each scan retains its own binding node ID.
A generated-value overlay rebuilds the affected scan and its ancestors before
encoding the plan. The output stage validates declared logical result types.

Live stage preparation retains split source descriptors for both enumeration and
artifact binding. It rechecks the captured owners after connector I/O and before
dispatch. The frozen descriptors preserve the original snapshot and predicates.
Ordinary SQL resolves those descriptors during stage preparation. Reranker analysis
resolves them earlier only when a reranker needs to bind indexes.

Protected relational exports bind Exchange inputs on the compiled Substrait
messages. Binding follows producer order and uses the bound producer's physical
output schema. Each stage is encoded once after binding. Graph construction and
replay validate the serialized producer and consumer contracts.

A projection and an immediately adjacent filter can prove that a generated
column has no effect on expressions or emitted fields. This skips its
publication lookup and artifact binding. A column referenced by a filter,
policy expression or visible output still uses the published snapshot.

Live artifact-bound tasks read publication metadata in windows of up to 16
tasks, after split placement. The Coordinator loads each publication for the
assigned source objects and builds task bindings with only their own source
outputs and the publication's generation-wide outputs. PostgreSQL checks publication
state under a shared row lock, allowing other readers while publication changes
and deletion wait for the metadata transaction. A durable partition claim
locks the exact published manifest on its claim connection, then uses that same
observation to read output objects and verify canonical source splits.

The converter materializes Calcite's validated numeric result type in the function
arguments. When an arithmetic expression has a floating result and a DECIMAL
operand, it emits an explicit DECIMAL-to-floating cast before serializing the
function call. Native binding then checks the exact argument and result signature;
it does not guess an implicit conversion. Exact DECIMAL arithmetic retains its
DECIMAL arguments and precision/scale contract.

![Serialization timing and location:](../../website/static/img/diagrams/generated/query-execution-02-27cbbf704f.svg)

### 2.2 Schema Hierarchy

Planner's `MetadataSchemaBuilder` constructs a Calcite root for the authenticated
compilation. `MetadataService` enumerates visible catalogs. `CatalogReadAccess`
supplies each borrowed catalog handle and the table ownership checks. Server wires
the live registry. The planner package has no compile dependency on Coordinator
or the Metadata implementation.

`LazyMetadataSchema` discovers named tables through the compilation's connector
metadata scope. When Calcite requests the declaration, the same metadata provider
can bind the discovered selector. Subsequent lookups of a bound table share the
selected snapshot. Explicit enumeration lists tables. Catalog failures propagate as
metadata errors.
Each compilation owns one `PlanningReadBindingResolver` instance shared by Calcite table
declarations and cost statistics. It verifies table identity, the selected snapshot
or incremental range, and retained query authority. Calcite's row types and row-count
estimates use the same immutable binding. Requests that unwrap a connector declaration
or binding check the current table owner before handing it to the caller. Optional Calcite
table capabilities use in-memory type checks. The post-bind physical identity check uses
the connector's exact schema evidence when supplied. The generated-value reader uses
the admitted declaration and verifies the split snapshot and compiled schema
before binding the overlay. The cost model uses the same binding and its admitted stable
table ID. It reads published ANALYZE statistics at most once per eligible source in
the compilation. The connector's selected version, the captured control record and the
statistics row must agree. Historical Iceberg and Paimon reads use estimates from the
selected snapshot. Append-range reads carry unknown cardinality until a range estimate is
available. Lance derives its declaration and row count from one verified publication.
Worker receives the bound execution plan. Calcite schemas remain in the coordinator process.

A controlled read checks the current catalog deployment once when matching its physical table format identity. Planning can inspect the selected read binding to recognize a physical scan. Expansion verifies current ownership of a connector-derived table before replacing that scan with its definition. Split enumeration and generated column overlay binding check the authority at their respective handoffs.

A live read with an eligible runtime filter starts the build and releases probe
enumeration on build completion, deadline, or query termination. One leaf shuffle
producer can collect ranges for up to four same-width signed integer equality
columns. The Coordinator merges each winning report into a bounded union and
shares the sealed union once the cohort completes. It applies the domains
together when the probe's Iceberg or Paimon snapshot, schema, source and field
identities match. The join still evaluates the full condition for each matching row.
Missing evidence or a timeout releases the probe. Complete evidence that arrives
after release can still constrain splits when it arrives before the probe's
enumeration begins. If the matching generation enumerated without the domains,
the Coordinator can deliver the completed predicates to that exact running
attempt. The Native scan observes updates between batches. The final Join
continues to evaluate the complete condition.

### 2.3 Custom Optimization Rules

Equality-based join algorithms require at least one paired equality key.
`HashJoinRule`, `BroadcastJoinRule` and `SortMergeJoinRule` check this before
considering cost or input size. Cross joins and pure theta joins retain the
general join representation for Native execution. CBO join reassociation matches
logical joins only: changing the inputs or predicate of an already selected
physical join would invalidate its algorithm and required exchanges. Stage
serialization continues to reject equality joins with empty keys and broadcast
joins without a broadcast exchange.

Calcite's structural subquery expansion can expose ordinary WHERE predicates
below a correlated subquery after the main join rules have run. The planner
pushes the eligible predicates into those inner joins before serialization.
When a connected inner join has a Cartesian left child, the planner can
reassociate the inputs if both resulting joins receive a predicate. This
rule uses deterministic, unhinted logical join conditions and preserves the
output column ordinals.

Production fragment validation captures the union of current active Workers'
validated relation, expression and function inventories. The standalone compiler's
conservative name defaults do not represent cluster support. This coarse check
admits a name available on an eligible Worker; exact kind/URN/signature, build
identity and placement admission still run for the selected execution target.
An empty or invalid Worker inventory fails instead of substituting defaults.

![Pangrova Optimization Rules](../../website/static/img/diagrams/generated/query-execution-03-d9e61ca9e9.svg)

### 2.4 Cost Model

```java
public class PangrovaCostModel implements RelOptCostFactory {
    private static final double CPU_COST_PER_ROW = 1.0;
    private static final double IO_COST_PER_BYTE = 10.0;
    private static final double NETWORK_COST_PER_BYTE = 100.0;

    // TableScan cost: I/O + CPU, accounts for partition pruning
    // Join cost: distinguishes Broadcast/Hash/Merge, accounts for Shuffle network overhead
    // Aggregation cost: distinguishes Hash/Sort, accounts for memory footprint
}
```

## 3. Distributed Execution Plan

### 3.1 Stage Division Example

![SQL: SELECT c.name, SUM(o.amount)](../../website/static/img/diagrams/generated/query-execution-05-e9d1263e7c.svg)

Correlated subqueries that remain as Calcite's
`org.apache.calcite.rel.logical.LogicalCorrelate` after
optimization execute in one task until their outer-row binding is converted.
Splitting their right-side input into an upstream stage would separate the
correlated filter from that binding. Native UNNEST retains its separate
single-input conversion and can still use the ordinary stage layout.
The Substrait conversion rewrites supported equality-correlated scalar
aggregates into a grouped aggregate and left join, preserving computed
projections such as `AVG`'s sum/count division. This correctness path does not
provide distributed parallelism for those queries; distributed decorrelation
before fragmentation remains necessary for scalable execution.
For supported equality-correlated existence shapes, the filter becomes an
explicit semi/anti join condition. A constant-grouped existence marker is
reconstructed after the semi join when the parent plan references it. Other
correlated forms fail explicitly instead of emitting an unbound cross join.
For scalar `COUNT`, the left join restores zero when the grouped side has no
matching row, before evaluating computed projections such as `COUNT(*) + 1`.
LATERAL `COUNT` is decorrelated by Calcite with an explicit `CASE ... ELSE 0`; its
declared non-null result type is preserved across stage exchange schemas.

### 3.2 Exchange Types

The Coordinator, query journal and Shuffle service use the same
`org.pangrova.protocol.shuffle.codec` records to identify an original adaptive
layout and its bounded set of compute writers. These records carry no
Worker grant. Before deriving an attempt digest, the Shuffle intent uses
`execution.identity.TaskAttemptIdentity` to validate the task and its
execution owner. Admission seals, result reads and runtime filter delivery
apply the same identity checks. Each operation still enforces its own
placement and grant requirements.

Live query fragmentation caps exchange partition cohorts by the schedulable
worker count and the per-worker task limit before assigning partition IDs.
This keeps the plan's exchange identity aligned with dispatch capacity; a
later dispatcher cannot safely shrink an already allocated cohort.
For a bound table scan, source-stage parallelism uses the larger of Calcite's
estimated scan bytes and the selected connector snapshot's independently
scannable source work units, subject to the cluster parallelism cap. Iceberg
publishes its selected snapshot's data-file count as this work-unit estimate;
connectors without trustworthy source-unit metadata report it as unknown and
retain byte-based planning. This keeps small, highly compressed files from
collapsing a multi-file scan into one source task while the downstream exchange
cohort remains fixed before dispatch.

| Exchange Type | Description | Use Case |
|--------------|------|----------|
| GATHER | All data aggregated to a single node | Final output, ORDER BY |
| REPARTITION | Repartition by Key Hash | JOIN, GROUP BY |
| REPLICATE | Broadcast to all nodes | Small-table Broadcast Join |
| ROUND_ROBIN | Round-robin distribution | Load balancing |

#### 3.2.1 Data Serialization Format Selection

The implemented shuffle and result paths use Flight as a transport but do not
share an identical payload format. The following table separates these paths
from other storage and JNI interfaces:

| Transfer Scenario | Serialization Format | Zero-copy | Note |
|----------|-----------|--------|------|
| Worker-to-Worker Shuffle (Native Flight) | Canonical Arrow batch stream page in one Arrow binary cell | ✗ | Native producer callback → serialized shuffle queue → Flight DoGet → Native ExchangeSource; no per-batch Java/JNI hop |
| Output Worker→Client (Flight) | Standard Arrow Flight schema and record messages | Buffer reuse where supported | OUTPUT prepares each final record message in Velox and sends it through the task's byte window |
| Native→Java columnar bridge | Arrow C Data Interface | Potentially | Interface exists, but is not the current Worker-to-Worker shuffle path |
| RAM Cache storage | Component-specific | — | Not the shuffle wire contract |
| Velox operator spill | Velox-managed | — | Not an Arrow IPC shuffle persistence guarantee |
| Shuffle remote persistence | Not a current recovery guarantee | — | Do not assume producer-loss recovery from an S3 Arrow IPC file |

The client transport consumes the Arrow result wire contract and exposes
type-erased column metadata and row values. It does not reserialize engine
Page objects or own a second Java row-to-Arrow conversion path.



The Native Flight server wraps each serialized shuffle page as the value of a
single Arrow binary cell; the consumer extracts and deserializes that page into
Velox. The shuffle page carries its own schema, batches and EOF inside the
outer Flight frame. Client results use one Flight schema and standard record messages.

The current Arrow Flight reader exposes synchronous `Next()` calls. Native
exchange reads therefore run on a dedicated blocking-I/O CPU pool; Flight
long-poll timers and completion continuations run on separate event-base
threads. A blocked upstream stream must not occupy the event base that wakes
other exchange sources. The blocking pool is drained before the timer pool
during runtime shutdown, after task cancellation closes the streams.

At the Velox-to-Arrow IPC boundary, the exported C Data array's `null_count`
is recomputed from its validity bitmap, including nested children. Velox
expression results can retain a cached count from an earlier nullable input;
the wire metadata must describe the exported bitmap before Arrow imports the
record batch.

Planner serialization keeps Substrait join keys in the current `keys` field.
The Java SDK may also emit deprecated `left_keys` and `right_keys` for an
equijoin; the serializer removes those duplicate fields only when each entry
matches its current key. Native rejects plans that still contain deprecated
join key lists.

An uncorrelated scalar subquery sends its selected value to one complete owner.
The typed Substrait relation selects the input ordinal and derives its nullable
output directly from the input schema. Velox enforces the cardinality after
gathering local drivers. A second row fails immediately, including a repeated
value or a NULL. The empty input produces one SQL NULL.

For a join with an ON predicate that contains both equijoin keys and residual
conditions, the planner serializes the complete predicate inside `JoinRel`.
The native join evaluates the residual while matching rows. A filter placed
above a LEFT or RIGHT join would instead remove the null-padded row and change
the outer join into an inner join for that row. Physical hash, broadcast, and
merge join rules require at least one equijoin key; a non-equijoin predicate
continues through the supported logical join conversion path.

Format conversion paths:
![Native Velox Pipeline (RowVector)](../../website/static/img/diagrams/generated/query-execution-06-8a6912bd82.svg)

Key performance points:
- The Arrow C Data bridge does not make the current result or shuffle network path zero-copy
- Worker-to-Worker shuffle uses Native Arrow Flight and serialized pages; it does not cross JNI per batch
- The downstream Native ExchangeSource reads the Flight stream directly into Velox

### 3.3 Output Task Interaction Protocol (the Coordinator never executes relational data-processing operators)

The Coordinator executes no relational data-processing operators. Output Stages
(including Gather, Merge, Limit, and Final Aggregation) run on a dedicated Output
Worker, and the Coordinator redirects streaming clients to that Worker's Arrow
Flight endpoint. Bounded control-plane statement results use the Coordinator's
separate result source; resultless statements publish no endpoint.

Eligible global counts and integral minima and maxima reduce on the parallel scan tasks. The final stage gathers the scalar results and merges them. Each scan task evaluates the original aggregate inputs and filter masks.

Eligible global DECIMAL SUM and AVG can exchange the Velox accumulator. The planner starts with the snapshot row estimate and the producer Driver allocation. It estimates the state rows and the Arrow IPC page metadata for each producer Driver. It selects partial aggregation when both the estimated row count and byte count are lower. Scan tasks apply the original filters. The final task uses the raw input precision and scale to bind the function that merges those states. The decision uses the admitted Worker function catalogue held in memory.

Eligible grouped counts and integral minima and maxima also reduce on scan tasks. The planner estimates combinations from snapshot-matched distinct counts for every direct grouping column, with a NULL bucket where applicable. It requires lower estimated exchange rows and bytes. The exchange hashes the complete grouping key, and the downstream stage merges matching groups, including NULL keys.

#### 3.3.1 Design Goals and Constraints

**Core principles**

| Principle | Description |
|------|------|
| Coordinator zero relational data processing | The Coordinator schedules and manages state; bounded control-plane rows use a separate result source rather than a relational Output Stage |
| Output Task = ordinary Task | The Output Task's Substrait Plan contains Exchange(Gather) + Final operators, but no TableScan |
| Unidirectional data flow | Compute Worker → Output Worker → Client; there is no reverse data flow |
| End-to-end backpressure propagation | Client consumes slowly → Output Worker pauses → Compute Worker pauses |
| Idempotent retries | All scheduling operations are idempotent, supporting safe retries |

**Role definitions**

| Role | Responsibilities | What it does NOT do |
|------|------|----------|
| Coordinator | Generate the Stage DAG, schedule Tasks, monitor state, fault-tolerance recovery | Does not process data, does not cache RecordBatch |
| Compute Worker | Execute TableScan + compute operators, expose Shuffle data via Arrow Flight | Is unaware of the Client's existence |
| Output Worker | Execute Exchange(Gather) + Final operators, expose a Result Endpoint to the Client | Architecturally identical to an ordinary Worker |
| Client | Submit queries, poll state, pull results | Does not interact directly with Compute Workers |

#### 3.3.2 Stage Split Example

Using `SELECT * FROM orders ORDER BY amount LIMIT 10` as an example:

![Planner-generated Stage DAG](../../website/static/img/diagrams/generated/query-execution-07-1fd429c5ec.svg)

A more complex example — `SELECT c.name, SUM(o.amount) FROM orders o JOIN customers c ON o.cid = c.id GROUP BY c.name LIMIT 100`:

![Stage 2: TableScan(orders) → Partial Agg(SUM) → Exchange(REPARTITION by cid)](../../website/static/img/diagrams/generated/query-execution-08-18fdcb8a9e.svg)

#### 3.3.3 REST API Definitions

> Public query control uses HTTP with JSON. Worker task dispatch, status
> reports, runtime filter delivery, and cancellation carry typed Protobuf
> messages. Their schemas live in `pangrova-protocol`.

**Service overview**

Coordinator exposes (HTTP/REST):
- `POST /v1/query/submit` SubmitQuery
- `GET /v1/query/{queryId}/state` GetQueryState
- `POST /v1/query/{queryId}/cancel` CancelQuery

Worker exposes (HTTP/REST):
- `POST /v1/task` SubmitTask
- `DELETE /v1/task/{taskId}` CancelTask
- `POST /v1/task/{taskId}/dynamic-filter` accepts a bounded Protobuf row-filter update for an exact attempt
- `GET /v1/health` HealthCheck

Blocking Shuffle readers use the exact upstream publication in their
admitted input binding. Direct Flight inputs carry the producer cohort and
partition tickets.

Worker -> Coordinator (HTTP/REST):
- `POST /v1/task/status-report` ReportTaskStatus

The Coordinator accepts a status report only while it retains the matching
issued TaskRequest and attempt identity. A report for a merely registered task
without an issued request is rejected before sequence reservation. An exact
report whose publication already completed may be reacknowledged after a lost
HTTP response without repeating publication. Speculative loser cleanup reads
and retires the retained execution-drain receipt under one lock, so concurrent
compaction cannot turn the same receipt into a false mismatch; caller-supplied
receipts still require exact equality.
For durable artifact producers, a `FINISHED` report may commit its page only
after the corresponding Coordinator task has entered `SCHEDULED` or `RUNNING`.
Preparing an issued identity alone cannot commit the page. Exact retransmission
is acknowledged after publication; a new terminal sequence after completion
cannot commit the page again.

For non-tabular artifact work pages, the same canonical report decoder verifies
original durable bytes, the exact execution owner, page coordinates, selected
source and generation before accepting the output projection. The publication
transaction independently replays the accepted report of each complete page
through a bounded database cursor before committing the manifest. Input and
output role/coverage checks are independent of this report provenance. Ordered
TABULAR_EXPORT additionally retains its physical-schema, chunk and scoped
revision contracts. Report provenance alone does not establish an original
object-store version acknowledgement, authorization to reclaim an object, or
cross-generation artifact membership.

Durable artifact graph and exchange evidence values are independent of JSON and
JDBC. `GenerationStageGraphCodec` and `GenerationExchangeEvidenceCodec` own their
canonical persistence bytes and SHA-256 identities. Both writing and replay
limit the complete encoded envelope to 16 MiB, including JSON escaping and
Base64 expansion. Encoding stops before buffering excess bytes; oversized
evidence cannot be persisted and later become unreadable. The submission
factory validates graph size before returning a dispatch specification, and
all build insertion paths validate again before SQL mutations, including
caller-owned transactions. Domain record construction alone is not persistence
admission. Graph format 4 binds the planner's partition-local proof and the exact
splittable input identities to the immutable stage plan and exchange shape.
Replay checks the allowed sides against the saved Substrait join in the same
pass that verifies its exchange schemas.
On submission, the initial graph write and exchange index share the same
computed digest. Claim, registration and publication transactions carry the
digest verified by their existing authority read into exchange validation.
Registration uses one locked lookup for the original allocation, source
snapshot and physical producer count, alongside the existing graph index check.

The durable DAG reuses the live byte-based coalescer and skew selector for
eligible HASH inputs. Before allocating the output or issuing a lease,
PostgreSQL freezes the physical task layout under the job lock. The transaction
retires surplus pages after a reduction or appends pages and increments the
admitted count after an expansion. The original submission identity used for
idempotent admission is preserved. Recovery restores the same task ordinals
and range certificates under the current owner even if adaptive settings
change. Downstream partitions retain their original shape.

Exchange finalization commits a compact digest of each available batch range
index. A freeze reads the compact input receipts once to verify complete
coverage and every required pair of certified ranges. The claims read their
certificates in the existing page lookup and verify the exact Worker binding.
Physical producer completion and finalization use the registered task count.

Finalization stores the original provider message in a PostgreSQL binary column.
The same insert binds its SHA-256 to the compact receipt. PostgreSQL checks the
digest when a relational producer succeeds and protects the winning row until job
retirement. The first finalization insert checks the exact contiguous cohort of
successful producer pages in PostgreSQL using only page metadata. Claims and
recovery use that committed proof without transferring or rehashing producer
reports. An idempotent finalization conflict compares the retained provider bytes
and partition evidence. First finalization and retries lock only the exact
registration and its pinned source snapshot.

Relational export stores each producer-to-consumer dependency once in the stage
graph and its exchange index. A consumer page is eligible only after its incoming
exchanges have finalized. Exact claim and issued-lease preparation therefore skip
page dependency and split reads for those consumers. Root stages still read their
frozen scan splits, and artifact reductions still read their ordered page inputs.

Durable graph startup validates the complete exchange index. Dispatch then locks
one exact page window under the current authority and either restores the stored
Native winner or prepares a new lease for each partition. Both operations use the
same page read. A blocked window or a failed preparation issues no new leases.
Claims and issued-lease preparation read only the immutable registrations and
finalized receipts attached to the current stage. Producer completion locks only its output
allocation and exact issued page. Each consumer verifies the partition range's
manifest digest, committed sequence, row count, and byte count against the
finalization receipt for its incoming edge. Allocation recovery fetches just
the registration for the requested edge. Registration returns its committed
original issuer to the active DAG, and the finalize callback reuses that immutable
registration while PostgreSQL validates current authority and producer winners.

Generation values live in `pangrova-generation-api`; they do not own serialization. Canonical graph,
exchange and source-split codecs live in `pangrova-generation-codec`. Submission construction,
publication routing and generic immutable read binding live in `pangrova-generation-workflow` under
`org.pangrova.generation`. The generic reader has no Query retrieval intent or ANN eligibility
branch; query-side retrieval planning selects the capability and handles permitted exact-plan
fallback. Task-local materialization still verifies the exact source object coverage and checksum.

AI Control owns the catalog export request. The Coordinator installs
`CoordinatorDataCatalog.Stores` once with the feature catalog, export build
store and Training Dataset lifecycle store. Feature View and Training Dataset
statements require that installation, the Generation owner and a catalog.
The Training Dataset service also checks that access control is installed.
Both services can operate without an active Indexing scheduler. A qualified
Dataset release or external replica configuration fails startup if the
durable Dataset owner is missing. Qualified synchronous generated writes
require Indexing and the publication journal.

When Indexing is enabled, the Generation owner must also supply index metadata,
build claims and the publication router. The router sends vector and text
indexes to the index publisher, generated columns to the generated-value
publisher and tabular exports to the export publisher. It rejects unknown
output types. Selecting a MetaServer deployment alone does not enable these
publication services.

Materialization lifecycle writes and reader-pin acquisition share the
materialization JDBC transaction helper. Pin acquisition still locks the generation
for share and checks its readable state on the same connection as the upsert.
Materialization and Shuffle transaction owners roll back SQL, runtime, and Error
failures, retain rollback exceptions as suppressed causes, and close their owned
connections without restoring auto-commit after a failure. This prevents failure
cleanup from committing a partial object, pin, or shuffle mutation; it does not
change publication authority, lock order, or caller-owned transaction boundaries.

Arrow Flight (data plane):
- Shuffle data pull + Client result pull (gRPC streaming)

**Query API (Coordinator REST, v2)**

Version-checked REST requests send `X-Pangrova-Api-Version: 2`. A request that
omits the header is served at the current version and the omission is recorded
once per Coordinator process; a value outside the supported range is rejected
with HTTP 422 and `API_VERSION_UNSUPPORTED`. Pangrova keeps no
backward-compatible REST version, so the rejected value is the compatibility
signal. Query submission, live state, cancellation, and result
retrieval share the explicit result-disposition contract.

Submit query `POST /v1/query/submit`

Request:
```json
{
    "query": "SELECT * FROM orders",
    "session_properties": {"catalog": "iceberg", "schema": "analytics"}
}
```

Response:
```json
{
    "query_id": "query-20260206-001",
    "state": "QUEUED",
    "result_disposition": "PENDING",
    "result_endpoint": null,
    "column_names": []
}
```

The response above shows a pending submission receipt. `PENDING` means the query
has no readable result endpoint yet. `STREAM` means the response carries an
opaque Arrow Flight `result_endpoint`; its publication and disposition are visible
in the same live status version. `NONE` means the statement is legally resultless
and must not carry an endpoint. `PENDING` must not survive a terminal state, and a
query cannot change between `NONE` and `STREAM`. Empty `SELECT` statements and
control-plane results with a schema remain `STREAM`, even when they return zero
rows.

Clients poll live state while the disposition is `PENDING` and open Flight only
for `STREAM`. A terminal `FINISHED/NONE` outcome is successful completion without
rows to fetch. Resultless DDL/DML therefore do not require an Output Worker or
Coordinator Flight endpoint. An asynchronous Native write can report `PENDING`
while it commits; the outer statement subsequently publishes either the
materialized control-plane `STREAM` or terminal `NONE`. Bounded output still
requires an active reader before the query can finish.

Query state `GET /v1/query/{queryId}/state`

Live response:
```json
{
    "query_id": "query-20260206-001",
    "state": "RUNNING",
    "result_disposition": "STREAM",
    "result_endpoint": {
        "host": "worker-3",
        "port": 9090,
        "ticket": "opaque-ticket",
        "protocol": "grpc"
    },
    "version": 7,
    "drained": false,
    "stats": {
        "elapsed_time_ms": null,
        "queued_time_ms": 12,
        "rows_returned": null,
        "rows_written": null,
        "affected_rows": null
    }
}
```

Live status always includes `result_disposition`, `version`, and `drained`.
Optional `error`, `stats`, and `result_endpoint` fields are omitted when absent.
Every key inside a published `stats` object is serialized, so an unprovable
counter is visible as `null` rather than a zero. Each counter carries only what
this Coordinator can prove: `queued_time_ms` is measured once when the query
first reaches `RUNNING` and stays absent for a query that never executed;
`elapsed_time_ms` is the terminal audit wall time, so a live status reports it
as `null`; `rows_written` and `affected_rows` come from the connector commit and
appear only on the terminal status of a write statement, with a copy-on-write
rewrite proving published rows but not an affected count. `rows_returned` is
never reported, because result rows stream to the client from a Worker and the
Coordinator observes no delivery count it could state honestly. Totals are never
summed from per-task reports, which double-count under speculation.
Result endpoint protocols are canonical: `grpc` or `grpc+tls`.
`version` orders live owner snapshots and supports bounded waits. A live owner
publishes `drained` after local resources have exited and the execution anchor
and execution-bound tenant reservation have been returned. When retirement
passes to recovery, local cleanup finishes without publishing `drained`.
Recovery in the same process wakes existing drain waiters after commit. An
authenticated status request to a former owner can confirm a peer's retirement
with one indexed check. Each query permits one check in flight, and active or
already retired queries use the in-memory status.
Historical journal diagnostics contain only `query_id` and `state`.

Cancel query `POST /v1/query/{queryId}/cancel`

Response (HTTP 202):
```json
{
    "query_id": "query-20260206-001",
    "cancelled": true,
    "outcome": "CANCEL_ACCEPTED"
}
```

Cancellation acceptance is not physical-drain evidence. Clients use a targeted
live state wait for `DRAINED` when they need resource-release confirmation.

**Internal Worker task API**

`POST /v1/task` uses `application/x-protobuf` for both the request and the
acknowledgement. `TaskSubmission.task` carries one typed v2 `TaskRequest`.
Private COPY submissions use the Worker mutual-TLS listener and carry the
original canonical bytes and scoped ticket in `TaskSubmission.copy`. The
Worker keeps the ticket outside the Native request. HTTP admission verifies the
immutable task structure and plan checksum in Worker Java. When Meta hard
membership is configured, the Coordinator first registers the exact original
SourceAuthority task selection through the one selected Meta mTLS channel,
uploading only the immutable logical write-binding and request frames to the
configured source frame provider route and binding the canonical seal, Worker
execution identity, execution owner fence and control epoch; MetaServer
independently validates the original source, ACL, catalog, admission, subject,
anchor, Worker qualification and frame policy before persisting the task
plan/frames/partition/task. Worker admission then verifies the canonical
original task seal through Meta's task-selection authority using the exact
current Ready lease and binds the returned original control epoch; legacy
deployments keep the control epoch handshake. Unavailable, denied, stale or
mismatched coordinator-side selection fails closed before network dispatch. The
Worker entry point implements the local membership and admission interfaces
through one `WorkerMetaSession` in the server bootstrap module. That session
pins the enrolled leaf before resolving the registry and owns the same
authenticated channel for membership, telemetry and task verification.
An unresolved registration keeps admission closed. Shutdown retains the
channel and process ledger until the original outcome is resolved and any
registered member retires after the physical task drain. Resolution never
resends registration.

The HTTP adapter retains the validated submission and its typed callback context
together through task routing and Native task creation. Admission checks a compaction task against its
JVM preparation grant. Relational execution and callbacks crossing JNI require a
positive Native memory grant. For retained reads, admission checks the
reader against the whole task, including the physical source projection and the
I/O grant for export stages. Native read qualification checks the same process
identity, control epoch and execution owner that Worker task admission uses.
A read can only observe its admitted execution owner. This check leaves the owner and its
retention deadline intact. An epoch or owner change fences a read still being prepared. Binary callback
decoding and validation apply when a callback crosses JNI. Native also validates
the local execution request at that boundary. Worker admission, memory accounting
and progress reports read task metadata from the canonical request. Scan split
messages are passed to Native as the task's canonical split list. The HTTP
contract carries the attempt identity, resource grant and task kind directly.
The Worker derives its scheduling classification from the task kind and the
direct-result option. Worker validation reads generated resource grant fields
directly. Unsigned values beyond Java accounting range and unknown grant fields
are rejected.

The Worker decodes the binary HTTP request directly from a bounded stream.
It rejects a declared or observed body over 128 MiB. COPY retains the exact
embedded task bytes for ticket redemption.

The Worker returns a `TaskSubmitAck` with an `admitted` or `rejected` outcome.
An admitted acknowledgement carries the canonical task ID and any result or
Shuffle endpoint owned by that task. Shuffle tickets remain opaque bytes and
are ordered by output partition for direct lookup. A repeat delivery of the
same task waits asynchronously for the original task's endpoint setup.
For OUTPUT tasks, the original acknowledgement and replays wait for Native to
register the exact Flight producer, schema and queue and to start its drivers.
Native signals this transition on the task start call's callback. The Worker
releases its HTTP body and setup budget after JNI setup and waits for the signal
without a Jetty or setup thread. A failure before registration settles the same
acknowledgement with the captured Native error and retains its drain path.
Flight authenticates the signed ticket and claims the matching readable
registration immediately. An absent, revoked or unready registration is rejected
without a separate registration wait in the data plane.
The Worker bounds pending retry acknowledgements and uses the original task
deadline for each HTTP observation. The first request hands setup to a separate
Worker executor after the exact reservation, with 64 active setups and 64 queued
setups. A shared 128 MiB allowance covers the bytes entering decode and the
bodies queued or running through setup. Declared lengths acquire allowance before
decode. Streams without a declared length acquire it as bytes arrive. Exact
replays release their request bytes after joining the existing admission.
Setup rechecks
authority before allocating task resources. Cancellation and shutdown can
identify the actual owner during setup. Setup failures return a rejected acknowledgement
with the original diagnostic after recording the task's terminal outcome.
The Coordinator verifies
the returned identity and endpoint scope before recording the dispatch result.

| Scenario | HTTP status | Acknowledgement |
|----------|-------------|-----------------|
| Task admitted | 200 | `admitted` |
| Missing, malformed, or invalid task | 400 | `rejected` |
| Authentication or private transport rejected | 401 or 403 | The auth filter rejects unauthenticated callers. The task endpoint rejects plaintext COPY |
| Stale control or execution owner | 409 | `rejected` |
| Task request body exceeds 128 MiB | 413 | `rejected` |
| Unsupported request media type | 415 | The router rejects the request |
| Worker has yet to observe the submitted control epoch | 425 | `rejected`. The Coordinator can resend the identical binary body within its deadline |
| Worker control not ready or task admission, body, or setup capacity exceeded | 503 | `rejected` |
| Internal submission failure | 500 | `rejected` |

`DELETE /v1/task/{taskId}` seals the exact issued attempt using a binary
`TaskAdmissionSealRequest`. HTTP 202 leaves physical release pending. HTTP 200
returns a canonical exit-only `TaskReport`. The
`TASK_ADMISSION_EXPIRED_WITHOUT_LIVE_OWNER` receipt identifies present absence
after the exact deadline. It carries the original attempt and Worker
incarnation and contains no Native execution results.

The canonical task carries the Substrait plan, splits, resource grant, security
context and fenced exchange bindings. A producer retry uses a new downstream
attempt. The stable producer identity and epoch, attempt and fencing token
protect consumers from mixing output from different attempts.

**Composite Task Model**: A read-dependent write runs as a Worker task. The
Native execution/drain path and Java connector sink share the task lifecycle:

1. **Native producer**: Velox executes the SELECT plan and places RowVectors on the task's output queue.
2. **Write drain**: Native serializes each output batch to Arrow IPC and synchronously invokes the Java `NativeWriteExecutor`/`ConnectorPageSink` through JNI. `finishWithMetadata()` returns a staged connector fragment; it does not publish the catalog snapshot.
3. **Catalog publication**: The Coordinator collects fenced task fragments and calls the connector's `finishDistributedWrite()` after all required tasks succeed. See [distributed-writes.md](./distributed-writes.md) for recovery limits.

The Coordinator signs distributed write tasks as `TASK_KIND_WRITE` with the canonical write binding.



**Write completion**

A finished write task publishes its connector commit metadata or staged
fragments in `TaskWriteEvidence`. The Coordinator validates the attempt and
write binding before collecting any fragment. It publishes one connector
commit after the required logical tasks succeed. On query failure it seals
remaining admissions and starts orphan cleanup. The durable write journal
fences publication and records the commit outcome for recovery.

**Write Path Backpressure**: The Native write drain synchronously invokes the
Java page sink for each IPC batch. A slow connector delays draining the bounded
output queue and backpressures the Native producer. Queue closure alone does
not authorize publication: the drain checks the producer's terminal outcome
before finalizing the staged fragment.

**Worker status delivery**

`POST /v1/task/status-report` uses `application/x-protobuf`. A
`TaskStatusDelivery` carries the Worker ID, task role, report sequence and
timestamp. Progress carries the complete issued `TaskAttemptId` and the
lifecycle state. Terminal delivery carries the exact canonical `TaskReport`
bytes. The Coordinator parses the report once at ingress. A durable generation
commit uses that parsed report and the same original bytes for exact replay.
The Coordinator reads attempt, lifecycle state, usage, coverage,
structured error and Native statistics from that message. Supplemental
statistics are allowed when canonical Native statistics are absent. Write
commit evidence travels as opaque binary fragments in the same delivery.

The Coordinator validates the report against the exact issued task and joins
any required publication work. `TaskStatusAck` carries the task ID, sequence
and a typed directive. An unchanged retry can obtain the same acknowledgement.
A stale or changed report is rejected. A retired read-result notice can be
acknowledged separately from physical release.

The authenticated status route accepts up to 8 MiB including write fragments.
Canonical terminal evidence is bounded to 4 MiB. Other Coordinator task and
public routes retain their configured request limit. The Worker control client
decodes its bounded drain response in the protocol layer and validates the
exact issued attempt before the Coordinator uses the receipt. Ordinary status
reports share the same origin and drain-state checks.

The Worker completion monitor reads a scalar Native lifecycle state through JNI.
Its in-progress wait wakes on terminal publication and has a 50 ms timeout for
live quota checks. Worker-executed CDC tasks signal after storing their terminal
receipt.
Terminal handling reads the full Native report for usage, coverage, and statistics
when available.
Native derives those fields from one Velox statistics snapshot. The Worker
retains the parsed immutable statistics through terminal handling and replaces
them with the final report's statistics on actual release. Both execution
backends retain the validated release report alongside its exact canonical
bytes. Drain checks and publication of that same terminal fact use the retained
report. A release retry after executor retirement uses the staged receipt. The
first terminal report retains its validated bytes and parsed message as well.
The Worker derives structured errors from that evidence and builds
reconciled reports as typed messages before encoding them for publication.
The failure path also reads the Native report to extract the original error.
Native tasks publish `FINISHED` with a validated Native-origin `TaskReport`.
Worker-executed CDC tasks use their own completion and drain evidence. For
`FAILED` or `CANCELLED`, the Worker may produce a fenced
`TASK_REPORT_ORIGIN_WORKER_RECONCILED` report when Native did not produce a
usable terminal report. That report preserves a structured Native error only
from the same attempt and Native origin; Native usage must also fit the task's
resource grant. Its zero completed work units mean no trustworthy successful
work-unit evidence was available; they do not claim that every split physically
ran and failed. A reconciled report cannot claim success. Terminal reports with
an unspecified origin, missing canonical bytes, or mismatched identity/coverage
are rejected.

During shutdown the Worker seals new admissions and waits for the setup
callbacks to exit before retrying their retained cleanup actions. Each
outstanding owner gets a cleanup attempt even if another owner fails.
Until preparation, rollback and admission have drained, the Worker keeps
the task executor and transports available for reconciliation. An attempt
that failed before handoff can return a closed-without-owner receipt only
after its rollback finishes. It never enters Native retirement.

A cancellation request first enters the Worker-only, nonterminal `CANCELLING`
state and signals Native. This local state or Native's `CANCELLED` status alone
is not a driver-join proof. The Worker releases the Native executor (whose
release call joins the driver) before returning task memory budget, entering
`CANCELLED`, and publishing its canonical terminal report. If release fails,
the task stays `CANCELLING`, the budget remains reserved, and no cancellation
completion is reported. `FINISHING` is a non-cancellable commit point reached
only after Native completion metadata has been captured; a later cancel request
receives a conflict rather than racing result publication.

For at most 4,096 splits, a Worker-reconciled report identifies each missing split.
For a larger task with zero trustworthy completed units, the v2
`CoverageReport.all_work_units_failed` flag provides bounded aggregate coverage
instead of truncating split IDs. The name denotes the absence of trusted success
evidence, not a physical failure assertion for every split. Source/snapshot and
artifact identities remain explicit: Worker admission rejects a task with more
than 4,096 distinct source/snapshot identities or more than 4,096 bound artifact
identities, because such a report cannot pass the Coordinator's coverage limit.
The planner/scheduler must partition such work across tasks; a Worker must not
silently truncate these identities.

#### 3.3.4 Arrow Flight Data-Plane Protocol

**Flight tickets**

Worker-to-Worker Flight uses the producer route supplied by the sealed
Exchange input binding. The ticket identifies the signed producer handle,
query, stage, output partition, plan epoch, attempt and fencing token. The
server validates the route against the owning attempt before returning
serialized pages. The consumer enqueues those pages for its Velox Exchange
operator and closes the input on producer EOF.

![Output Worker and Compute Worker](../../website/static/img/diagrams/generated/query-execution-22-af8a736534.svg)

**Result pull (Client to Output Worker)**

For Worker output, the HTTP result endpoint contains the Worker address and an
opaque signed ticket. The client passes that ticket directly to Flight DoGet. The signed
payload contains a ResultReadGrant that binds the task attempt, caller security
context, scope and expiry. DoGet validates the grant against the registered
Native output before claiming the stream.
The stream retains the admitted task identity and uses it for batch reads. Each read checks the live cancellation, revocation and deadline conditions before publishing data.

HTTP can advertise the endpoint while Native initializes the task. An early
DoGet waits up to 750 ms for the readiness notification. The Worker activates
the registration after the Velox task has started. The same registry lock
guards readiness and the one allowed stream claim. Registration retirement
and server shutdown wake pending readers and producers.

Each OUTPUT Driver prepares final Arrow record messages into a shared byte
window. Queued messages and buffers held by Flight use the same credit. A
full window suspends the Driver until a message's last buffer is released.
Successful producer completion seals the queue. The Flight transport commits
the result task after writing the stream, and an earlier disconnect fails it.
The client reads to EOF and observes physical cleanup through the HTTP query state. The
Coordinator serves control-plane statement results through its own result source.

#### 3.3.5 Full Interaction Timeline

**Happy Path**

![Timeline →](../../website/static/img/diagrams/generated/query-execution-25-0346494d36.svg)

**Scheduling timing constraints**

| Constraint | Description | Rationale |
|------|------|------|
| Compute Tasks scheduled before Output Task | The Coordinator must schedule Stage 1 before Stage 0 | The Output Task needs to know the Flight endpoints of upstream Tasks |
| Result transport published atomically with STREAM | SubmitQueryResponse can return PENDING until the output or control-plane endpoint is registered | Clients never mistake pending publication for a resultless query |
| Client may connect before Native output is ready | DoGet waits for the actual output registration | The stream carries its schema and then waits for the first RecordBatch |
| Compute Tasks may produce data before the Output Worker connects | The Shuffle Buffer caches data, waiting for downstream to pull | Decouples upstream/downstream startup ordering |

**State machines**

![State maintained by the Coordinator:](../../website/static/img/diagrams/generated/query-execution-26-94b1707bb4.svg)

State transition rules:

| Current State | Event | New State | Action |
|----------|------|--------|------|
| QUEUED | Queue timeout or insufficient resources | FAILED | Notify Client that the query failed |
| QUEUED | Client cancels | CANCELLED | Remove from queue |
| PLANNING | SQL syntax error / insufficient permissions / table does not exist | FAILED | Notify Client that the query failed |
| PLANNING | Client cancels | CANCELLED | Abort planning |
| SCHEDULING | No available Worker | FAILED | Notify Client that the query failed |
| SCHEDULING | Client cancels | CANCELLED | Cancel already-scheduled Tasks |
| SCHEDULING | All Tasks scheduled successfully | RUNNING | Begin monitoring Task states |
| RUNNING | All Tasks FINISHED | FINISHING | Wait for the Client to finish pulling |
| RUNNING | Any Task FAILED (retryable) | RUNNING | Reschedule the failed Task |
| RUNNING | Any Task FAILED (non-retryable) | FAILED | Cancel all Tasks, notify Client |
| FINISHING | Client finished pulling or timed out | FINISHED | Release all Task resources |
| RUNNING | Client cancels | CANCELLED | Cancel all Tasks |

A streaming query waits for EOF or timeout before logical completion can
finish. A resultless statement publishes `FINISHED/NONE` without waiting for a
Flight reader. Terminal publication converts any unresolved `PENDING`
disposition to `NONE`; an already published `STREAM` endpoint remains attached
for failure and cancellation diagnostics.

#### 3.3.6 Exception-Scenario Interaction Timelines

**Compute Task failure → reschedule**

![A Stage 1 Task on Worker-1 fails during execution (e.g., S3 read timeout):](../../website/static/img/diagrams/generated/query-execution-27-08fb7f4de5.svg)

Key decisions:
- After the Output Worker receives UpdateExchangeSources, it must discard all already-pulled data and restart
- Reason: an upstream Task reschedule means the data must be recomputed; partial results cannot be reused
- The Velox Task must reset: destroy the current Task and create a new one with the same Plan

**Output Worker crash → reschedule**

![Output Worker crash:](../../website/static/img/diagrams/generated/query-execution-28-c4e4293647.svg)

Key decisions:
- Upstream Compute Tasks are unaffected and keep running (the Shuffle Buffer retains data)
- The new Output Worker re-pulls all data from the upstream Tasks
- After the Client SDK detects the endpoint change via GetQueryStatus, it reconnects automatically
- The Client receives data from the beginning (resumable transfer is not supported, because the Output Task is stateful — MergeSort/TopN require the full dataset)


**Shuffle Buffer Retention Policy**: When the Output Worker crashes, the Shuffle Buffer on Compute Workers follows these rules:

| Scenario | Compute Task State | Shuffle Buffer Behavior |
|----------|-------------------|------------------------|
| Compute Task still RUNNING | RUNNING | Buffer continues to fill; bounded queue applies backpressure if full. Compute Worker pipeline yields until new Output Worker connects and drains. |
| Compute Task FINISHED, buffer not yet drained | FINISHED | Buffer data retained until all downstream Tasks confirm consumption OR retention timeout expires (default: `shuffle.retention-timeout = 5m`). |
| Compute Task FINISHED, retention timeout expired | FINISHED | Buffer released. New Output Worker must trigger Compute Task re-scheduling via Coordinator. |

If the new Output Worker connects before the retention timeout, it resumes pulling from the existing Shuffle Buffer (data is replayed from the beginning of each partition). If the buffer has been released, the Coordinator re-schedules the affected Compute Tasks with the same splits.

**Client disconnect → timeout cleanup**

![Client abnormal disconnect:](../../website/static/img/diagrams/generated/query-execution-29-84898f7df7.svg)

If the Client reconnects before the timeout:

![Client          Output Worker](../../website/static/img/diagrams/generated/query-execution-30-2caf1a63e3.svg)

**Memory pressure → Spill + backpressure**

![Output Worker memory pressure:](../../website/static/img/diagrams/generated/query-execution-31-d5bcc40086.svg)

**Error classification and retry policy**




| ErrorCategory | Error Code Range | Example | Retryable | Retry policy |
|---------------|-----------------|------|--------|----------|
| USER_ERROR | 1000-1999 ([08 §3](./resilience.md)) | SQL type mismatch | No | Directly FAILED |
| INTERNAL_ERROR | 3000-3999 ([08 §3](./resilience.md)) | NullPointerException | No | Directly FAILED, log a Bug |
| RESOURCE_ERROR | 2000-2999 ([08 §3](./resilience.md)) | OOM (still insufficient after spill) | Conditional | Retry once after waiting for memory to be released |
| EXTERNAL_ERROR | 4000-4999 ([08 §3](./resilience.md)) | S3 timeout, HDFS unavailable | Yes | Exponential backoff retry, up to 3 times |
| EXCHANGE_ERROR | 5000-5999 ([08 §3](./resilience.md)) | Upstream task failure, connection dropped | Yes | Retry after the upstream task is rescheduled |

Retry decision flow:

![Task FAILED](../../website/static/img/diagrams/generated/query-execution-32-917c09cb72.svg)

#### 3.3.7 Exchange Data Pull

The Coordinator dispatches canonical v2 stage edges with exact producer task
identity, partition count, endpoint, and signed ticket. Java handles placement
and lifecycle, not per-batch shuffle forwarding. The producer's Native callback
serializes and commits partitioned pages to its Native Flight server. The
downstream `PangrovaExchangeSource` obtains the bound endpoint and pulls its
partition through Flight DoGet into the Velox Exchange operator.

The producer reports `FINISHED` only after every buffered partition has
flushed and the queue has committed. Cancel, deadline, or failure aborts the
queue; a downstream reader must fail on aborted or incomplete input rather
than treating it as clean EOF. Flight demultiplexing and the bounded queue
provide backpressure without a Java `addBatch` bridge.

The Coordinator routes durable Shuffle producer reports by the exact task kind it issued. Progress reports use that local binding. A finished report is published with the durable job association and execution-owner fence before its stage advances.
Durable recovery and producer completion use the exchange registration and finalization evidence read under the same barrier locks in their transaction.
One PostgreSQL query reads the exchange graph, registration, finalization, and pinned source snapshot with shared row locks and a bounded JDBC cursor window. Finalized producer winners are verified against their authoritative partition records.

Durable stage scheduling inspects up to eight consecutive partitions per
transaction. Each dispatch window then claims its unfinished partitions in one
transaction. One PostgreSQL statement distinguishes invalid page identities
from valid pages that are unavailable or locked. The claim revalidates current
authority, execution ownership, and exchange barriers once for the window and
reuses the same locked exchange evidence to prepare each request. A failed
preparation rolls back the window's new attempts. The Coordinator sends tasks
only after the claim transaction commits.

Two ordered PostgreSQL reads load the canonical splits and dependency page IDs
for the exact claim window. The same transaction locks each referenced
publication once and reuses its coverage pin across the window. Object and
checksum reads use the union of the window's source IDs. Each request verifies
its split checksums and receives only its source objects and generation-wide
objects.

An idempotent artifact submission compares the persisted page allocation,
canonical checksummed splits, and producer dependencies in their stored order.
PostgreSQL reads each of these tables once for the job while the submission
holds the job row lock.

Producer completion verifies current authorization once under the transaction's
publication lock. It checks the execution deadline again after acquiring the
exchange, job and page locks. The completion barrier advances from the job
counters already read under the row lock. Shuffle-only reports skip split
loading.

Relational replay decodes the immutable stage bindings and calculates the plan
checksum before opening the claim transaction. Each request keeps its exact
split, publication and lease evidence. Loading the dispatch specification and
validating its authorization scope share the transaction-level publication lock.
Task preparation uses the direct roles already verified by table authorization
on this connection.

#### 3.3.8 Coordinator Scheduler Design

**Stage scheduling order**

Each live or durable dispatch cohort resolves its tenant placement before the first task is issued. The PostgreSQL placement lookup reads the current tenant status and its assigned resource pool. Later stages and retries repeat that lookup. Local Shuffle still requires the same exact Worker incarnation. Durable dispatch refreshes the in-memory Worker inventory and filters eligible Workers before each claim window. Each partition is ranked against its exact operator bindings inside the transaction.

The Coordinator schedules in topological order of the Stage DAG: leaf Stages are scheduled first, and the Output Stage is scheduled last.

For live reads, Worker progress and task acknowledgement release downstream preparation onto a bounded Coordinator pool. Multiple readiness signals for the same query share one queued operation. The operation holds query issuance until preparation exits, including split-source close. Queue saturation fails the affected query with a resource-exhaustion error. A Java linkage failure during preparation fails the query with the dispatch error and retains the original cause. The dispatch waiter is notified immediately, and preparation releases its issuance operation as it exits. Fenced publication and durable recovery retain their authoritative completion order.
The immutable DAG indexes exact incoming and outgoing exchange edges for each
stage. Preparation checks the dispatched producer cohorts and validates each
distinct wire plan. When the consumer already declares the exact producer
schema, the bound Substrait tree can be reused directly.

Live leaf tasks place the largest estimated scan work on the least loaded
partition. The Coordinator estimates work once while binding each split and
stores the weight beside the canonical split. It combines planned input bytes,
file-open overhead and row decode costs. Iceberg uses the planned range, auxiliary delete bytes and
estimated rows from its scan task. Paimon merge scans count each physical input
and its rows, including the bound deletion vector when present. Lance
manifest partitions use their bound row count and a minimum weight because
the number of physical files is unavailable at this boundary. The estimate
issues no catalog, PostgreSQL or storage requests. Artifact-backed tasks
keep each source object's splits together.

The starting weights are 4 MiB per file open, 32 byte-equivalents per decoded
row and 64 per Paimon merge input row. The Worker enforces physical I/O, memory
and task grants against the immutable task binding. [Spark file-open cost](https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html)

![Stage DAG example (SELECT ... JOIN ... ORDER BY ... LIMIT):](../../website/static/img/diagrams/generated/query-execution-33-90eae7ac69.svg)

**Scan Worker placement**

For live scans and durable partitions the Coordinator first checks tenant
placement, active health, memory fit and exact capability bindings. Among
eligible Workers it ranks
the work already assigned in the current issuance window plus the current
partition's estimated work multiplied by the larger of two task counts.
The Worker heartbeat counts reservations from setup through physical release,
including attempts admitted by other Coordinators. The local count represents
the Coordinator's exact assignments to that Worker incarnation. Taking the larger count accounts for
assignments the heartbeat has yet to include without summing overlapping samples.

The Coordinator counts a bound task before transport. A pre-transport
rollback or the first exact physical drain receipt releases that count.
Logical task completion alone leaves it counted. The window adds work for
partitions selected before their assignments are bound. Later windows see
the bound attempts through the existing task tracker. Placement uses local
memory and the current topology snapshot.

For tied scan work, the selector prefers reported cache hits, then eligible
consistent-hash targets for scans without explicit operator bindings. The
configured scheduling strategy ranks the remaining candidates. Live stages
without scan work retain the existing resource and capability selection. Local
Shuffle pins the first selected Worker incarnation for the query.

Durable partitions estimate work from their frozen physical split ranges, typed
file details and the encoded bytes of published exchange inputs. Partitions with
no estimated input count as one unit of work. The estimate uses the request
already built for the fenced claim, with no additional PostgreSQL or storage
request. Workers with equal projected work use the configured scheduling
strategy as the tie breaker.
[Trino node scheduling](https://trino.io/docs/current/admin/properties-node-scheduler.html)

#### 3.3.9 Multi-Stage Exchange Scenarios

Output Tasks appear not only at the final output; intermediate Stages also have Exchanges. Below is the full interaction for a multi-Stage scenario.

**Three-tier Stage example**

![SQL: SELECT c.name, SUM(o.amount)](../../website/static/img/diagrams/generated/query-execution-35-e4e3e43479.svg)

The task content of each Stage:

| Stage | splits | exchange_sources | output_config |
|-------|--------|------------------|---------------|
| Stage 3 (N tasks) | Splits of the orders table | empty | empty |
| Stage 2 (N tasks) | Splits of the customers table | empty | empty |
| Stage 1 (M tasks) | empty | All task endpoints of Stage 3 + Stage 2 | empty |
| Stage 0 (1 task) | empty | All task endpoints of Stage 1 | ticket, buffer config |

**Difference between an intermediate Stage's Exchange and the Output Stage's Exchange**

| Dimension | Intermediate Stage Exchange | Output Stage Exchange |
|------|---------------------|----------------------|
| Exchange type | REPARTITION (many-to-many) | GATHER (many-to-one) |
| Downstream consumers | Multiple tasks (by partition) | 1 Output Task |
| Data routing | Hash(key) % partition_count | All sent to partition 0 |
| Shuffle Buffer | Bucketed by partition | Single bucket |
| Backpressure scope | Only affects the upstream of the corresponding partition | Affects all upstream |

**Shuffle Buffer design**

The Shuffle Buffer on the Compute Worker is responsible for buffering data produced by the Velox Pipeline, waiting for downstream tasks to pull it.

![Compute Worker Shuffle Buffer](../../website/static/img/diagrams/generated/query-execution-36-75a6259321.svg)

#### 3.3.10 Worker-Only Relational Result Path

Planner folding may produce `LogicalValues`, but that plan is still serialized
into the ordinary task contract, executed by Native, and served from the selected
Output Worker. Empty results (`LIMIT 0`) take the same route. There is no
Coordinator result-cache hit or writeback path; result caching can only be
reintroduced behind a Worker-owned protocol.

`SHOW`, `DESCRIBE`, session control, DDL status, and DML acknowledgement rows are
bounded control-plane responses. `StatementDispatcher` alone may publish these
through the isolated control-plane transport. It fills one bounded Arrow batch
and hands the same vectors to Flight on the request thread. This removes the
intermediate IPC buffer and the batch-fill thread. A ticket admits one reader. The query
retains its operation and tenant slot until the serving read exits and the
batch allocation is released. An unopened batch releases its operation on
expiration, query failure, cancellation, or Coordinator shutdown. Active readers
retain their allocation until exit. The query and transport track these transitions
in memory. Relational `SELECT` code cannot
access that service or its buffer. Connector system-table `SELECT` statements
therefore compile and dispatch like any other query, and fail closed if the
connector/Native scan contract is unavailable.

All DML row production follows the same boundary. `INSERT VALUES` and static
`INSERT OVERWRITE ... VALUES` compile to typed Substrait values relations and run
as canonical v2 write tasks on ordinary Workers. The Worker alone opens the
connector page sink; the Coordinator only registers the write intent, validates
the canonical task report, fences the attempt, and commits returned fragments.
There is no Coordinator JVM `Page`/`ConnectorPageSink` fallback.
The Coordinator records the terminal task state before notifying the Stage DAG.
When the task set appears finished but an asynchronous downstream stage remains,
the query finalizer holds its metadata-operation permit and subscribes to the
DAG's terminal event. Only successful DAG completion with all tasks finished
can publish the logical query result; failure or cancellation releases the
permit without committing the query. No per-query polling thread is used.
For INSERT, Calcite's `UNION ALL` of single-row literal projects is packed into
one values relation when every field is already a literal or has only a
nullability cast. Value-changing casts and dynamic expressions keep their
ordinary plan so the planner does not evaluate them outside the query session.

#### 3.3.11 Client SDK Wrapper

The Client SDK hides the Output Worker redirection details from the user:

```java
// User's perspective — no different from traditional JDBC
try (Connection conn = DriverManager.getConnection("jdbc:pangrova://coordinator:8080")) {
    ResultSet rs = conn.createStatement().executeQuery("SELECT * FROM orders LIMIT 10");
    while (rs.next()) {
        // The user is unaware that data comes from the Output Worker rather than the Coordinator
    }
}
```

```
SDK internal flow:
1. POST /v1/query/submit→ Coordinator
2. Use a readable endpoint from the submit receipt or wait for the next status
   version on the Coordinator endpoint that accepted the query
3. For STREAM, open Arrow Flight DoGet(resultEndpoint) and return a forward-only
   ResultSet after receiving the schema and first data batch or EOF
4. Advance the Flight batches through ResultSet.next() and decode only the values
   requested by getters. At EOF, close Flight and confirm terminal query success.
   The JDBC query timeout covers both Flight reads and terminal confirmation.
```

A JDBC `executeQuery` call requires `STREAM`. Update paths wait for terminal
success and accept `NONE` without opening Flight.

The query owner publishes state, error, result endpoint and physical drain in
one immutable version. Checking the observed version and registering a waiter
share the same synchronization boundary. A suspended wait owns no Jetty request
thread. Timeout and connection completion detach its observer. State changes
schedule HTTP response work on Jetty. An explicit historical status read can
consult the query journal.

An execution first acquires its PostgreSQL advisory lock, then attempts to
insert its anchor. The successful insert owns the new row and returns its fencing
token. A fresh statement starts the lease clock after any INSERT wait and checks
the durable read window using the same clock sample. A protected window rolls
back the provisional insert. Only an anchor conflict reads the existing owner
under a row lock for the takeover decision.

A live DAG with a verified read-only plan skips the write commit journal during task completion. Query finalization still checks the current execution anchor and evaluates the lease against the PostgreSQL clock in the same SELECT. Write publication and recovery keep their durable commit checks.

PostgreSQL admits a tenant-scoped SQL query by reserving its concurrency slot and creating
the execution anchor in the same transaction. The grant also captures the tenant publication
epoch. A full tenant quota creates no anchor or query journal record.

The Coordinator keeps the anchor while Worker tasks, Shuffle, connectors, reader pins,
and local admission finish cleanup. Final release takes the same per-execution admission
lock and locks the anchor row. A fresh statement then reads the backend clock and any
write-recovery obligation, including an intent that committed while release waited on
the row lock. An unresolved, unquarantined write yields the anchor and keeps the slot
for its successor. Otherwise the exact fenced anchor and its slot retire in one
transaction. A recovered pre-journal grant uses the same retirement operation.

Terminal publication can complete while local operations, required journal
publication or exact Worker drain receipts are still outstanding. The cleanup
owner seals new issuance and waits for progress without polling the scope.
Report publication exit and exact receipts from cancellation responses both
queue immediate work on the bounded cleanup executor. Once all receipts and
dependent cleanup are available, the owner
releases pins, execution ownership, tenant admission, and the local query
lifetime. Failures and rejected dispatch remain eligible for bounded retry.

Remote Shuffle stores the accepted batch inventory in MetaServer. Each write
window covers one exact producer attempt for up to one second and up to 128
batches. Immutable object writes run outside the metadata transaction. Publishing
a complete window consumes the original reservation and appends its contiguous
batches in one conditional update. Replaying an accepted batch must reproduce its
length, row count and checksum. Changed attempts, sequence gaps and expired
reservations cannot advance the inventory.

The inventory records the selected attempt for each producer partition. Replacing
a winner requires a higher attempt number and fencing token. The allocation
version advances with the winner change. Finalization checks the selected version,
all expected producers and the precise manifest of each partition, including
empty outputs. Manifest objects need matching acknowledgements. Readers derive
the ordered manifest from the same frozen batch metadata after a restart. The
encoded inventory is limited to 8 MiB per allocation. An over-budget update
leaves the prior revision visible.

Large outputs also publish contiguous intervals of complete batches. The
manifest writer targets 64 MiB per interval and retains at most 32 intervals,
with remaining batches included in the final interval. Each interval records
its absolute start and exclusive end, bytes, rows, and canonical digest.
Small outputs that fit before the first split or manifest leaf boundary build
only the whole-partition digest. Publication and replay derive the same range
index from the immutable sequence of winning batches.

The gRPC reader can request an exact published interval alongside its resume
cursor. Admission checks that evidence in the same partition lookup, before
it creates a read pin. The server stops at the exclusive end and reports the
original interval totals even when resumed. The Java reader verifies the
absolute sequence, totals, digest, and terminal coordinates against its
independent binding. Whole-partition reads keep their existing terminal and
skip reading the range index.

The Worker task binding carries the selected publication for each source
partition. A range publication contains the absolute first and last sequence
numbers and the evidence for the selected batches. After verifying each batch,
the Worker translates its sequence to the continuous local sequence used by
the JNI input. Native admission calculates the expected batch count from each
selected interval. Durable recovery validates whole source partitions against
the frozen exchange receipt and split reads against their immutable page certificates.

For an aligned live HASH join, the Planner provides the exchange order and
the sides eligible for splitting. INNER can split either or both sides. LEFT
and LEFT SEMI split only the left side, RIGHT only the right side, and FULL
uses whole partitions. The Coordinator evaluates certified intervals from the
finalized receipts. A side must exceed the fixed minimum, the coalescing
target and the configured multiple of its median partition bytes. A candidate
must cut peak input bytes per task by at least 25 percent. It can at most
double the bucket's input bytes and create 32 tasks per original bucket.
Stage-wide extra tasks are capped at the larger of 31 and the original
partition count, with the largest buckets receiving the budget first.

The Coordinator freezes one ordered input layout before allocating this
stage's output and reuses it on retry. Workers get the exact certificate
for each split input and the corresponding whole receipt for any replicated
input. Consumer task IDs stay contiguous, separate from original partition
IDs. Placement uses the selected input bytes and no new database read is
needed to select the layout. Eligible durable jobs apply the same size and cost
bounds before committing the layout for recovery.

In remote Shuffle mode, logical terminal transition uses the original execution
grant to seal admission. The live DAG reports its outcome without deleting
Shuffle. Physical cleanup starts after local operations, report publication and
all issued Worker attempts have drained. The Coordinator uses the cached cleanup
capability for a tracked scope when it is still usable. If registration was
never reached, PostgreSQL records convergence after verifying the absence of a
scope under the same grant, with no Shuffle RPC. An untracked durable scope
requires service acknowledgement. The Shuffle service commits scope removal and
convergence together after object cleanup. Both paths keep the terminal seal
until retirement deletes the execution anchor, fencing delayed registration
even when cleanup has already completed. The cleanup response carries the query,
the exact authenticated owner, the first terminal seal's fencing token as the
revocation generation, and the durable scope convergence time. A replay or
authorized successor receives the original generation and timestamp. The
Coordinator checks the binding before discarding its tracked query state. Cleanup
never aggregates the batch manifest for its control response. The response marks
a durable handoff when an expired uncertain upload still requires prefix sweeps.
Expired producer windows and manifest PUTs retain their exact reservation IDs
after scope removal. Each external manifest node includes an independent write
identity in its hashed contents. A cleanup page that lists the exact node key
can settle that PUT even if the writer exited before acknowledging it. Cleanup
commits all matching reservations in the page before deleting any listed
object. Healthy writes and cleanup without expired reservations keep their
existing database round trips, and observation needs no per-object HEAD.
Once every reservation is settled, the next sweep claim records that all writes
had settled before the object listing began. Completion under that lease retires
the sweep schedule and preserves the allocation identity fence. An absent
manifest key or a producer window with an unknown outcome keeps its prefix
eligible for subsequent sweeps.

The Shuffle service selects an expired cleanup scope under a row lock and carries
its previous lease deadline into the recovery claim. The claim still checks active
read pins and outstanding write reservations under that lock. The initial seal
closes admission for the scope and all allocations and records the terminal
intent in one statement. A later claim of the sealed scope updates only the
cleanup lease and leaves the allocation rows untouched.

A remote reader renews its execution window with two PostgreSQL statements. It
first locks the exact execution anchor and takes its expiry. The grant statement
starts a fresh snapshot after that lock, verifies the active scope and terminal
seal, and applies the captured expiry to the exact pin. Closing a reader deletes
its pin and execution window in one statement, with the pin locked first.
Closure can still retire its execution window after cleanup has already removed
the pin.

The terminal cleanup queue and the proven predecessor drain path drive these
operations. The Coordinator does not scan Shuffle intents during idle health
ticks. A stale original grant cannot consume a successor's intent.

For resultless DML, the submit response may return `RUNNING` after the actual
WRITE task is dispatched, with no Flight endpoint. The client waits on the owner status through the final catalog commit. The 30-second submit timeout
bounds compilation and initial dispatch, not data-file writing or commit.

`Statement.execute()` and `executeQuery()` use the explicit disposition contract.
`PENDING` waits for endpoint publication or terminal completion. `executeQuery()`
requires `STREAM`; update paths accept terminal `NONE` without opening Flight. The
JDBC result set holds the current Flight batch,
while the Arrow allocator bounds the transport receive window. Closing a partial
result closes the Flight call and requests cancellation for its active query
identity. An explicit cancellation revokes result access and discards queued rows,
including a sealed page that no client opened. A normal producer completion keeps
those rows available for Flight. Readers and exported Arrow batches retain their
own resources until they close.

#### 3.3.12 Configuration Reference


> **Configuration status:** The YAML below includes target settings. Only keys in
> the [configuration key reference](../configuration/reference.md) are verified as
> runtime configuration.

```yaml
coordinator:
  scheduler:
    # Output Worker scheduling
    output-worker:
      scheduling-timeout: 5s

    # Task retry
    retry:
      max-retries-external: 3
      max-retries-resource: 1
      retry-backoff-initial: 1s
      retry-backoff-max: 30s
      retry-backoff-multiplier: 2.0

    # Stage scheduling
    stage:
      max-concurrent-stages: 16
      task-submit-timeout: 10s

worker:
  task:
    # Exchange Client
    exchange:
      max-buffer-size: 64MB
      max-concurrent-requests: 8
      request-timeout: 30s
      idle-timeout: 60s

    # Output Buffer
    output:
      max-buffered-bytes: 32MB
      max-buffered-batches: 64
      client-idle-timeout: 5m

    # Shuffle Buffer
    shuffle:
      max-buffer-size: 128MB
      partition-buffer-size: 16MB

  # Arrow Flight
  flight:
    port: 8082
    max-message-size: 16MB
    flow-control-window: 4MB
```

Design rationale: the Coordinator owns control-plane work, including SQL
planning, authorization, admission, scheduling and publication coordination.
Workers own the distributed relational data-plane execution. The Output Worker
uses supported Velox operators and the same resource-management mechanisms,
including spill and memory arbitration. These mechanisms can bound resource
pressure; they do not establish process-loss recovery, independent-host fault
tolerance or production readiness without separate qualification.

## 4. Velox Pipeline Execution Model

The Worker passes every session performance option to Velox explicitly, including
`false` and zero values. Scaled table-scan processing is eligible only when the
native plan contains no join: on an empty join build side, Velox can park scan
drivers waiting for scale-up while the join build waits for those same drivers
to finish. The Worker records `scaled_scan_ineligible` for this plan shape and
runs the join with ordinary scan scheduling. Other requested Velox options remain
in effect. This guard is specific to the pinned Velox execution behavior and
must be reconsidered with a tested upstream fix.

A join stage with any directly scanned table input executes in one task until
every join input has an explicit compatible exchange distribution. This also
applies when another branch of the same join stage already has an exchange:
independent scan split allocation does not co-partition rows by join key and
could silently return incomplete results. A join remains parallel only when
both direct inputs are hash exchanges on the corresponding equijoin keys, or
the build input is broadcast for an inner, left, semi, or anti join. Other
exchange combinations gather to one task, including broadcast right/full
outer joins that would duplicate unmatched build-side rows.
This follows the [Trino partitioned-join contract](https://trino.io/docs/current/optimizer/cost-based-optimizations.html#join-distribution-selection),
which redistributes both inputs by join key, and Calcite's distinct
[hash distribution trait](https://calcite.apache.org/javadocAggregate/org/apache/calcite/rel/RelDistributions.html).
Greedy file-split balancing does not establish either distribution property.

### 4.1 Pipeline Structure

![Task](../../website/static/img/diagrams/generated/query-execution-40-d1899ae8f8.svg)

### 4.2 Pipeline Parallelism Calculation

The number of Drivers (parallelism) for each Pipeline is determined by the following rules:

| Pipeline type | Driver count rule | Note |
|--------------|-------------------|------|
| Source Pipeline (with TableScan) | `min(splits_count, max_drivers_per_task)` | Each Driver processes one or more Splits |
| Exchange Source Pipeline | `min(exchange_source_count, max_drivers_per_task)` | Each Driver pulls one or more upstream Sources |
| Local Exchange Consumer | 1 (FinalAgg) or `hash_partition_count` | Depends on operator semantics |
| Output Pipeline | 1 | A single Driver outputs to the OutputQueue |

Configuration parameters:

| Parameter | Default | Range | Note |
|------|--------|---------|------|
| `coordinator.scheduler.min-drivers-per-task` | 1 | 1-64 | Minimum number of Drivers per Task |
| `coordinator.scheduler.max-drivers-per-task` | 16 | 1-256 | Maximum number of Drivers per Task, usually set to the number of Worker CPU cores |
| `worker.native.thread-pool-size` | number of CPU cores | 1-256 | Velox execution thread pool size, shared by all Tasks |

The Worker resolves its Native logical driver count once before starting the
Velox task. A valid positive `velox.max_drivers` session property selects that
count, including 1; absent, zero or invalid values use the existing
`max(2, granted CPU slots)` default. Invalid values are logged. The task always
uses Velox parallel execution mode, even with one driver per pipeline. Logical
drivers are not physical CPU reservations: pipelines may have different driver
counts and all tasks share the Worker executor. The existing Coordinator CPU
grant/admission contract is unchanged by this setting.

Parallelism calculation pseudocode:
```
// Computed by the Coordinator when building the TaskRequest
int computeDriverCount(Pipeline pipeline, TaskRequest task) {
    if (pipeline.hasTableScan()) {
        return clamp(task.splits.size(), minDrivers, maxDrivers);
    }
    if (pipeline.hasExchangeSource()) {
        return clamp(task.exchangeSources.size(), minDrivers, maxDrivers);
    }
    if (pipeline.isFinalAggregation()) {
        return 1;  // A single Driver does the final aggregation
    }
    return maxDrivers;  // Use the maximum parallelism by default
}
```

Note: Velox internally uses a shared thread pool (`thread-pool-size`) to schedule all Drivers of all Tasks. The Driver count determines the logical parallelism, while the actual physical parallelism is limited by the thread pool size. When the total number of Drivers > the thread pool size, Velox achieves time-division multiplexing via cooperative scheduling (yield).

### 4.2 Operator Types

| Operator type | Description | Example |
|---------|------|------|
| SourceOperator | Data source, produces data | TableScan, Exchange |
| FilterOperator | Filters data | Filter |
| ProjectOperator | Projection/expression computation | Project |
| AggregationOperator | Aggregation | HashAggregation |
| JoinOperator | Join | HashJoin, MergeJoin |
| SortOperator | Sort | OrderBy |
| LimitOperator | Limit row count | Limit, TopN |
| SinkOperator | Data output | Native shuffle callback or result output |

## 5. Dynamic Filtering

For an eligible inner equality join, the Coordinator binds up to four signed
TINYINT, SMALLINT, INTEGER or BIGINT key ordinals of an actual build exchange
to same-width fields on a direct Iceberg or Paimon scan. Each binding retains
the selected snapshot and stable field identity. A small build can use
the existing broadcast exchange when a probe needs at least 32 files or 128 MiB.
Native collects signed ranges while producing the exchange and includes them in
the task's canonical terminal report. The Coordinator retains at most 16
disjoint intervals per key while winning attempts report. If the union exceeds
that limit, it keeps a conservative interval covering every observed key and
expands it for subsequent winners. The final cohort seals one immutable
snapshot. A missing report permits the full probe scan. The Coordinator selects up to four pairs
with disjoint build and probe stages, prioritizing estimated probe bytes and file
count. Each probe uses its own winning build cohort. The pairs share one 200 ms
wait window after initial source scheduling. One build can release its probe
while another is still collecting. The deadline releases scheduling. Each probe
samples the completed build evidence immediately before opening split
enumeration, which lets a build finishing after the deadline still prune that
scan. The wait outcome in the profile records the scheduling decision, and the
enumeration log indicates when it used evidence after a timeout. If the evidence
is still incomplete when enumeration starts, the probe uses its static constraints.
A proven all-NULL cohort still validates the pinned read authority and emits no
probe splits. Proven nonempty ranges join the existing constraints in the same
Iceberg or Paimon scan.

![Scenario: SELECT * FROM orders o JOIN customers c ON o.customer_id = c.id](../../website/static/img/diagrams/generated/query-execution-42-97f613bbd6.svg)

## 6. Write Path Design

### 6.1 Read/Write Separation Architecture

![Read/Write Separation](../../website/static/img/diagrams/generated/query-execution-43-63870d9f9f.svg)

### 6.2 INSERT Flow

```
Phase 1: Worker Native query execution
  1. Parse the INSERT statement
  2. Optimize the SELECT subquery
  3. Generate the Substrait Plan
  4. Dispatch to Workers for execution
  5. Velox executes the SELECT and places RowVectors in the task output queue

Phase 2: Worker staging
  1. Native drain serializes bounded batches to Arrow IPC and calls the Java sink via JNI
  2. Each Worker stages data files and returns a connector commit fragment
  3. A failed or cancelled producer aborts the sink; no fragment is published

Phase 3: Coordinator publication
  1. Collect fragments from the required fenced Worker attempts
  2. Persist the commit intent and invoke finishDistributedWrite() on the connector
  3. Prove/recover an ambiguous catalog outcome before acknowledging success
```

### 6.3 Write Components

The current SQL write contract uses the Worker-side `NativeWriteExecutor` JNI
adapter to create a connector `ConnectorPageSink`, append serialized columnar
batches, and obtain a staged metadata fragment with `finishWithMetadata()`.
The Worker reports that fragment under the canonical task identity. The
Coordinator invokes `ConnectorMetadata.finishDistributedWrite()` to publish
the connector snapshot. This is not a `nativeGetNextBatch()` pull loop and does
not use the legacy `DataWriter` example or a single-shot batch-writer shortcut.

### 6.4 Write Path Responsibility Matrix

| Operation | Execution layer | Language | Note |
|------|--------|------|------|
| Data file write (Parquet/ORC) | Worker | Java | Write to S3/HDFS via the Iceberg/Paimon SDK |
| Snapshot/manifest publication | Coordinator | Java | Connector finalizes fenced Worker fragments; see [distributed-writes.md](./distributed-writes.md) for ambiguous-outcome limits |
| Catalog commit | Coordinator | Java | Persist intent, prove outcome, then acknowledge; not generic exactly-once under concurrent recovery |
| Shuffle serialization | Worker (Native) | C++ | Partition and serialize bounded pages into the Native shuffle queue |
| Shuffle network transfer | Worker (Native) | C++ | Serve ticket-scoped partitions via Native Arrow Flight DoGet |
| Read path data processing | Worker (Native) | C++ | Velox execution engine, vectorized processing |

**Key boundaries**:
- The C++ Native layer does not perform any persistence write operations (both data files and metadata files are written by the Java layer)
- Shuffle partitioning, buffering, and Flight transfer remain in the Native data plane; Java controls task placement and lifecycle
- Transaction commit is coordinated by the Coordinator: Workers are responsible for writing data files, and the Coordinator is responsible for the final atomic commit

### 6.5 DataFile Cleanup Mechanism After Commit Failure

In the write path, Workers write DataFiles in parallel and then the Coordinator performs an atomic Commit. Commit may fail due to conflicts, timeouts, or Coordinator failure, in which case the already-written DataFiles become orphan files.

**Commit failure scenarios**:
1. Iceberg `OptimisticLockException` (concurrent write conflict)
2. Coordinator crashes before Commit
3. Network timeout leaves the Commit status unknown

**Cleanup flow**:

| Phase | Operation | Note |
|------|------|------|
| Phase 1: Write | Each time a Worker writes a DataFile, it registers it in the `pending_files` table | Record the file list |
| Phase 2: Commit | Success → delete `pending_files` records; failure → mark the transaction as FAILED | Atomic commit |
| Phase 3: Synchronous cleanup | The Coordinator immediately attempts to delete orphan files after a Commit failure (best-effort) | Immediate cleanup |
| Phase 4: Fallback cleanup | The `OrphanFileCleanup` scheduled task cleans up remaining orphan files | See §10.1 |

The authoritative definition of the `pending_files` table schema is in §10.1.

Coordinator Commit failure handling pseudocode:

```
try {
    tx.commitTransaction();
    pendingFileStore.deleteByTransaction(transactionId);
} catch (CommitFailedException e) {
    pendingWriteStore.markFailed(transactionId);
    // Synchronously clean up DataFiles (best-effort)
    for (file : pendingFileStore.getFiles(transactionId)) {
        try { fileSystem.delete(file); }
        catch (IOException) { log.warn("Deferred to OrphanFileCleanup"); }
    }
    pendingFileStore.deleteByTransaction(transactionId);
    pendingWriteStore.delete(transactionId);
    throw e;
}
```

## 7. Global Consistency Design

### 7.1 Core Principles

![Single Source of Truth](../../website/static/img/diagrams/generated/query-execution-46-d1859933b0.svg)

| Principle | Description | Implementation |
|------|------|----------|
| Single source of truth | The Java Connector is the sole source of metadata | The Native layer does not cache metadata |
| Snapshot isolation | Queries see a consistent data view | Bind the Snapshot ID at query start |
| Write atomicity | A write either fully succeeds or fully fails | Two-phase commit + cleanup mechanism |
| Write visibility | Immediately visible after commit | Active cache invalidation + broadcast |
| Lock-free concurrency | Reads and writes do not block each other | MVCC + optimistic concurrency control |

### 7.2 Versioned Snapshot Propagation

```
Step 1: Get the snapshot at query start
  VersionedTableSnapshot snapshot = connector.getMetadata(session)
      .getTableSnapshot(tableName);
  queryContext.setTableSnapshot(tableName, snapshot);
  List<Split> splits = splitManager.getSplits(snapshot, predicate);

Step 2: Snapshot info is serialized into the Substrait Plan
  PangrovaReadExtension:
    version_id, version_timestamp_ms, schema_version, arrow_schema
    data_files[], delete_files[], properties{}

Step 3: The Native layer reads based on the snapshot
  // The Native layer does not do any metadata query, it only reads data based on the passed-in SplitInfo
  // The full definition of SplitInfo is in native-execution.md §5.3 (the only authoritative definition)
  // PangrovaDataSource automatically composes the read components based on SplitInfo.connector_info (oneof)
  for (SplitInfo split : plan.getSplits()) {
      // Inside PangrovaDataSource, it selects based on connector_info:
      //   iceberg_info → FormatReader + DeleteFilter chain
      //   paimon_info  → FormatReader + MergeReader
      PangrovaDataSource dataSource = new PangrovaDataSource(split);
      while (dataSource.hasNext()) {
          RecordBatch batch = dataSource.readNext();
          output(batch);
      }
  }
```

### 7.3 Snapshot Isolation Guarantee

![Timeline:](../../website/static/img/diagrams/generated/query-execution-48-8c994b4e0c.svg)

### 7.4 Cache Invalidation Strategy

![Coordinator Cluster](../../website/static/img/diagrams/generated/query-execution-49-3f67d13e65.svg)

## 8. Custom SQL Extensions

### 8.1 Time Travel Queries

Select an exact supported positive snapshot ID using
[Versioning](../sql-reference/versioning.md). SYSTEM_TIME currently takes a
numeric snapshot, not a timestamp.

### 8.2 Table Maintenance Statements

Use the connector-specific [maintenance](../sql-reference/maintenance.md)
and [versioning](../sql-reference/versioning.md) contracts. Do not infer
snapshot mutations, scoped rewrite or rollback support from a design sketch.

An authorized Iceberg JDBC query with an exact table name resolves its branch or
tag on the same metadata observation that supplies the historical read binding.
JDBC discovery and binding reuse the encoded current schema and partition spec.
A historical selection encodes its own schema when it differs from the current
schema. Repeated occurrences of the same qualified reference reuse the resolution within
the statement. The planner checks the catalog deployment and table ownership.
Split enumeration checks the live table and the selected snapshot before
dispatch. Case-insensitive resolution still checks for ambiguous names.

## 9. Statistics Collection

```java
/**
 * Collect statistics from Iceberg metadata
 */
public TableStatistics collectFromIceberg(Table table) {
    // Collect from manifest files: rowCount, sizeInBytes
    // Column statistics: nullCounts, lowerBounds, upperBounds
}

/**
 * Run ANALYZE to collect more detailed statistics
 */
public TableStatistics analyze(Table table, List<String> columns, double sampleRatio) {
    // Sampling scan
    // Collect: distinctCount (HyperLogLog), quantiles (TDigest)
}
```

---

## 10. Data Consistency Enhancements

### 10.1 Write Failure Cleanup (Authoritative Definition)

This section is the authoritative definition of the orphan file cleanup mechanism. §6.5 describes the immediate cleanup flow when a Commit fails; this section defines the fallback scheduled cleanup mechanism.

**pending_writes / pending_files table schema** (authoritative definition):

| Table | Fields | Note |
|----|------|------|
| `pending_writes` | `transaction_id, query_id, worker_id, status, created_at` | Transaction-level record |
| `pending_files` | `transaction_id, file_path, file_size_bytes, worker_id, created_at` | File-level record |

**Write flow (with cleanup guarantees)**:
1. `Begin Transaction` → record into the `pending_writes` table
2. `Write Data Files` → for each file written, record into the `pending_files` table
3. `Commit Transaction` → on success: delete records from both tables; on failure: keep records, wait for cleanup

**OrphanFileCleanup scheduled task**:

```java
/**
 * Orphan file cleaner — scheduled fallback cleanup for residual files that §6.5 synchronous cleanup failed to remove
 */
public class OrphanFileCleanup implements Runnable {

    private final Duration orphanThreshold = Duration.ofHours(1);

    @Override
    public void run() {
        List<PendingWrite> abandoned = pendingWriteStore.findOlderThan(orphanThreshold);
        for (PendingWrite write : abandoned) {
            try {
                List<String> files = pendingFileStore.getFiles(write.getTransactionId());
                for (String file : files) {
                    fileSystem.delete(new Path(file));
                }
                pendingFileStore.delete(write.getTransactionId());
                pendingWriteStore.delete(write.getTransactionId());
            } catch (Exception e) {
                log.error("Failed to cleanup transaction: {}", write.getTransactionId(), e);
            }
        }
    }
}
```

### 10.2 Snapshot Reference Counting

![Snapshot Reference Counting](../../website/static/img/diagrams/generated/query-execution-54-d7cd58cfd3.svg)

### 10.3 Cross-Table Transaction Note

![Cross-Table Transaction](../../website/static/img/diagrams/generated/query-execution-55-b6cc1a7324.svg)

---

## 11. Operations Support

### 11.1 Native Version Management

![Native Version Management](../../website/static/img/diagrams/generated/query-execution-56-a737c0fc81.svg)

```java
/**
 * Native version validation
 */
public class NativeVersionChecker {

    private static final String REQUIRED_DESCRIPTOR_SHA256 = generatedDescriptorSha256();
    private static final String REQUIRED_CAPABILITY_EPOCH = configuredCapabilityEpoch();

    public static void checkVersion() {
        NativeVersion nativeVersion = NativeRuntime.getVersion();

        if (!nativeVersion.getProtocolDescriptorSha256()
                .equals(REQUIRED_DESCRIPTOR_SHA256)) {
            throw new IncompatibleNativeVersionException(
                "Canonical protocol descriptor mismatch");
        }
        if (!nativeVersion.getCapabilityEpoch().equals(REQUIRED_CAPABILITY_EPOCH)
                || !verifyPackagedNativeLibrarySha256(nativeVersion)) {
            throw new IncompatibleNativeVersionException(
                "Native library or capability epoch mismatch");
        }

        log.info("Native library loaded: version={}.{}.{}, commit={}",
            nativeVersion.getMajor(), nativeVersion.getMinor(),
            nativeVersion.getPatch(), nativeVersion.getGitCommit());
    }
}
```

### 11.2 Protocol-Epoch Upgrade

![Protocol-Epoch Upgrade Procedure](../../website/static/img/diagrams/generated/query-execution-58-1a108db81b.svg)

### 11.3 Dynamic Configuration

![Dynamic Configuration](../../website/static/img/diagrams/generated/query-execution-59-71e6a48e9d.svg)

```java
/**
 * Dynamic configuration manager
 */
public class DynamicConfigManager {

    private final CuratorFramework curator;
    private final Map<String, ConfigListener> listeners = new ConcurrentHashMap<>();

    public void start() {
        PathChildrenCache cache = new PathChildrenCache(curator, "/pangrova/config", true);
        cache.getListenable().addListener((client, event) -> {
            String key = ZKPaths.getNodeFromPath(event.getData().getPath());
            String value = new String(event.getData().getData());

            ConfigListener listener = listeners.get(key);
            if (listener != null) {
                listener.onConfigChanged(key, value);
            }
        });
        cache.start();
    }

    public void registerListener(String key, ConfigListener listener) {
        listeners.put(key, listener);
    }

    @FunctionalInterface
    public interface ConfigListener {
        void onConfigChanged(String key, String value);
    }
}
```


---

## 12. Data Lake SQL Syntax Coverage

### 12.1 Syntax Category Overview

![Data Lake SQL Syntax Coverage](../../website/static/img/diagrams/generated/query-execution-61-1f67d114d1.svg)

The table is a syntax overview, not a distributed conformance certificate.
As of 2026-09-27, real Iceberg E2E covers basic DML, static-partition
`INSERT OVERWRITE`, and single-action/UPDATE+INSERT `MERGE` in one Native write
and catalog commit. A `MERGE` combining `DELETE` with another action is rejected
rather than decomposed into non-atomic commits. Arbitrary distributed DML shapes,
multiple matching source rows, and cross-worker failure recovery are not yet
certified; see the [Roadmap](../getting-started/roadmap.md).


### 12.2 DDL Syntax

![--](../../website/static/img/diagrams/generated/query-execution-62-22db13a87e.svg)


### 12.3 DML Syntax

![--](../../website/static/img/diagrams/generated/query-execution-63-845b6dcf70.svg)

### 12.4 Time Travel Queries

The [versioning reference](../sql-reference/versioning.md) documents numeric
snapshot selection, eligible TAG references and append-only CHANGES interval
reads. Timestamp-based time travel is not available through this syntax.

### 12.5 Table Maintenance Syntax

![--](../../website/static/img/diagrams/generated/query-execution-65-4523f0e214.svg)


### 12.6 Snapshot and Branch Management

![--](../../website/static/img/diagrams/generated/query-execution-66-4b14100a59.svg)

### 12.7 System Operation Syntax

![--](../../website/static/img/diagrams/generated/query-execution-67-bd8223a28b.svg)


---

## 13. Table Maintenance SPI Design

### 13.1 Design Goals

![Table Maintenance SPI Design](../../website/static/img/diagrams/generated/query-execution-68-cfe92a0068.svg)


### 13.2 TableMaintenance Interface



The authoritative internal `TableMaintenance` contract belongs to Table;
[streaming.md §2.9](./streaming.md) describes it. The scheduler owns one actual
execution call and passes its deadline/stop check through the Coordinator to
new maintenance actions. A timeout requests interruption without freeing the
slot or inferring physical Worker drain. Shutdown joins the automatic table
visitors before closing their query, connector or HA dependencies. The interface provides:

| Method | Return Type | Description |
|--------|-------------|-------------|
| `compact(tableName, requireActive)` | `CompactionResult` | Merge small files and equality delete files |
| `cleanOrphans(tableName, olderThan, requireActive)` | `OrphanCleanupResult` | Remove files not referenced by any snapshot |
| `expireSnapshots(tableName, olderThan, requireActive)` | `SnapshotExpirationResult` | Expire old snapshots |
| `getMaintenanceStatus(tableName)` | `MaintenanceStatus` | Get explicitly available maintenance metrics and terminal attempt history (synchronous) |
| `runScheduledMaintenance(tableName, requireActive)` | `ScheduledMaintenanceOutcome` | Distinguish compaction completion, other completed operations and a skipped cycle |

Coordinator composition supplies `CoordinatorTableMaintenance` to the Table-owned
`MaintenanceScheduler`; SQL maintenance continues through the existing
`MaintenanceExecutor` and controlled-table policy and lease checks. Connector
maintenance procedures remain format-specific.

### 13.3 Request/Result Data Model

The current scheduler result contract distinguishes procedure completion from a
skipped operation and exposes only independently reported non-negative integral
metrics. These internal result objects are separate from format-specific public
SQL procedure rows.

| Operation | Current SPI request | Result fields |
|---|---|---|
| Compaction | Table name; existing controlled-table policy | `outcome`, optional `filesCompacted`, `filesProduced`, `bytesRewritten` |
| Orphan cleanup | Table name and age; controlled-table policy remains authoritative | `outcome`, optional `filesRemoved`, `bytesReclaimed` |
| Snapshot expiration | Table name and age; format-specific retained history policy | `outcome`, optional `snapshotsExpired` |

Missing metrics are unknown, not zero. A normal procedure result is not
independent proof of exact physical reclamation. SQL RECLUSTER has its own
durable publication and result contract.

### 13.4 Connector Implementation Differences

| Operation | Iceberg | Paimon | Note |
|------|---------|--------|------|
| Compaction | `RewriteDataFiles` (by Partition) | `CompactAction` (by Bucket, LSM Level) | Paimon has a Level concept |
| Orphan Cleanup | `DeleteOrphanFiles` | `OrphanFilesClean` (including Changelog files) | Both need to scan storage vs metadata |
| Snapshot Expire | `ExpireSnapshots` | `ExpireSnapshots` | Similar API |
| Data Rewrite | `RewriteDataFiles` + Sort | Not supported | Paimon relies on LSM auto-sorting |
| Manifest Rewrite | `RewriteManifests` | N/A | Iceberg-specific |

### 13.5 Scheduling and Configuration

The maintenance scheduler's complete priority model, backpressure control, and processTaskQueue() implementation are authoritatively defined in [streaming.md §2.9](./streaming.md).

Core scheduling logic:
1. Periodically scan the `MaintenanceStatus` of all tables (small file count, snapshot count, etc.)
2. Decide whether to trigger a maintenance operation by threshold (file count ≥ `minFilesToCompact`, time since last execution ≥ `interval`)
3. Trigger an additional time-interval-based check after a write completes (`onWriteComplete`)
4. Concurrency control: `Semaphore` rate limiting, `maxConcurrentCompactions` upper bound

The proposed hierarchy is global YAML default followed by a table-level
`TBLPROPERTIES` override. See the [configuration key reference](../configuration/reference.md)
for settings implemented by the typed loader.

Maintenance metrics are exposed via Prometheus: `compaction_tasks_total`, `compaction_duration`, `orphan_files_deleted`, `snapshots_expired`, etc.

---

## 14. Version Compatibility Matrix

Java and Native use one canonical v2 execution descriptor cohort. Both
generators consume the same protocol sources; Workers must advertise the exact
required capability and format. Use a matching build and explicit rollout
qualification. There is no v1/v3 fallback or automatic mixed-version guarantee.
See [JNI Runtime](jni-runtime.md) for the actual contract.

## 15. Dynamic Filter Degradation Strategy

### 15.1 Degradation Architecture

![Dynamic Filter Degradation Strategy](../../website/static/img/diagrams/generated/query-execution-70-99c955ebdb.svg)

### 15.2 Degradation Implementation

```java
/**
 * Dynamic Filter degradation controller
 */
public class DynamicFilterDegradationController {

    private final DynamicFilterConfig config;

    /**
     * Evaluate whether degradation is needed
     */
    public DegradationDecision evaluate(DynamicFilterBuildContext ctx) {
        // 1. Check build timeout
        if (ctx.getBuildDuration().compareTo(config.getBuildTimeout()) > 0) {
            return DegradationDecision.skip("Build timeout exceeded");
        }

        // 2. Check data volume
        if (ctx.getDistinctValues() > config.getMaxDistinctValues()) {
            // Degrade to BloomFilter
            return DegradationDecision.useBloomFilter(
                ctx.getDistinctValues(),
                config.getBloomFilterFpp());
        }

        // 3. Check serialized size
        if (ctx.getEstimatedSize() > config.getMaxFilterSize()) {
            // Degrade to Min/Max Range
            return DegradationDecision.useMinMaxRange(
                ctx.getMinValue(),
                ctx.getMaxValue());
        }

        return DegradationDecision.proceed();
    }

    /**
     * Probe side wait strategy
     */
    public WaitDecision shouldWaitForFilter(ProbeContext ctx) {
        Duration elapsed = ctx.getWaitDuration();

        if (elapsed.compareTo(config.getProbeWaitTimeout()) > 0) {
            // Timed out, stop waiting
            metrics.recordDynamicFilterTimeout();
            return WaitDecision.proceedWithoutFilter();
        }

        // Continue waiting
        return WaitDecision.waitMore(config.getProbeWaitInterval());
    }
}
```

### 15.3 Configuration Parameters

```yaml
# Dynamic Filter degradation configuration
dynamic-filter:
  enabled: true

  # Build phase
  build:
    timeout: 30s                          # Build timeout
    max-distinct-values: 1000000          # Max number of distinct values
    max-filter-size: 10MB                 # Max filter size

  # Propagation phase
  propagation:
    timeout: 10s                          # Propagation timeout

  # Probe side
  probe:
    wait-timeout: 10s                     # Wait-for-DF timeout
    wait-interval: 100ms                  # Wait check interval

  # Degradation strategy
  degradation:
    bloom-filter-fpp: 0.01                # BloomFilter false positive rate
    use-min-max-fallback: true            # Whether to degrade to Min/Max
```

---



## 16. Shuffle feedback and adaptive execution

The Coordinator uses the external Shuffle commit receipt directly. The receipt
proves the exact producer set for one allocation and plan epoch. Live dispatch
can assign contiguous source ranges to fewer consumers for eligible stages.
Each source partition, including an empty one, must appear in the receipt.
The stage retains the receipt used by its physical input bindings.

For a live equality join over independent scans, the fragmenter can establish
hash exchanges on both inputs. It uses the bound source statistics to identify
parallel work and respects the session's requested parallelism. For one stage
dispatch, partition grants share the measured cluster capacity. Each grant
uses the selected Worker's current available memory and requires its original
process identity. Ordered equality keys must have matching hash types. The same proof applies to the physical
input bindings used during dispatch.

Live dispatch can freeze a shared range mapping for a partition-local compute
stage with two committed external hash inputs. The join's equality keys must
match both exchange keys in order, with the same hash key types and original
partition count. Each consumer reads the same contiguous range from both
allocations. The Coordinator budgets the sum of both inputs' bytes per original
partition and respects the protocol limit on partitions per input.

The range mapping keeps source partition IDs separate from consumer attempt
IDs. Each input binding carries its own allocation epoch, publication proofs,
and read access. A live retry uses the frozen mapping for that stage. Durable
replay uses the original persisted partition allocation.

Qualification of skewed remote Shuffle under mixed load requires measured
partition splits, deployed resource limits, and evidence of physical release.

---



### Native runtime ownership

The application installs one immutable scalar resolution policy before
registering built-in functions. Each query holds a registry snapshot with
the selected factories and policy. The SDK supplies entries and physical
signature matching. Pangrova supplies the generated overload order and
special-form type rules. Registration and maintenance use the same policy.
An attempt to replace the installed policy fails before query execution.

Worker shutdown stops new borrowers and drains task owners before changing
the Velox memory manager. Live application pools, retained internal leaves,
an attached cache or outstanding allocator bytes prevent replacement.
The previous allocator and arbitration listener remain bound until drain.
A subsequent startup may change capacity and the listener.

## 17. Observability Integration

This section defines the metrics and tracing integration points for the query execution layer. For the full observability design, see [observability.md](./observability.md).

### 17.1 Metrics

The following metrics from [14 §3](./observability.md) are emitted by query execution components:

| Metric | Type | Source Component | Description |
|--------|------|-----------------|-------------|
| `pangrova.query.submitted_total` | counter | QueryCoordinator | Total queries submitted |
| `pangrova.query.completed_total` | counter | QueryCoordinator | Total queries completed (label: status) |
| `pangrova.query.latency_ms` | histogram | QueryCoordinator | End-to-end query latency |
| `pangrova.stage.task_count` | gauge | DownstreamStageScheduler | Active tasks per stage |
| `pangrova.task.execution_time_ms` | histogram | TaskExecutor | Per-task execution time |
| `pangrova.shuffle.bytes_transferred` | counter | ShuffleManager | Shuffle data volume |
| `pangrova.dynamic_filter.rows_filtered` | counter | DynamicFilterService | Rows eliminated by dynamic filters |

**Native performance interpretation.** The legacy Native task
`rows_read` and `bytes_read` fields sum operator input across pipelines;
they describe cumulative operator work, not physical file or object reads.
Likewise, the legacy task peak-memory field is the largest operator peak,
not a simultaneous task footprint, and Velox root-pool peak reservation is
not process RSS. Report these separately from actual scan input, object
request/returned/HTTP-body bytes, retries, operator CPU and blocked time,
allocation and copy counters, spill, shuffle payload, wire traffic, and
Worker process RSS. A benchmark must identify which boundary each measured
counter covers, including any absent counters; do not infer provider I/O
from estimated flat vector bytes or physical traffic from accepted shuffle
payload. The existing wire interpretation is unchanged.

### 17.2 Tracing Spans

Query execution emits the following spans (see [14 §4](./observability.md) for span schema):

![query.execute                              (Coordinator, SERVER)](../../website/static/img/diagrams/generated/query-execution-77-55ebfa4691.svg)

### 17.3 Log Events

- Query lifecycle transitions: QUEUED → PLANNING → SCHEDULING → RUNNING → FINISHED/FAILED (INFO)
- Committed Shuffle totals, range coalescing and certified skew splits (INFO)
- Dynamic filter generation and application events (DEBUG)
- Write path commit/abort events (INFO)

See [14 §7](./observability.md) for structured logging format.

During the PLANNING phase, `MetadataService.resolveTable()` performs security checks (authentication, RBAC, RLS filter injection, column masking). See [security.md §3.2](./security.md) for the security integration point.

---



## 18. External Shuffle Service (OPT-010)

This section introduces an optional External Shuffle Service (ESS) that decouples shuffle data lifecycle from Worker processes. ESS runs as a separate long-lived process on each node, enabling shuffle data to survive Worker crashes and dynamic scale-down events.

For the embedded shuffle architecture (current default), see §3.3.9 (Shuffle Buffer) and [native-execution.md §11](./native-execution.md) (Shuffle Partitioner). ESS is an alternative backend selected via configuration.

### 18.1 Architecture

![Node](../../website/static/img/diagrams/generated/query-execution-78-0f286c8a72.svg)

### 18.2 Shuffle Service API

At registration, the service checks the entire canonical protocol identity
before allocating a shuffle. A mismatch, including a different runtime
descriptor digest, returns `INVALID_ARGUMENT` with a protocol mismatch
diagnostic. Redeploy matching Coordinator, Worker and Shuffle artifacts
before resuming the job. Verifying the checksum of each artifact alone
cannot establish that the processes use the same protocol.

For each task grant and each write window, the service checks for a stored
adaptive layout while locking the live execution owner. When one exists it
also validates the original task intent and deadline. For an ordinary read
under the same owner, the published partition lookup checks the cleanup
fence while the query scope remains locked. Recovery still requires the
original allocation and read grant.

```protobuf
service ShuffleService {
    rpc WritePartition(WritePartitionRequest) returns (WritePartitionResponse);
    rpc ReadPartition(ReadPartitionRequest) returns (stream DataChunk);
    rpc RemoveStage(RemoveStageRequest) returns (RemoveStageResponse);
    rpc GetStatus(GetStatusRequest) returns (ShuffleServiceStatus);
}

message WritePartitionRequest {
    string query_id = 1;
    int32 stage_id = 2;
    int32 partition_id = 3;
    int32 attempt_id = 4;       // for speculative execution dedup
    bytes data = 5;             // Arrow IPC serialized batch
    bool is_last = 6;           // marks end of partition
}

message ReadPartitionRequest {
    string query_id = 1;
    int32 stage_id = 2;
    int32 partition_id = 3;
}
```

### 18.3 Tiered Storage

```pseudocode
class ShuffleStore:
    memoryTier: OffHeapMemoryPool    // fast path, bounded (e.g., 16GB)
    ssdTier: DirectIOFileStore       // overflow, larger (e.g., 500GB)
    config:
        memoryThreshold = 0.8        // spill to SSD when memory > 80%

    function writePartition(req):
        key = (req.query_id, req.stage_id, req.partition_id, req.attempt_id)
        if memoryTier.usage < memoryThreshold:
            memoryTier.append(key, req.data)
        else:
            ssdTier.append(key, req.data)

    function readPartition(req):
        key = (req.query_id, req.stage_id, req.partition_id)
        if memoryTier.contains(key):
            return memoryTier.read(key)
        return ssdTier.read(key)

    function removeStage(queryId, stageId):
        memoryTier.removePrefix((queryId, stageId))
        ssdTier.removePrefix((queryId, stageId))
```

### 18.4 Pluggable Shuffle Backend (design sketch)

The pseudocode below is a proposed backend abstraction, not the production
shuffle writer. The current Worker executes the canonical producer Exchange
through the Native callback, serializes to `SerializedShuffleQueue`, and serves
partitions over Native Flight. The queue currently makes an independent byte
copy at admission; it is count-bounded, not yet byte-accounted against the
task memory grant.

```pseudocode
interface ShuffleWriter:
    function write(partitionId: int, batch: ArrowBatch)
    function flush()

class EmbeddedShuffleWriter implements ShuffleWriter:
    // Proposed embedded backend; not the production implementation
    function write(partitionId, batch):
        taskMemoryPool.allocate(batch.size)
        shuffleBuffer[partitionId].append(batch)

class ExternalShuffleWriter implements ShuffleWriter:
    // Delegates to External Shuffle Service via gRPC
    function write(partitionId, batch):
        client.writePartition(WritePartitionRequest(queryId, stageId, partitionId, batch))

function createShuffleWriter(config):
    if config.shuffleService.enabled:
        return ExternalShuffleWriter(config.shuffleService.endpoint)
    return EmbeddedShuffleWriter()
```

### 18.5 Trade-offs

| Aspect | Embedded (Current) | External (ESS) |
|--------|-------------------|-----------------|
| Performance | Current Native path copies serialized bytes once at queue admission; throughput is not yet benchmarked | Additional transport and service overhead; no measured per-batch claim yet |
| Reliability | In-memory queue is lost on Worker crash; recovery requires recomputation or a durable backend | A durable external service can survive Worker crash if its production commit/restore contract is proven |
| Scalability | Shuffle competes with compute for memory; cannot scale independently | Independent memory pool; can scale shuffle storage without adding Workers |
| Complexity | Simple — single process | Medium — separate process lifecycle, deployment, monitoring |
| Auto-scaling | Dangerous — scale-down loses shuffle | Safe — shuffle data persists on node even after Worker termination |
| Resource isolation | Shared Task Memory Pool | Dedicated off-heap memory + SSD; no contention with compute |

### 18.6 Migration Path

| Step | Phase | Description |
|------|-------|-------------|
| 1 | Pluggable Interface | Proposed refactor to shuffle reader/writer interfaces and an `EmbeddedShuffleWriter`. |
| 2 | Shuffle Service Process | Proposed standalone `ShuffleService` with gRPC and tiered storage. |
| 3 | Worker Integration | Proposed `ExternalShuffleWriter`/`ExternalShuffleReader`; the shown config flag is not implemented. |
| 4 | Coordinator Awareness | Coordinator tracks shuffle locations via Shuffle Service (not Worker heartbeat). Enables shuffle-aware scheduling and speculative execution dedup. |

> **Target cross-reference:** The proposed stage-retry and external-shuffle designs
> use an attempt identifier in the proposed `WritePartitionRequest` for deduplication. The current
> native shuffle partitioner is described in [native execution](./native-execution.md).

### Table qualification and metadata lookup ownership

`SessionTableNames` binds a query's default catalog/schema to Metadata's
`QualifiedTableNames`; neither performs authorization. `ConnectorTableLookup`
uses the caller's already scoped Connector session and preserves unknown-table
and `IF EXISTS` behavior. The trusted identity, tenant, snapshot selectors, and
query authority continue to be bound by `SessionContextConverter`; call sites
invoke it directly. These helpers do not own transactions or close borrowed
Catalog/Connector resources.

`TableProcedureCall` owns CALL table-literal interpretation shared by
admission and execution. Clustering, Index DDL, Branch DDL, and Server streaming
assembly no longer depend on the former query-statement TableResolver (retired) class.
Metadata's helpers currently ship in the existing `pangrova-metadata-catalog` artifact;
its full API/Core/Provider split remains pending. Query session adaptation still
lives in Coordinator until the session contract closure is extracted.

### Compiled relation ownership

PostgreSQL read admission loads the table registration and current catalog
deployment in one statement before opening the connector. A registered table
with a removed deployment fails admission. The Coordinator also verifies the
local catalog and rechecks the table owner after resolving the handle and
binding the snapshot.

Iceberg checks the live format identity against the metadata already opened
for snapshot binding. The connector checks that identity before choosing the
snapshot. Split planning verifies the selected source against the current
catalog table as a separate boundary.

Foreground authorization observes current subject roles and grants once per
protected compilation. Row filters and column masks share the verified table
identity in that scope. The next compilation reads current policy. Durable
execution verifies publication authority in its own transaction.

The query journal recovery contract carries the query identifier, tenant and
admitted principal. In-memory and PostgreSQL recovery use the same Query
session payload at the persistence boundary.

Calcite reuses generated metadata handlers across queries with the same planning features. Each relational node resolves its statistics estimator and cost model through its own planner context. Query authorizations, catalog handles, and column lineage stay in the query scope.

Planner Core owns `analysis.AuthorizedRelation` and
`substrait.CompiledScanSchemas`. Query's authenticated compilation pipeline
produces the relation, and Generation/Feature/AI consumers depend on that
Planner product rather than a Query runtime value class. Policy snapshots in
the product are compilation observations: runtime submission/publication must
still check current permissions and ownership. Structural schema extraction
alone does not authorize a read.

`planner.api.fragment.SerializedPlanFragment` owns serialized bytes plus typed
retrieval/AI plan intents. It exposes no Calcite, protocol SDK, central SPI or
Core types; inputs and returned bytes retain their defensive-copy semantics.
`AuthorizedRelation` remains in Core because its graph, scan descriptors and
policy evidence still have implementation dependencies. `StagePlanAccess`
continues to expose live compiler capabilities and is not yet a pure execution
contract. Moving those remaining types into API without extracting their
closure would violate the module boundary.

### Privilege statement execution

GRANT/REVOKE use the Parser API AST and the Server-owned `PrivilegeStatementTasks`.
`StatementClassifier` categorizes them as DDL; `PermissionChecker` requires an
identity and configured access control, while the persistence operation rechecks
current delegation authority under the shared authorization mutation gate.
`SecurityAdministrationBootstrap` selects the PostgreSQL repository. NOOP/bypass
and security-disabled configurations register explicit rejection, not an unsecured
implementation. Query UUIDs identify durable privilege mutation receipts.
See [security semantics and verification limits](security.md#sql-privilege-administration).

## Bounded sensor-time ASOF matching

Use an explicit ASOF join to align a reference event with at most one
observation from the same episode and any additional declared partition keys.
The input time columns are signed BIGINT nanoseconds, not timestamps converted
by the engine. Correct sensor clocks upstream and keep the correction version
and original clock values in the source data.

```sql
SELECT r.frame_id, r.event_ns, o.observation_id, o.event_ns AS observation_ns
FROM lake.training.frames r
LEFT ASOF JOIN lake.training.observations o
MATCH_CONDITION (r.event_ns >= o.event_ns)
ON r.episode_id = o.episode_id
TOLERANCE_NS 20000000
TIE_BREAK BY (o.sequence, o.observation_id);
```

- The default matches the nearest observation **at or before** the reference
  time. Add `MODE NEAREST` after the tie-break clause to permit future
  observations. The tolerance includes both endpoints; equal distances prefer
  the earlier time. Equal observation times use the lowest sequence, then the
  lowest observation ID. Repeated complete observation identities are rejected.
- Each equality in `ON` must use a direct BIGINT column from each input.
  The time, sequence and ID columns are distinct direct BIGINT fields.
  A NULL partition or time does not match; `LEFT ASOF` retains the reference
  row with a NULL observation, while `ASOF` drops it. Neither form creates a
  global row ordering. Expression subqueries and correlated inputs are not
  supported by this version.
- For independently partitionable read inputs, Pangrova moves both streams
  through complete hash exchanges on the ordered `ON` keys. All rows of one
  matching group go to exactly one compute owner; observations are not
  broadcast and ordinary adaptive hash-join splitting is not used. When
  parallel placement is disabled or cannot be proved, a single compute owner
  receives both original inputs.
- The default V1 compute owner rejects input above 65,536 rows or 64 MiB
  of charged input and identity storage. An explicit V2
  `RESOURCE_BUDGET (rows, bytes)` requires the original admitted memory and
  spill grant and a complete externally published Shuffle before public
  output. Dispatch requires a Worker that advertises the Native relation;
  there is no ordinary-join fallback.
- The V2 time-bucket candidate adds `TIME_BUCKET_NS width` after the resource
  budget, for example `RESOURCE_BUDGET (100000, 100663296) TIME_BUCKET_NS 100000000`.
  The width must be at least two nanoseconds, no larger than half the signed
  BIGINT maximum, and strictly larger than the tolerance. A compatible
  distributed HASH plan and a spare equality-key slot are required; otherwise
  the explicit request fails closed. Each reference is routed to exactly one
  home bucket. Each observation is scanned once and expanded through the
  existing Native series into only the home and necessary adjacent buckets
  (at most three); the original matching operation still chooses the one
  winning observation, and the internal bucket is not a result field.
  The actual expanded input, including halo rows, is subject to the original
  task resource grant. The complete immutable producer publications and
  untouched-bucket recovery contract are unchanged.
- Time buckets are opt-in, not a change to ordinary V1 or V2 semantics. The
  Java/serialized-plan tests and independent signed-boundary interval oracle
  are not a substitute for the two-Worker packaged Native qualification.
  Do not claim production skew throughput or general time-window splitting
  until that same-revision qualification has passed.
