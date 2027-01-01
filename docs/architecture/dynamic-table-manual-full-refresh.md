---
title: "Dynamic Table Refresh"
description: "Dynamic Table SQL and scheduling behavior on the shared materialization kernel"
---

# Dynamic Table refresh

## SQL declarations on MetaServer

A dedicated QUERY Coordinator can declare a Dynamic Table or Materialized
View over a single managed Iceberg table. The defining query can project
unaliased columns or all columns from one fully qualified source. The
Coordinator checks the selected snapshot, field IDs and current access.
Filtered or masked inputs and expressions that require additional planning
are rejected.

```sql
CREATE DYNAMIC TABLE lake.sales.order_projection
    AS SELECT id FROM lake.sales.orders;
SHOW DYNAMIC TABLES;
ALTER DYNAMIC TABLE lake.sales.order_projection SUSPEND;
DESCRIBE DYNAMIC TABLE lake.sales.order_projection;
ALTER DYNAMIC TABLE lake.sales.order_projection RESUME;
DROP DYNAMIC TABLE lake.sales.order_projection;
```

The source authority must grant purpose bit 256 for materialization
definitions. Creating a definition also requires the selected protected
object route and a separately enrolled definition provider. The object
holds the SQL, principal and groups, source identities and refresh settings.
MetaServer records its exact version and digest. The tenant, catalog
incarnation, schema and object name identify a single directory entry.
The entry binds an incarnation, the original definer and source table UUIDs.
Concurrent requests cannot reserve the same name as an existing table or
materialization. Dropping and recreating a name starts a new incarnation.

The definer can inspect an accepted declaration with current access.
`CREATING` and `SUSPENDED` are possible before the first refresh. Neither
has a readable generation, and resuming returns to `CREATING`. The SQL
acknowledgement confirms admission only. This MetaServer entry point does
not yet execute native refreshes, replacements, cascading drops, dependency
reports or refresh and garbage collection history. These operations return
a capability error. The following sections describe the separate kernel
execution and publication requirements.

## Implemented execution path {#production-path}

The execution path is implemented, but independent Native and distributed
qualification remains open. Exact retained-source execution currently requires
the constrained original FULL path: one Iceberg source, no base generation,
and matching requester and definer. Qualified single-source ordinary FULL targets
on a provider with an ordinary hold observer record their original physical
selection and first SDK acquisition before execution, receive the ordinary
source-hold drain receipt in the original positive retirement transaction, and
are physically released only after that receipt and a positive provider release
observation. Other ordinary held source-pin rows without complete evidence
remain retained; an unavailable release proof is not a physical-cleanup receipt.

![Dynamic table refresh: trigger, plan, execute, publish, and record with explicit attempt state](../../website/static/img/diagrams/refresh-flow.svg)

![CREATE / ALTER ... REFRESH](../../website/static/img/diagrams/generated/dynamic-table-manual-full-refresh-01-da09093c6a.svg)

Kernel operations publish a physical generation through the authority.
Queries can consume only a published head. Metadata commands can inspect a
pending definition without granting access to unpublished data.
Direct SQL access to the internal namespace is rejected during authorization;
`SHOW SCHEMAS` omits the internal schema, and `SHOW TABLES` / `DESCRIBE` on the
internal schema or a generation fail closed.

The kernel executes its own CTAS and incremental append as trusted internal
work. Trust is a typed coordinator-session fact, never a client property: the
session converter strips the reserved property before it sets it, and only the
kernel's execution engine marks the session. Trusted work may name a physical
generation, but still passes tenant membership and every non-reserved access
check; client SQL that names an internal generation is rejected. Statements
dispatched as a parsed AST (DML and CTAS) are rewritten against the durable
publication head by `DynamicTableAstRewriter`, the same substitution the SQL
text path applies, and the plan carries the physical-to-logical mapping so
authorization checks the logical object and write bookkeeping never records a
generation as a client write source.

## SQL surface

```sql
CREATE DYNAMIC TABLE iceberg.sales.orders_rollup
TARGET_LAG = 'PT5M' REFRESH_MODE = SNAPSHOT AS
SELECT product_category, SUM(amount) AS total_amount
FROM iceberg.sales.orders
GROUP BY product_category;

-- Manual refresh: omit TARGET_LAG entirely.
CREATE DYNAMIC TABLE iceberg.sales.orders_rollup_live
AS SELECT * FROM iceberg.sales.orders;

ALTER DYNAMIC TABLE iceberg.sales.orders_rollup REFRESH;
ALTER DYNAMIC TABLE iceberg.sales.orders_rollup SUSPEND;
ALTER DYNAMIC TABLE iceberg.sales.orders_rollup RESUME;
ALTER DYNAMIC TABLE iceberg.sales.orders_rollup SET TARGET_LAG = 'PT15M';
ALTER DYNAMIC TABLE iceberg.sales.orders_rollup REDEFINE AS SELECT ...;

SHOW DYNAMIC TABLES;
DESCRIBE DYNAMIC TABLE iceberg.sales.orders_rollup;

DROP DYNAMIC TABLE iceberg.sales.orders_rollup CASCADE;
```

- Omitting `TARGET_LAG` is the manual-refresh form: it creates a `DISABLED`
  schedule and refresh happens only through `ALTER ... REFRESH`. An explicit
  `TARGET_LAG = 'PT0S'` is rejected because a zero lag is ambiguous between
  "always fresh" and "never scheduled".
- A positive target lag creates an `ACTIVE` durable schedule. The
  leader-elected coordinator claims due schedules with a fenced lease. The
  first deadline is measured from the creation request; after a scheduled
  refresh is settled successfully, the next deadline uses its durable
  publication time, not its callback completion time. Manual refreshes update
  the published generation, not this schedule cadence. Failed scheduled
  refreshes use bounded backoff and suspend after repeated failures.
- `REFRESH_MODE = SNAPSHOT` selects full recomputation.
- `REFRESH_MODE = AUTO` persists incremental mode. It never degrades to full
  behind the user's back: creation or refresh fails closed unless a registered
  incremental strategy applies to the definition. Append-only, partition
  replacement, affected-key, and snapshot CDC are registered. Partition
  replacement requires a partition-aligned definition and a connector-proven
  change set. For manual and scheduled MetaServer refreshes, affected-key and snapshot CDC
  require a single managed Iceberg grouping aggregate, required identifier
  fields and retained native membership at both endpoints.
- `REFRESH_MODE = CDC` selects snapshot CDC even if the strategy is omitted
  or set to `AUTO`. A conflicting explicit strategy is rejected. The initial
  generation is a full aggregate. Later refreshes must prove the exact key set.
- For scheduled tables, `SUSPEND` pauses scheduling and rejects explicit refreshes
  until `RESUME`. It does not remove the published head: both existing and new
  direct SQL readers use the same committed generation with their own reader
  pins. `RESUME` restores refresh eligibility without replacing the definition
  or generation.
- `DROP` is restrictive while a live materialization depends on the object.
  `CASCADE` drops transitive dependents first, deepest dependent first, and is
  refused without `CASCADE` when dependents exist.

## Refresh guarantees

A full refresh can publish an empty generation from an Iceberg table that has
never had a data snapshot. The Coordinator pins the connector's empty-state
identity and checks it in both the candidate schema plan and the protected
INSERT. A first commit or table replacement that changes either selection
rejects the refresh. Once the selected read is bound, later appends cannot
enter that generation. The Worker commits an empty candidate with a real
manifest, and subsequent rows become visible only after another refresh.
An empty identity cannot serve as an incremental snapshot boundary.

For a scheduled full refresh, MetaServer must also find the accepted occurrence
and its live maintenance lease in the same view. The declaration must name one
physical input. Its tenant, catalog incarnation, schema, table, UUID and
authorization revision must still match. A missing read or failed lookup
cannot establish an empty source. The Worker receives the zero-split writer
only with the independently verified first-declaration proof and the original
scheduled request. After publication, `SHOW MATERIALIZATION REFRESH HISTORY`
records the scheduled execution. The superseded generation enters
`SHOW MATERIALIZATION GC HISTORY` with decision `DEFER` and state `PENDING`
while retention and reader clearance remain outstanding.

- The definition revision, its captured session defaults, and the definer
  identity are immutable; a later refresh re-plans the stored definition under
  the same authority. The candidate schema and Native INSERT use those same
  defaults. An unqualified source resolves in the definition schema, not the
  caller's current schema when they issue `ALTER ... REFRESH`.
- An attempt belongs to one query execution. A retry with the same command
  identity reconciles the reserved attempt instead of launching native work
  again, and a settled attempt returns its original commit evidence.
- A failed or cancelled build never advances the published head. The candidate
  generation is retained because a timed-out native writer may still commit;
  only a fenced, task-drained collector may remove it.
- Publication requires a committed Iceberg snapshot. The CAS compares tenant,
  fully qualified name, incarnation, and revision, so a stale attempt cannot
  overwrite a newer head.
- Query reader pins are leased through the query lifecycle. Refresh-attempt
  base-generation pins protect the original base until explicit release; their
  expiry is not physical drain evidence. Both GC discovery and locked collection
  check that distinction.
- Ambiguous execution retains its already acquired original source holds and
  base reader. Existing synchronous pre-dispatch and confirmed successful
  execution release paths are unchanged. Qualified ordinary FULL target holds
  on an observing provider (`evidence_contract = 1`) persist their selected
  physical identity, first positive acquisition and original execution drain
  receipt before the automatic sweeper observes their release; the sweeper
  records the positive release observation and never infers release from age,
  expiry or a logical terminal state. Legacy or unobserved ordinary source-pin
  rows lack complete acquisition and drain membership and remain retained
  until exact recovery authority is qualified. No historical receipt is inferred.
- A materialization definition never rewrites recursively through another
  published materialization; dependency revisions form an acyclic graph
  enforced at write time.

## Operational notes

Scheduled refreshes run on the bounded refresh executor. Each one enters
ordinary query admission under its stored definer and tenant, obtains a
journaled execution grant and advances to planning before CTAS dispatch.
For PostgreSQL-backed refreshes, publication records the live leader and
execution owner before waiting for the generation rows. Just before commit
it locks both authority rows, checks their deadlines against database time
and compares the original holder, epoch, owner, incarnation and fencing token.
A takeover or expiry rolls back the generation, event and head changes
together. Renewal by the same owner can proceed during the earlier wait.

The scheduler waits for publication before settling the lease. A tenant
mismatch, rejected admission or failed write cannot acknowledge a refresh.

`SHOW` and `DESCRIBE` report the published revision, refresh strategy, schedule
state, target lag, and published generation. The maintenance tick is
leader-gated. Scheduled refreshes claim independent due schedules in a bounded pool
(four concurrent callbacks by default, including queued admissions), independently
of the control-plane executor that processes attempt reconciliation, source-pin
sweeping, and GC in that order. A new callback rechecks the elected epoch before
its claim and before refresh admission. If leadership ends after claiming but
before entry, the existing lease remains for ordinary expiry and replay; no
refresh outcome is invented. Shutdown seals admission and joins entered callbacks.
A due claim returns the persisted schedule row from its versioned update,
including database timestamp precision. The ordinary
sweeper has no eligible holds without positive original authority; the original retained-read release lifecycle
remains distinct and exact. Recovery resumes from the published head rather
than treating a process timeout as a release receipt.
A refresh callback can complete after its schedule lease expires or is revoked.
The scheduler distinguishes that callback outcome from durable schedule
settlement and reports a lost claim without recording success, backoff or
deferral for the stale lease. Reclaiming the same due window reuses its command
identity and reconciles any already-published generation.
The reconciliation scan visits at most 64 active attempt IDs per maintenance tick,
including live or otherwise ineligible rows, before reading exact commit evidence
for eligible attempts. V291 persists an immutable-ID sweep cursor and upper bound;
a failure on one attempt cannot indefinitely prevent later attempts from being
visited. A restarted Coordinator resumes the acknowledged cursor, and an incomplete
page can be reobserved. The cursor is scheduling state only: existing execution
fences, exact publication evidence, recovery probes and original physical drain
obligations remain authoritative. Attempts without evidence remain eligible for
reconciliation under the existing recovery conditions; an expired execution lease
does not discard evidence already recorded by a writer.

### Distributed recovery scheduler

The `MaterializationRecoveryScheduler` wraps the `MaterializationReconciler` with
a recovery-pass entry point and cross-node Worker failure detection. It is
designed for leader-coordinator invocation; role wiring remains separate. It provides:

- **Reconciliation pass**: uses one authoritative repository observation to recover
  attempts left unsettled by crashes or lost acknowledgements.
- **Cross-node failure detection**: identifies BUILDING attempts whose execution
  anchor is no longer live (Worker crashed mid-refresh) and surfaces them for
  reconciliation rather than waiting for the grace period.
- **Quarantine recovery**: live-anchor quarantined attempts are eligible after the
  configured grace period; dead-anchor attempts are eligible immediately.

The scheduler reports outcomes through `DistributedRecoveryReport`, which combines
the standard reconciliation counters (examined, adopted, superseded, abandoned,
quarantined, failed) with dead-worker detection counts. Recovery never re-runs the
data plane: an attempt with exact evidence is published under a fresh fence; an
attempt proven uncommitted is abandoned; ambiguous outcomes remain quarantined for
the next pass.

Validation that needs a real catalog and native workers runs through the
Docker-based end-to-end suite in CI; unit and JDBC integration tests cover the
kernel state machine, repository, dependency graph, migrations, and planner
rewrite in isolation.


## Refresh strategy provider lifecycle

Query-serving Coordinators install the Dynamic Table, Materialized View and
Continuous Query handlers before opening the HTTP listener. A declaration
does not start the refresh scheduler or load a strategy. A kernel executing
native refreshes must discover `org.pangrova.materialization.api.refresh.RefreshStrategyFactory`
services. A provider JAR lists one public factory per algorithm in
`META-INF/services/org.pangrova.materialization.api.refresh.RefreshStrategyFactory`.
Each factory supplies its API version, persisted `RefreshKind` and a thread-safe, resource-free strategy.
A registry validates versions and unique kinds before constructing strategies, checks each product against
the declared kind and strategy ID, and shares it across its SQL handlers. FULL is required to create
the initial generation. The bundled provider also implements APPEND_ONLY, PARTITION_REPLACE,
AFFECTED_KEY and snapshot CDC. Keyed strategies require exact retained Iceberg snapshots.
The MetaServer SQL path binds these through the managed Iceberg authority.

A pinned incremental strategy must be installed and supported by the planned definition. For automatic
incremental refresh the kernel tries partition replacement before append-only, independently of provider
discovery order. Proof validation still runs against the selected generation and actual source interval.
Only the kernel owns pins, attempt state and publication.

Both Iceberg and Paimon require the live independent physical hold for each
endpoint of an incremental plan. Paimon append verification also requires a
forward interval with every snapshot available under the same schema id. Its
v2 plan digest binds the physical table UUID and location, the exact source and
shape, and the interval. Existing completed v1 receipts remain as recorded,
but an unfinished v1 interval must be replanned rather than re-verified
without the physical identity evidence.

Iceberg v4 change-set plans bind the physical table UUID and location, exact
snapshot interval, observed schema and policy shape, strategy mode, and typed
partition membership in a length-framed digest. Verification re-derives the
complete membership from the source SDK, including the continued existence of
both endpoints even for an empty change interval. Existing completed v2 and v3
receipts are retained; unfinished legacy plans must be replanned because they
lack physical identity evidence. Identity DECIMAL partitions retain exact SQL
precision, including values wider than BIGINT.
The Iceberg affected-key and snapshot CDC proofs compare exact versioned
physical snapshot tokens, independent retained pins, required unique top-level
identifier fields, a bounded primitive Parquet schema and position deletes
with complete physical row counts. It
compares both retained logical states, including old and new grouping keys
for a changed identifier, and excludes physical-only compaction from the
change set. Its canonical evidence binds the source, tenant, shape, exact
endpoints and typed grouping values. Missing history, duplicate identifiers,
equality deletes and exceeded proof bounds are rejected. Existing numeric
snapshot tokens remain unchanged; they cannot authorize this proof.

When an affected-key or snapshot CDC strategy is admitted, the refresh attempt
passes its planned aggregate column mapping to the catalog's connector. The
proof uses directly exposed **source** grouping columns, not projection aliases.
A missing or different grouping, mismatched retained endpoint, or unsupported
per-source capability stops planning before SQL execution. Both strategies are
registered for single-source Iceberg grouping aggregates with declared required
identifier fields. The managed path obtains the source UUID, catalog incarnation,
head revision and membership from MetaServer for the requesting definer.

All change-set verification now receives the two actual retained endpoint
values from the attempt, not only a serialized plan. The connector checks
both owner-scoped SDK tags before and after re-evaluating the interval. Losing either
hold makes verification fail even if the underlying snapshot still exists.
Exact Iceberg selected-snapshot observation and retained-read reconstruction
use the same physical token for all strategies; verification dispatches typed
membership through one connector method, not a second affected-key contract. Existing ordinary numeric selectors are not promoted
to exact physical freshness evidence.

Local SDK tests compare the complete row multiset from a fresh pinned target
with base plus interval append (Iceberg and Paimon), and with an Iceberg
partition replacement assembled from the proven affected partition membership.
They preserve duplicates, removed partitions and unchanged partitions. These
proofs back the registered AFFECTED_KEY and snapshot CDC strategies through the
ordinary protected INSERT and Native CTAS route.
The publication status query now reads its exact canonical source vector and
checks its stored hash in the same PostgreSQL snapshot as the visible head.
An explicit authenticated definer-only observation reuses the same
definition compiler and connector-selected complete current table/version,
verifies the original exact endpoint is still available, and rechecks
catalog deployment, schema, policy and published head. Paimon uses the
existing connector physical source digest (table UUID, location and actual
snapshot JSON) rather than a numeric snapshot ID as freshness evidence.
The Paimon connector also reopens an exact retained read through its existing
selected-snapshot SDK path. Owner tags are looked up by their exact name,
not by enumerating the table's tags. Exact reads validate the embedded
snapshot identity and absence of finite tag retention before and after
selection, and reject expired snapshot metadata or changed schema. Independent
owners of the same snapshot retain independent holds. The V203/V205 durable
retention/release cohort and Native execution qualification remain Iceberg-only;
a Paimon connector read receipt alone does not enable them.

Listings never enumerate source metadata. Unknown evidence, expired history,
and historical selectors remain UNKNOWN; publication time alone is not a
source freshness measurement.


The candidate now carries distinct typed affected-key membership in the
shared change-set SPI; partition membership cannot stand in for grouping
keys. The connector re-derives membership under both endpoint pins. An
isolated, unregistered strategy verifies the exact proof and definition
policy, maps stable typed fields onto directly exposed grouping outputs,
copies unaffected groups and recomputes affected groups from the complete
target snapshot. Membership and SQL size are bounded; absent keys copy the
base rather than re-running a full refresh.

A local integration oracle independently reads the retained Iceberg target
through the existing split and page source, executes the generated SQL in
PostgreSQL, and compares each result with a fresh aggregate. It covers
group moves, other unchanged contributors to the moved-to group, nullable
keys, quoted text, older selected targets and physical compaction. The same comparison is exercised through the public SQL Native CTAS path and
durable materialization publication.
Native scan classification now distinguishes append intervals from target
snapshots. The private INSERT-input evidence uses the actual protected
TableModify input, including target coercions, not a separately reparsed
SELECT. It reopens the exact connector-held source and base selection,
binds their source identities and catalog deployment to the existing
retained-read fence value, and checks the serialized actual INSERT input.
The no-change copy scans only the base; the target proof is still retained.
The existing read-only query fence intentionally cannot be attached to an
internal materialization execution. The isolated qualification does not
remove that gate or dispatch writes. A durable internal attempt permit,
base publication identity, and commit/recovery evidence are required
before enabling the Native route. V199 adds the private durable admission
receipt, single-assignment on the original attempt, after an exact retained
INSERT input and an actual preissued empty Iceberg candidate are observed.
It binds the approved read plan and canonical physical scope, strategy and
membership digest, original execution owner, output deployment and identity,
and exact authorization and output allocation digests. Admission requires
the existing live source hold and, for affected-key, base-generation reader
hold. A matching journal write and its original committed capture retain
this identity after redo retirement. An affected-key attempt may reference
only an earlier admitted published generation whose actual SDK snapshot and
physical identity agree; existing unqualified generations require a new
full refresh. Equal receipt replay observes history, not renewed authority.

The local PostgreSQL and Iceberg SDK fixture exercises the private receipt,
ordinary SDK commit, genuine manifest evidence, and derived base selection.
The internal exact FULL cohort passes the original kernel-held SDK token
through the ordinary protected INSERT compiler. The scheduler persists the V199
receipt after real SDK allocation and before publishing the write context;
replaying a receipt grants no second dispatch. A distinct live stage scope
carries exact source/deployment evidence and the original execution owner and
control epoch, without changing the public read-only session fence. Split
planning uses the retained identity and does not use index or latest fallback.
The private local control-plane test covers this path, including the original
owner in a real canonical task request. It does not run a Native Worker.
The same internal admission now qualifies the affected-key control-plane
cohort. It accepts only the original requesting definer with
actual retained target, before and previously published physical-base SDK holds.
Both the initial selected read plan and the original durable admission verify
the typed membership and exact physical reads. Non-empty membership scans
only the selected target and base; empty membership scans only the selected
base while the before/target proof is still independently verified. The local
fixture exercises real protected INSERT compilation, SDK allocation, original
V199 admission before scheduler write-context publication, canonical task
owner, and historical replay rejection. Later source and base commits remain
outside the selected physical read scope. This control-plane admission feeds the qualified Native CTAS route for the
public strategy.
The durable retained-read lifecycle supports two exact member sets.
The single-source Iceberg FULL shape reserves only the original TARGET,
including its canonical planner relation key; it has no base and does not
acquire a duplicate ordinary source tag. The affected-key shape reserves
exactly TARGET, BEFORE and BASE_PHYSICAL. The original target and before
values must match the attempt and base-generation source vectors, and the
physical base must match the original admitted publication and commit evidence.
Each member's SDK hold owner is immutable. ACQUIRING is recorded before SDK
I/O; only the exact non-expiring retained snapshot and selected physical
identity can confirm HELD. Uncertain acquisitions are not synthesized from
later observations. When present, the existing protected base reader and
generation row serialize collection. The ordinary automatic source-pin sweeper
cannot release these role-owned inputs. Qualified ordinary target holds use
their own V309/V355 evidence lifecycle: reservation records the original
selected physical identity, acquisition records the first positive SDK
observation, original execution retirement writes the drain receipt, and the
sweeper releases and records a positive provider observation only after that
receipt exists.

The existing V199 admission enrolls the complete original held set and live
Coordinator work reservation before the first actual task issuance. The FULL
scope matches the exact original planner relation key and selected connector
identity bytes. V204 retains the canonical task identity and seal, first
positive compact exit receipt per issued task, and exact fenced terminal
event. Only the existing anchor retirement transaction can produce the drain
receipt after all original tasks, Coordinator work and any required remote
exchange revocation converge. Even a no-task execution needs its original
permit and positive terminal retirement. Unresolved pre-admission holds and
old retirements are not retrospectively enrolled.

V205 releases only the original positively held members after this exact
drain and settled attempt. The certified local JDBC catalog route removes only
the original SDK hold, using its immutable physical identity and exact CAS;
a lost acknowledgement is re-observed for the same durable intent. All member
receipts are required to finish. Only a shape with an original base releases
its corresponding protected generation reader. V225 preserves existing
three-role records, including unresolved ones, without backfilling receipts.
The original FULL path is selected for a replay-safe, single ordinary
Iceberg projection/filter with a current positive snapshot, configured FULL
Dynamic Table (including Continuous Query), no upstream materialization, and
the connector's explicitly supported original release authority. The first
cohort is the official JDBC Iceberg catalog with local HadoopFileIO; Hadoop
catalog and other storage cohorts keep their existing ordinary route.
The planner uses the internal exact-token path for original retained FULL and
for incremental Iceberg grouping aggregates (affected-key and snapshot CDC);
Materialized View plans remain ordinary numeric plans. A retained FULL attempt requires the original
requesting definer; a scheduled execution carries the same registered query
authority. The V203/V205 TARGET record, admission and release remain the sole
retained owner evidence. Independent Native scheduled-refresh, read and release
qualification remains a merge gate, not a completed production/cloud claim.
V226 extends the same retained lifecycle to an internal exact single-source
Iceberg identity-partition replacement. Its original TARGET and BEFORE
snapshots must remain held while the connector proves the complete changed
partition membership, and BASE_PHYSICAL must identify the actual earlier
admitted publication. The protected definition is recompiled against the
original target and current original-definer authorization; the registered
strategy must produce the same canonical SQL and plan digest. Unqualified
row filters or masks reject this cohort. The admission records the verified
connector interval plan/proof and its strategy version independently of
affected-key membership. The MetaServer dual-scan task requires nonempty
membership and exact target and base snapshot scans. An empty change set is
rejected before acquiring interval holds. Acquired holds for all three roles
require positive drain and release. Ordinary immutable
snapshot fences cannot be substituted with an append-range reading the same
upper snapshot. Cloud execution requires separate qualification.
Row filters or column masks remain excluded until affected keys can be proven
under the same policy transformations. Affected-key and CDC are registered for
qualified exact single-source Iceberg grouping aggregates; other sources fail
closed before execution. The private retained interval for a keyed kind carries
the exact typed grouping-key membership (ordered field identities and canonical
tuples) next to its SDK interval commitment. Append-only and partition
replacement records keep their original bytes, and a keyed interval whose
membership is absent, unsorted, non-canonical, bound to other endpoints or
relabelled under the other grouped kind is rejected by Meta. The private
interval planner derives the grouping field selection from the original
grouped definition. Grouped definition validation now runs through the real
SQL planner and derives the output schema from the original query. Meta's
retained original endpoint observation supplies the exact grouped membership
at preparation time, and the connector independently re-proves it over the two
held endpoints; a connector that cannot prove that membership is refused at
the interval planner.

For manual and scheduled refreshes, the Coordinator verifies the signed field IDs, names
and types against the source. It verifies output names, order and types against
the physical base generation using that generation's own field IDs. A
different source UUID, changed grouping membership, changed read policy, row
filter or masked column prevents the refresh from using the archived rows.
The statement freezes the base complement and the grouped target predicate
together with the interval evidence before reserving the new physical table.
The Worker independently rechecks the exact endpoint membership and both
predicates. The seed and publication carry the same interval commitment under
the original query owner. The new head becomes visible only after MetaServer
accepts the publication. The existing head stays visible on refusal.

This path requires a single direct source, no SQL `WHERE` filter and distinct
before and target snapshots. Both physical inputs need verified file rosters.
When the connector proves an empty key set, the Worker still verifies both
scans. The base predicate retains every group and the target predicate selects
none. Publication advances the source endpoint without changing result rows.
Missing evidence, identical snapshots and omitted affected keys are rejected.

A scheduled refresh binds the original occurrence to the definer, declaration
incarnation, definition revision, object epoch, active generation and ACL
revision. The scheduled issuer signs the interval preparation once. The seed,
Worker read and publication must reference that preparation and the exact
retained endpoints. MetaServer checks the active maintenance holder and the
occurrence lease again at commit. This grant cannot issue foreground SQL or
refresh a different declaration.

For a scheduled full refresh over an upstream materialization, the same
occurrence signs one dependency write. It names the downstream definition and
the exact logical input at the original publication cut. MetaServer verifies
the direct dependency, upstream incarnation, access and reader pin before
authorizing the private output. The Worker reads that pinned generation, even
if its underlying source has been updated separately. An ordinary foreground
reader cannot supply this grant.


V228 extends the original retained execution to single-source Iceberg
`APPEND_ONLY`. Source TARGET
and BEFORE are both actual held SDK identities; the BASE_PHYSICAL member is
the previous published output snapshot. The protected definition must still
be a replay-safe projection/filter of that exact source, checked by the
registered append strategy during admission. The admitted read scope is
exactly one typed append interval `(before, target]` and one complete physical
base snapshot. A plan that eliminates either logical scan is outside this
first qualified cohort; no base-only refresh is inferred. Its bounded
canonical V2 transcript distinguishes the two member types and includes both
endpoint identities. Existing FULL,
affected-key and partition-replacement snapshot-only transcripts remain V1.
Ordinary Dataset snapshot fences and client SQL sessions are unchanged.
Split enumeration re-observes both original provider holds and the verified
append proof, checks the exact catalog deployment and compiled selection, and
uses the official Iceberg incremental append scan's added entry membership.
Data sequence is not an admission timestamp; a newly added file may preserve
an older data sequence and must not silently disappear. Missing intervening
history, changed definition/policy/schema, mismatched physical identity or
unqualified scope rejects the refresh rather than binding a later snapshot.
The same original three-member enrollment, positive execution drain and SDK
release receipts are required before releasing the base reader.

For an explicit incremental refresh, first publish the FULL base. Use
`ALTER DYNAMIC TABLE catalog_name.schema_name.table_name SET REFRESH_MODE = INCREMENTAL INCREMENTAL_STRATEGY = APPEND_ONLY`
or select `PARTITION_REPLACE` for an eligible identity partition. After the
source advances, run `ALTER DYNAMIC TABLE catalog_name.schema_name.table_name REFRESH`.
The schema check and the protected INSERT resolve the quoted logical base
in the UNION ALL branches under the admitted publication. The planner keeps
the logical identity for authorization and the physical generation for the
scan. It preserves duplicate rows, aliases and set-level ordering and limits.
The local packaged SQL checks cover a single Worker with PostgreSQL and
Iceberg. Multi-Worker and cloud deployments require separate qualification.

The elected Coordinator's existing materialization maintenance loop also
processes original V204-positive retained-read releases. Each generation GC
pass removes at most 1,024 expired query-lease rows, separately from physical
generation collection; refresh-attempt reader pins are never removed by this
expiry sweep. The existing generation collector visits at most 16 ordered
metadata pages (at most 1,024 potential collection rows per page), subject to
the configured collection count. A durable cursor advances even through protected
rows or ordinary failed drops; it revisits them next sweep. Every physical drop
still uses the original retention, reference, ledger and collection checks.

For a committed Iceberg output, collection requires the original commit capture
and its matching plan admission. The original tenant must have an active
`MANAGED` creation record for the physical table that predates or coincides
with the commit. Linked and observed tables remain outside automatic
collection. The live catalog deployment, table UUID,
root, schema and current snapshot must match the admitted output. The only
Iceberg reference must be the `main` branch at that snapshot. A tag or another
branch protects the table even when it names the same snapshot as `main`.

A missing table, changed head or protected reference leaves the generation
uncollected and records a failed attempt. The connector refreshes metadata
after checking retained manifests and rejects a concurrent metadata change.
The catalog purge uses the table name and cannot atomically compare metadata
at deletion time. Keep external writers and reference updates out of the
reserved materialization namespace during collection.

A failed or abandoned candidate that never reached plan admission follows a
separate path. Its original write capability and managed creation record must
identify the same reserved table, creator, tenant, deployment and attempt
window. Any execution history, missing registration, changed version or prior
Iceberg metadata prevents automatic cleanup. Connectors with a retained output
hold still require their own exact selection and release evidence.

The maintenance log distinguishes visited rows from eligible generations. It shares the
existing per-tick capacity with ordinary source-pin reclamation (alternating
the extra slot for an odd capacity). The retained member cursor is bounded
and advances past a failed member, wrapping on a later tick. Pending pages
are scheduling hints only: every role still commits its exact original V205
intent under the database's readiness checks, obtains the connector's actual
exact-operation receipt and confirms the same intent. A temporarily
unavailable source does not prevent later independently ready members from
being examined, and the physical base reader stays protected until every
original member is positively confirmed. Lost acknowledgements and peer
maintenance workers replay the same durable intent; neither elapsed time,
a missing query, nor a logical failure is evidence of release. The existing
local official SDK release capability remains the limiting provider scope;
no public Native route or physical data deletion is introduced.

A failure before protected plan admission does not automatically mean that a
retained allocation never issued work. V230 records a new original allocation
protocol only while the exclusive execution anchor owns an actual live
Coordinator statement and has no prior dispatch, redo or publication
evidence. Existing task and write fences continue to require the original
admitted plan once those roles exist. Plan admission takes that same exclusive
owner lock before the attempt, so competing exact plan receipts do not
upgrade a shared lock while holding the attempt. A positively held allocation can then
obtain an allocation-only terminal and retirement receipt through the same
actual fenced failure/cancellation and joined process exit paths, with zero
tasks, no admitted plan, and no unresolved publication. The original admitted
scope remains a mandatory foreign-key relationship; an allocation-only
receipt is tied instead to its original TARGET and the same typed terminal.
A lost acquisition receipt remains ACQUIRING, never silently promoted to HELD,
even when the statement exits. Old unmarked allocations are likewise not
retroactively classified. Positive allocation retirement allows the existing
V205 role release intents and the exact connector receipts to run; it neither
authorizes another dispatch nor physically deletes source data.

The provider can also re-observe an original exact Iceberg snapshot token
before a durable retained-role reservation is made. Both official catalog
observations must agree on the immutable snapshot, physical owner and exact
selected schema. A later append does not replace that snapshot; expired
history, schema changes or another physical table under the same logical name
reject the observation. This operation is read-only and does not acquire a
tag or grant execution. The original role reservation, positive SDK hold and
held-endpoint re-observation are still mandatory before any qualified
dispatch. Other connectors explicitly reject the operation until their own
exact historical observation is implemented and verified.

The kernel's original retention selection also distinguishes ordinary
attempt-owned source pins from an explicitly qualified single-source
Iceberg FULL role allocation. The latter reserves no ordinary source-pin
rows, marks the actual reserved attempt BUILDING, observes the original
exact token and reserves one TARGET role before acquiring its SDK tag.
Only the complete matching acquired connector receipt enters the existing
execution request. Ordinary pin cleanup must never unpin this role.
A failure before execution leaves the exact retained allocation to the
positive execution-drain and release protocol; an ambiguous data-plane
failure continues to quarantine the candidate. Even a positive zero-task
allocation receipt does not authorize deleting a physical candidate.
The exact original role may be released while the candidate remains
quarantined only when the original immutable allocation-only drain proves
that all original roles were positively held and the protected plan was
never admitted. The original quarantined candidate generation and write
capability must still match. This is source retention settlement, not
candidate settlement: admitted or uncertain executions remain held and a
quarantined candidate is not eligible for collection. The public runtime
does not select this private qualified allocation until actual Native
execution qualification is complete.
