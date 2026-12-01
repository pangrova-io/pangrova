---
title: "Dynamic Table Refresh"
description: "Dynamic Table SQL and scheduling behavior on the shared materialization kernel"
---

# Dynamic Table refresh

This document describes the implemented Dynamic Table refresh behavior. The
shared kernel, object model, publication protocol, dependency graph, and query
rewrite are documented in
[Query optimization §2](query-optimization.md#2-materialized-view); this page
only restates the Dynamic Table-specific SQL and scheduling surface.

## Production path

![Dynamic table refresh: trigger, plan, execute, publish, and record with explicit attempt state](../../website/static/img/diagrams/refresh-flow.svg)

![CREATE / ALTER ... REFRESH](../../website/static/img/diagrams/generated/dynamic-table-manual-full-refresh-01-da09093c6a.svg)

Every statement goes through the kernel; no DDL or refresh path writes a
physical generation directly, and no coordinator process holds the published
state in memory. Queries and `SHOW` / `DESCRIBE` read only the published head.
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
  leader-elected coordinator claims due schedules with a fenced lease and
  targets freshness from the last successful publication, with bounded
  backoff and suspension after repeated failures.
- `REFRESH_MODE = SNAPSHOT` selects full recomputation.
- `REFRESH_MODE = AUTO` persists incremental mode. It never degrades to full
  behind the user's back: creation or refresh fails closed unless a registered
  incremental strategy applies to the definition. Append-only and partition
  replacement are registered; partition replacement requires a partition-aligned
  definition and a connector-proven change set. Affected-key and CDC strategies
  are not registered and are rejected rather than approximated.
- `REFRESH_MODE = CDC`, `WAREHOUSE`, and `WITH` properties are rejected.
- For scheduled tables, `SUSPEND` pauses scheduling and rejects explicit refreshes
  until `RESUME`. It does not remove the published head: both existing and new
  direct SQL readers use the same committed generation with their own reader
  pins. `RESUME` restores refresh eligibility without replacing the definition
  or generation.
- `DROP` is restrictive while a live materialization depends on the object.
  `CASCADE` drops transitive dependents first, deepest dependent first, and is
  refused without `CASCADE` when dependents exist.

## Refresh guarantees

- The definition revision, its captured session defaults, and the definer
  identity are immutable; a later refresh re-plans the stored definition under
  the same authority.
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
  execution release paths are unchanged. The ordinary source-pin recovery rows
  lack complete original physical acquisition and execution-drain membership;
  the automatic sweeper therefore retains them regardless of age or logical
  terminal state. This intentionally over-retains unresolved crash leftovers
  until exact recovery authority is qualified. No historical receipt is inferred.
- A materialization definition never rewrites recursively through another
  published materialization; dependency revisions form an acyclic graph
  enforced at write time.

## Operational notes

`SHOW` and `DESCRIBE` report the published revision, refresh strategy, schedule
state, target lag, and published generation. The maintenance tick is
leader-gated and runs schedule claims, attempt reconciliation, source-pin
sweeping, and GC in that order. The ordinary sweeper has no eligible holds
without positive original authority; the private retained-release lifecycle
remains distinct and exact. Recovery resumes from the published head rather
than treating a process timeout as a release receipt.
The reconciliation scan reads each attempt together with its persisted commit
evidence. Attempts without evidence remain eligible for reconciliation; an
expired execution lease does not discard evidence already recorded by a writer.

Validation that needs a real catalog and native workers runs through the
Docker-based end-to-end suite in CI; unit and JDBC integration tests cover the
kernel state machine, repository, dependency graph, migrations, and planner
rewrite in isolation.


## Refresh strategy provider lifecycle

The Coordinator installs materialization SQL handlers through `MaterializationDdlRegistrar`.
Query-serving Coordinators bind the shared execution authority before assembling the
statement dispatcher. They install Dynamic Table, Materialized View, and Continuous
Query handlers before opening the HTTP listener. Scheduled refresh, recovery, and
garbage collection start after coordination starts and remain scoped to the control leader.

During registration its class loader discovers `org.pangrova.materialization.api.refresh.RefreshStrategyFactory`
services. A provider JAR lists one public factory per algorithm in
`META-INF/services/org.pangrova.materialization.api.refresh.RefreshStrategyFactory`.
Each factory supplies its API version, persisted `RefreshKind` and a thread-safe, resource-free strategy.
A registry validates versions and unique kinds before constructing strategies, checks each product against
the declared kind and strategy ID, and shares it across its SQL handlers. FULL is required to create
the initial generation. The bundled provider also implements APPEND_ONLY and PARTITION_REPLACE.
AFFECTED_KEY and CDC have persisted kind identifiers but no registered strategy.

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
A private Iceberg affected-key proof now demonstrates a narrower endpoint
comparison: exact versioned physical snapshot tokens, independent retained
pins, required unique top-level identifier fields, a bounded primitive
Parquet schema and position deletes with complete physical row counts. It
compares both retained logical states, including old and new grouping keys
for a changed identifier, and excludes physical-only compaction from the
change set. Its canonical evidence binds the source, tenant, shape, exact
endpoints and typed grouping values. Missing history, duplicate identifiers,
equality deletes and exceeded proof bounds are rejected. Existing numeric
snapshot tokens remain unchanged; they cannot authorize this proof.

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
They preserve duplicates, removed partitions and unchanged partitions. The
private proofs do not qualify Native dispatch or add another public strategy.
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
keys, quoted text, older selected targets and physical compaction. It
does not qualify Native execution or durable materialization publication.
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
The same internal admission now qualifies an unregistered affected-key
control-plane cohort. It accepts only the original requesting definer with
actual retained target, before and previously published physical-base SDK holds.
Both the initial selected read plan and the original durable admission verify
the typed membership and exact physical reads. Non-empty membership scans
only the selected target and base; empty membership scans only the selected
base while the before/target proof is still independently verified. The local
fixture exercises real protected INSERT compilation, SDK allocation, original
V199 admission before scheduler write-context publication, canonical task
owner, and historical replay rejection. Later source and base commits remain
outside the selected physical read scope. This is control-plane evidence,
not Native query execution or a public strategy activation.
The private durable retained-read cohort reserves exactly three typed roles
(TARGET, BEFORE, BASE_PHYSICAL) before physical acquisition. The original
target and before values must match their attempt and base-generation source
vectors, and the physical base must match the original admitted publication
and commit evidence. Each role has its own SDK hold owner, distinct from
legacy attempt-scoped tags. ACQUIRING is recorded before SDK I/O; only an
exact non-expiring retained snapshot and matching selected physical identity
can confirm HELD. An uncertain acquisition is retried with the same owner;
a confirmed hold is re-observed, not synthesized. The base generation row lock
and its existing non-expiring reader pin protect collection even by an older
Coordinator; new collectors also check the unresolved role before physical
drop. Legacy source sweeps cannot name these independent role tags.
The public planner and production CTAS selector remain unchanged. This
private cohort does not dispatch, authorize a new commit, or release any hold.
A new affected-key admission with all three exact held roles and the original
live Coordinator work reservation now enrolls a private execution drain ledger
before the first task can be issued. It retains the original canonical task
identity and seal, the first positive compact exit receipt per issued task,
and the exact fenced terminal event. Only the existing actual anchor retirement
transaction may produce the drain receipt, after the local joined Coordinator
or recovered predecessor drain, all original issued tasks, and any required
remote exchange revocation converge. An enrolled no-task execution still needs
its original permit and positive terminal retirement; a pending remote cleanup
intent blocks it even without a remote scope. Old-version retirements produce
no receipt and no historical missing evidence is backfilled. The durable read
holds and non-expiring base reader remain protected after execution drain.
Local control-plane tests verify actual SDK holds, PostgreSQL journals and
retirement, and the no-allocation remote cleanup protocol. Real Native
execution, allocated remote exchange drain, restart and publication remain
unqualified. A separate recoverable and positively verified release protocol
must consume this evidence before the role tags or base reader can be released.
Row filters or column masks remain excluded until affected keys can be proven
under the same policy transformations. Affected-key and CDC remain unregistered.
