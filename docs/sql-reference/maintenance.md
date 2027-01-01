---
title: "Maintenance"
description: "COMPACT, OPTIMIZE, VACUUM, ANALYZE, clustering, and stored procedures"
---

# Maintenance

Maintenance syntax and catalog procedures have different execution paths.

## Current Execution Status

| Surface | Default behavior |
|---|---|
| `COMPACT` / `OPTIMIZE` / `VACUUM` | Routed through `ControlledTableMaintenance`: ACTIVE LINKED/MANAGED records only, policy-checked, under a distributed lease. Connector-specific physical cleanup is not production-qualified. |
| Automatic scan | Maintenance leader only; scans ACTIVE LINKED/MANAGED records, runs due policy operations, records `AUTOMATIC` history |
| `ANALYZE` | Collects connector statistics for ACTIVE LINKED/MANAGED tables and persists them against the stable table ID and observed version |
| Catalog-qualified `CALL` | Enforces ownership and table authorization. Mutation procedures also require maintenance policy, identity and a distributed lease. |
| Clustering / `RECLUSTER` | Bounded Iceberg v2 rewrite through the controlled maintenance path |

**A successful standalone maintenance response does not prove complete physical cleanup.**
Admission rejects unsupported or unauthorized operations before connector execution.
The current Iceberg orphan-cleanup path can report procedure success after an
individual file deletion failed; counts describe the observed outcome, not a
complete exact-version deletion receipt. Do not qualify physical reclamation for
production until exact ownership, reachability and drain are independently proven.
OBSERVED tables are rejected before the connector is touched, LINKED
tables run only operations enabled by their policy, and OBSERVED/LINKED tables
cannot be written or dropped through Pangrova. Procedure availability and
semantics depend on the connector, authenticated context, and storage configuration.

## Automatic Maintenance

The maintenance leader runs a periodic scan over **controlled tables only**. The
scan asks the table control registry for ACTIVE LINKED/MANAGED records and
includes a table only when its policy enables at least one operation. OBSERVED
tables have no control record, so they are never scanned and never maintained.

For each due table the leader runs every policy-authorized operation that is due,
in this order:

1. `COMPACT` — compaction / small-file rewrite
2. `EXPIRE_SNAPSHOTS` — retention window from the policy
3. `REMOVE_ORPHAN_FILES` — orphan cutoff from the policy

Due-ness is measured from the last terminal run (success, failure, or skip) for
that operation, so a failed destructive operation is not retried on every scan.
MANAGED tables inherit the ownership defaults (all three operations); LINKED
tables run only what ADOPT explicitly authorized. Those defaults describe the
implementation, not safe physical-reclamation qualification. Review the
maintenance policy before deployment; the current orphan-cleanup path is not a
production-qualified exact-version collector.

Write-triggered maintenance resolves the table in the maintenance service's
own tenant. A write notification supplies a table name and grants no access to
the writer's tenant. The scheduler excludes tables registered to another tenant
before opening the connector, including during periodic scans. A tenant user
can request maintenance explicitly with the required privileges and deployment.
If the table is absent in the service scope, the scheduler skips
the operation before acquiring a lease or creating a run. Lookup failures remain
errors, and manual statements still report missing tables.

Automatic runs use the same `ControlledTableMaintenance` path as a manual
statement: distributed lease keyed by `table_id`, identity fence, double version
observation for LINKED tables, and a durable `table_control_maintenance_run`
entry. That entry carries `mode = AUTOMATIC` and actor `system:maintenance`.
When an external writer is detected between observations the run is recorded as
`SKIPPED` and re-evaluated on the next cycle; other failures propagate to the
scheduler and are logged without being masked as success.

Maintenance requires matching physical identity evidence before and after the
connector operation. A same-name replacement quarantines the old control record
even if its reported version is unchanged. Rejection before the connector runs
is `SKIPPED`; a failed identity check after execution begins is `FAILED`.
These control-plane statuses do not independently prove physical file release.

`expire_snapshots` arguments are format-specific. Iceberg receives the retain
count plus a time horizon computed from `snapshot_retention`; Paimon receives the
retain window it validates. A format with no defined argument mapping fails
instead of sending one connector's semantics to another.

For a single cleanup call with a minimum age, the Coordinator uses the longer
of that age and the table policy. A count-only snapshot procedure cannot
enforce a requested time horizon and rejects that call before starting a run.
Periodic Paimon snapshot expiration continues to use its retain-count window.

Snapshot expiration uses the original table maintenance run and lease throughout
SDK planning. Before a retention mutation the Coordinator rechecks the active
table identity, the operation grant and its retention limits. A new lease holder,
a revoked grant or a change to those limits invalidates the pending operation.
Dry-run estimates and expired snapshot counts do not certify deletion of an
object version. Physical reclamation requires separate storage evidence.

Controlled Iceberg expiration checks the admitted version and rechecks the
original maintenance lease just before the SDK metadata commit. Orphan cleanup
checks the original metadata and lease again before each file removal.
Paimon checks the admitted version and lease before entering each SDK cleanup
operation. A loss during a running SDK operation leaves its outcome uncertain.
Metadata expiration and file counts alone do not prove exact storage-version
reclamation.

The scan starts when maintenance leadership is acquired and stops when
leadership is lost. A coordinator that is not the maintenance leader never runs
automatic maintenance.


## Table Maintenance

Iceberg compaction validates its rewrite against the snapshot used for planning.
A concurrent delete that affects a file selected for rewrite invalidates the attempt.
This does not establish all delete-file modes or distributed rewrite
qualification; see the connector's feature boundaries.

### COMPACT TABLE

Runs compaction through the connector after ownership, policy, identity, and
version checks. For LINKED tables the version is observed twice; an external
writer that commits in between aborts the run.

For qualified Worker compaction of a MANAGED table, the Coordinator records
the selected source version before dispatch if the periodic observer has
not yet seen the latest write. It reopens the same physical table and
checks the version again. A concurrent revision change stops admission.
Each planning, dispatch and publication checkpoint verifies ownership and
the current caller's table authority together. Resuming a run rechecks the
caller against the original admission. The original execution deadline still
applies across all pages. For a retained Iceberg table, each checkpoint
opens the current accepted metadata once to verify the physical identity.
The next checkpoint resolves the accepted version again.

The Coordinator visits pending groups in turn. One visit shares a Worker
action budget across all pages it reaches. When the budget runs out, the
next visit starts with the next unchecked group. If no eligible Worker
is available for a group, the Coordinator finishes the sweep before
retrying that group. Before sending a task, the Coordinator records the exact
request, Worker and execution owner. Only the first claimant may send it.
If the acknowledgement is lost, the Coordinator checks the original operation
without sending the task again. The Coordinator settles each page in plan
order once all original results and physical drains are confirmed.

```sql
COMPACT prod.analytics.events;
```

#### Read a durable distributed compaction result

For a qualified Worker compaction, retrieve the latest receipt for the
table or the exact task ID returned by the original operation:

```sql
CALL prod.system.compaction_status('analytics.events');
CALL prod.system.compaction_status('analytics.events', '4c9453d1-d9e8-45aa-8cef-1e2cd03cced0');
```

The second form is an exact read of one original run. The first returns the
most recently admitted Worker compaction in the current tenant and table.
The result includes its task ID, state, mode, source version, published
version and exact published file counts when the format durably retained
them. Pending or unavailable counts are `NULL`; a missing run returns no
rows. For durable deployments it also reports the observed execution
ownership state, whether the original maintenance lease is still live,
and the latest issued page's groups, issued Workers, confirmed drains and
settled groups. These are bounded observations of the **latest page**, not
totals for the run, nor proof that publication or physical retirement is
safe. A missing page or unavailable physical observation has `NULL`
fields. No raw lease, Worker identity, or execution token is returned.
`ORIGINAL_ACTIVE` and `RECOVERY_ACTIVE` refer to the observed execution
anchor, not format publication authority. `EXPIRED`, `RETIRED` (anchor
and tenant permit both absent), and `UNRESOLVED` do not by themselves
establish physical safety. `UNAVAILABLE` means an original owner was
not recorded. This operation requires the table's existing `ALTER` privilege and
an authenticated tenant, and reopens only its current controlled table
identity. It does not acquire a maintenance lease, restart physical work,
or claim that an unresolved run's resources have drained.

MetaServer checks the registered table, maintenance run, tenant, execution
owner, process incarnation and fencing token when recording a Worker page.
It checks the live table lease again at dispatch and settlement. A new page
must follow the previous settled page's exact cursor. A page reserves its
input inventories and attempt IDs before dispatch, so a later page cannot
reuse the same inventory in that run.

The original page and Worker stage reports are retained by exact object
version and digest. A stage report records output. A separate drain receipt
must confirm the release of Worker resources before the page can settle.
Missing evidence leaves the page pending. Inspect the original task ID
instead of resubmitting its physical work.

For a qualified managed Iceberg deployment, MetaServer records the exact
SDK parent, table UUID, authorization revision and object scope before
planning. Each dispatched group reserves its full output inventory once.
A started upload without a confirmed provider version stays unresolved.
Only a verified version can enter the final snapshot. The reservation
limit is 60 objects per group and 60 final metadata objects per run.
Each inventory must also fit 60 KiB after budgeting the largest possible
version IDs. A request beyond either limit is refused before upload.

A replacement Coordinator can close an unissued run only with a higher
recovery fence after the original table lease ends. MetaServer checks the
original execution, task windows and publication objects at commit. It
records `RETIRED_BEFORE_FIRST_PAGE` when no plan exists or
`RETIRED_BEFORE_FIRST_WORKER` for a first, unsettled plan with no window
or object. A Lance planning window also blocks this operation. The plan
and source version remain available for inspection. A later successor
must prove its own fence before retiring the execution. A settled plan,
including an empty rewrite, still requires a format publication decision.

After a Worker has been dispatched, inspect the run by its original task ID.
If the Iceberg run is still pending, the same principal can submit
`COMPACT prod.analytics.events;` to the Coordinator holding the recovery
claim. Use the original tenant, roles and policy context. The table identity,
source version, catalog configuration and planning budget must still match.
The Coordinator must hold a higher execution fencing token and acquire a
new table lease tied to that token. A recovered lease cannot be paired with
a later execution claim.

If the Coordinator stops after dispatching the final page but before
settling it, the successor can settle that page once every original Worker
has drained and recorded its full result. It verifies each sealed request
and output against the original assignment. Earlier settlements and task
IDs stay unchanged. No Worker request is issued again.

Recovery can finish publishing a nonempty plan only after the final page
and every group have settled, every issued Worker has drained and no
prepared page remains. It rechecks the original staged object versions
and the SDK metadata, then conditionally replaces the unchanged catalog
pointer. The original task ID records the published snapshot. Check that
ID with `compaction_status` after a lost acknowledgement before submitting
another command. A new command after successful publication can start a
separate run.

The publication transaction updates the managed catalog head, retained
object versions and original maintenance receipt together. MetaServer
checks the SDK manifest list and the selected object digest against
the previous snapshot, verified metadata and settled stage outputs.
A publication does not grant access to another principal. Readback
requires the original authorization revision, roles, table identity and
unchanged column restrictions. A changed grant or a different catalog
head cannot reuse this publication as a read permission.

After publication, reads verify each compacted data file against its
original publication membership, settled Worker output and successful
maintenance receipt. This evidence survives retirement of the transient
task journal. Later appends can inherit these files while retained
snapshots keep their original identities.

Partial plans and missing or inconsistent receipts remain pending.
Recovery can collect drains but cannot reissue the original Worker tasks,
delete their output or publish a partial plan. This publication path
applies only to receipt-backed Iceberg Worker `COMPACT`.

Routing to that host is decided by the connector, never by the presence of a qualified
deployment. A table whose connector still provides its own guarded compaction procedure keeps
that procedure, so installing a Worker compaction deployment cannot admit a second compaction
authority for it. Only a connector that states it has no local rewrite path is bound to the
Worker run.

The format records successful and skipped Worker compactions. When the original plan proves that no group needs a rewrite, the format's own
compaction authority records the durably issued empty page as the terminal receipt.
For this skipped run, JDBC `Statement.execute` returns `false` and
`getResultSet()` returns `null`. Use `execute` when the command may have no work.
A format that cannot record that terminal is refused before its plan is opened and before
any Worker action is issued, so its admitted run stays recoverable by a later qualified
request instead of remaining permanently unsettled.

When COMPACT rewrites a supported Iceberg file, an identity partition field need
not be present inside the data file. Its value is taken from the selected
snapshot's partition metadata using Iceberg field IDs, including when the
field is required. This does not infer partition values from directory names.

For ordinary Iceberg tables, COMPACT streams surviving rows from unsorted,
same-partition, whole Parquet files into rolling output files. Position deletes
are applied per input file; when several Iceberg v3 deletion vectors share a
Puffin object, only the byte range for that input file is read. This path does
not buffer all surviving rows in the rewrite group. If a table has evolved
its partition specification, files from different specifications are streamed
separately and written under their original partition specification. Output
uses the Iceberg table's Parquet writer properties. Ordinary COMPACT allocates
replacement files through the table's Iceberg location provider, which applies
the configured data location (`write.data.path`) and the output file's partition
specification.
The Iceberg table property
`write.target-file-size-bytes` (default 512 MiB) sets the target for both
file selection and output rolling; it is not a hard Parquet file-size limit.
Sorted ordinary rewrites use Iceberg's declared transformations, null ordering,
and sort-order metadata. Sorting currently retains a rewrite group's rows in
memory; receipt-backed catalog publication has separate limits.

For ordinary Paimon SDK tables, a controlled compaction reports the snapshot
created by its own commit, not the table's latest snapshot. A busy table may
advance before the result is observed. Pangrova checks at most 64 recent
snapshots and, if outside that window, the immediate successor of the original
snapshot. If the exact commit cannot be identified, its snapshot and file
metrics remain unknown; the observation never reissues the write. This does
not qualify atomic publication for retained Paimon tables.

Dedicated COMPACT for ordinary Paimon fixed and dynamic bucket tables (including
global-key buckets) uses a compaction-only SDK writer, even when ingestion retains
the table's `write-only = true` setting. The table setting is unchanged; the
maintenance call does not enable background compaction in ingestion or change
snapshot expiration.

For admitted fixed-bucket distributed compaction, the SDK restores the files
from the plan's exact input snapshot rather than a mutable filesystem latest
pointer. The admitted complete group can contain as few as two files, so its
private SDK writer uses forced full rewriting instead of the SDK's default
three-file heuristic. The original table options stay unchanged. The same
original snapshot and physical before/after effects are verified before
publication; this does not qualify additional table layouts.

For ordinary append-only Paimon tables using `bucket = -1`, the connector uses
Paimon's dedicated append compaction planner and tasks rather than its bucketed
writer. Candidate eligibility and grouping follow the table's SDK compaction
settings. This path supports one SDK planning batch; larger inventories require
distributed compaction and are not reported as successfully compacted by this
path. Compaction does not trigger automatic snapshot or partition expiration;
reclamation remains a separate maintenance operation.

### OPTIMIZE TABLE

Registered as `MaintenanceOperation.OPTIMIZE` under the same ownership, policy,
lease, and version checks as `COMPACT`. Sorting and z-ordering are not established
by this handler.

```sql
OPTIMIZE prod.analytics.orders;
```

### VACUUM TABLE

Routes to connector orphan-file cleanup using the policy's orphan-file age; it
does not expire snapshots. Age and path enumeration are not enough to prove
exact physical reclamation. The current implementation is not qualified for
production physical deletion; keep unsupported or uncertain cleanup outside a
production acceptance claim.

```sql
VACUUM prod.analytics.events;
```

### ANALYZE TABLE

Collects connector statistics and stores them against the controlled table's
stable ID and the version token observed during collection. The planner uses the
stored row only while the control record still carries that token; after a
Pangrova or external commit, live connector statistics are used instead.

`ANALYZE` checks physical identity and captures the control revision before
collection, then verifies both again before publishing. A concurrent control
change or same-name replacement rejects the collected result; it cannot roll
the registry back to an older version. Missing version evidence before collection
also rejects the request.

`ANALYZE` requires an ACTIVE LINKED or MANAGED control record. OBSERVED tables are
rejected: without a stable identity, collected statistics could not be tied to the
table they describe.

```sql
ANALYZE TABLE prod.analytics.events;
ANALYZE TABLE prod.analytics.events COMPUTE STATISTICS;
```

The statement returns one summary row: `table`, `stats_version`, `version_token`,
`row_count`, `data_size`, and `source`. If the connector cannot report a version
token, or reports no usable statistics, the statement fails instead of storing a
value that would be immediately stale or fabricated as zero.

---

## Clustering

Clustering requires `ALTER` authorization on the target table. Mutating
statements require an ACTIVE MANAGED table with `RECLUSTER` allowed by its
maintenance policy. Pangrova supports the bounded Iceberg connector rewrite
for catalogs with verified metadata compare-and-swap, including JDBC and
local Hadoop catalogs.

A rewrite operates on the current Iceberg v2 snapshot and sorts each
partition separately. It accepts up to 1,024 Parquet files, 100,000 rows
and 64 MiB of file bytes. Input files must use the current partition spec
and have no attached row deletes.

### SET CLUSTERING ORDER

The table metadata records the column field IDs and clustering mode.
`LINEAR` uses ascending order with nulls last. `INTERLEAVE` is the default
and bit-interleaves two to eight top-level integer, floating-point, boolean
or string columns. String keys contribute their first eight UTF-8 bytes.

**With MODE INTERLEAVE:**

```sql
ALTER TABLE prod.analytics.events
SET CLUSTERING ORDER (user_id, event_type)
MODE INTERLEAVE;
```

**With MODE LINEAR:**

```sql
ALTER TABLE prod.analytics.orders
SET CLUSTERING ORDER (order_date, user_id)
MODE LINEAR;
```

### RECLUSTER TABLE

The SQL call waits for an authenticated Worker to stage replacement files and
for the Coordinator to publish the result under the table maintenance lease. The
Coordinator and Workers must share the configured internal authentication secret.
The Worker uses the exact admitted catalog and table metadata revisions. The
catalog and data paths must be accessible from the Coordinator and Workers.
If a Worker is unavailable before returning its staging receipt, another
eligible Worker can stage the same revision under a fresh attempt in the same
durable run. The Coordinator publishes only the winning files in one snapshot.
Files from interrupted attempts remain eligible for ordinary Iceberg orphan cleanup.
The response includes the durable task ID and snapshot identifier. An empty
table records a successful run without publishing a snapshot.

```sql
RECLUSTER TABLE prod.analytics.events;
```

**Partition filtering (qualified Iceberg v2 shapes):**

An admitted whole Parquet file may store its identity partition column only in
the selected snapshot's partition metadata. RECLUSTER restores that value by
the Iceberg field ID before sorting and writing the replacement file.

The connector admits exact constraints on current identity partition columns:
typed equality, `IS NULL`, and ordered integer, long, date, decimal or
timezone-free microsecond TIMESTAMP bounds (`<`, `<=`, `>`, `>=`, or `BETWEEN`).
Conjunctions may use at most one lower and one upper bound per column. Identity
timestamps retain exact signed microseconds, including pre-epoch values. A
non-null timestamp identity predicate can be combined with other qualified
identity terms; it cannot be mixed with transformed-range scopes.

A DATE or timezone-free microsecond TIMESTAMP source with a single Iceberg
year, month or day transform also supports a nonempty half-open interval
(`>=` and `<`, with matching typed literals) when both bounds are exactly
aligned to that transform. The actual SDK must prove
identical strict and inclusive partition cutoffs. Negative historical transformed
ranges, non-aligned bounds, conservative historical projections, other transforms,
and timezone-bearing or nanosecond timestamp predicates fail closed. Hour
transforms are not admitted because their integer partition values can wrap
across the supported timestamp domain. For example, on a table partitioned by
`MONTH(event_date)`:

```sql
RECLUSTER TABLE prod.analytics.events
WHERE event_date >= DATE '2024-06-01'
  AND event_date < DATE '2024-07-01';

-- For a table partitioned by DAY(event_time):
RECLUSTER TABLE prod.analytics.events
WHERE event_time >= TIMESTAMP '2024-06-01 00:00:00'
  AND event_time < TIMESTAMP '2024-06-02 00:00:00';

-- For an identity partition on event_time:
RECLUSTER TABLE prod.analytics.events
WHERE event_time >= TIMESTAMP '1969-12-31 23:59:59.999999'
  AND event_time <= TIMESTAMP '1970-01-01 00:00:00.000001';
```

Only whole selected partitions are rewritten; unproved historical partition
specs are rejected. Unmatched partitions and historical snapshots are
unchanged. A qualified range matching no files is a successful no-op.

Identity range revisions use version p2; aligned transformed DATE ranges
use p3; aligned transformed timezone-free microsecond TIMESTAMP ranges use p4.
Non-null timezone-free microsecond TIMESTAMP identity constraints use p5, including
equality. The original p1 through p4 layouts remain unchanged: other equality-only
revisions and `IS NULL` retain p1. Older Workers that do not understand a revision
reject the attempt rather than rewriting the whole table. Bring the Coordinator and Workers to a compatible
version before range maintenance. Before rollback, resolve all pending range
runs using a compatible Coordinator; older Coordinators cannot confirm
unknown revisions and leave such runs pending. The integration suite verifies
normal independent JVM exit and recovery at the staged/unpublished and
published/unacknowledged gaps using local Iceberg Parquet and PostgreSQL
maintenance history and lease epochs. Abnormal termination, independent
hosts, authenticated Worker HTTP, mixed-version rollout and cloud deployments
remain separate release qualification.

### SHOW CLUSTERING STATUS

The caller needs `ALTER` on the table because this statement can reconcile an
interrupted rewrite.

The result reports the current order and the number of current files
covered by it. The latest rewrite's durable task ID and task state appear
in `task_id` and `task_state`. When a prior Coordinator left a running
record, a later request can reconcile the exact catalog snapshot marker.
If the catalog still points to the original metadata revision, recovery
can fence that revision and record a failed unpublished attempt. An
unresolved catalog outcome keeps the run pending and blocks another
clustering mutation.

```sql
SHOW CLUSTERING STATUS FOR TABLE prod.analytics.events;
```

---

## Stored Procedures

### CALL

Execute catalog maintenance procedures with
`CALL catalog.procedure_name(arg0, arg1, ...)`. Arguments are positional; the
first part of the name must be a registered catalog. Mutating procedures require
ALTER permission on the actual table and use the same control-plane checks as
COMPACT/VACUUM/OPTIMIZE. OBSERVED tables are rejected; LINKED tables require an
explicit maintenance policy. Retention arguments may preserve more history than
the policy, but cannot shorten its retention count or time windows. Unknown or
unmodeled procedures are rejected before reaching the connector. Warmup remains
a read operation and requires SELECT permission.

The table argument is a nonempty string literal in `schema.table` form. The
catalog comes from the procedure prefix; admission and execution resolve the
same fully identified table. `warmup_table` also accepts separate schema and
table arguments. These two arguments preserve literal dots and case within each component.
Warmup accepts exactly one or two nonempty string literals; extra arguments are rejected
before authorization or execution. The exact catalog prefix and bound target are shared
by admission and execution.

```sql
-- Compact data files (Iceberg)
CALL prod_iceberg.compact('analytics.events');

-- Expire snapshots within the table policy (retain at least 10 by default)
CALL prod_iceberg.expire_snapshots('analytics.events', 10, 1704067200000);

-- Warm the table cache where supported by the connector
CALL prod_iceberg.warmup_table('analytics.events');
```

**Iceberg procedures:**

| Procedure | Arguments | Description |
|-----------|-----------|-------------|
| `compact` | `table_name` | Rewrite data files for supported delete-file modes; full distributed qualification remains open |
| `expire_snapshots` | `table_name [, retain_last] [, older_than_millis] [, dry_run]` | Expire snapshot metadata only; `retain_last` defaults to 10 |
| `remove_orphan_files` | `table_name [, older_than_millis] [, dry_run]` | Enumerates old candidates; minimum cutoff age 24 hours. Stops on the first unconfirmed deletion rather than returning success. |
| `rewrite_manifests` | `table_name` | Compact small manifests |

Iceberg lists the table directory with a trailing separator and rejects
orphan candidates outside the original table directory before deletion.
For local files it also rejects symlink aliases and non-regular files.
Iceberg orphan removal is not an atomic transaction. If an individual delete
throws, earlier acknowledged deletions are not rolled back. The error reports
how many were acknowledged; the failing object may or may not have been
deleted. Inspect the table and run a fresh dry run before another cleanup.
Acknowledged path deletes are **not** proof of exact object-version reclamation.

For a managed Iceberg table with a receipt-backed JDBC publication, planning
uses the original versions of the selected snapshot's manifests. A qualified
Worker deployment can execute `COMPACT` on supported S3 and OSS tables.
Workers stage the files for each admitted group. The catalog verifies the
original task receipts, object versions and complete set of settled pages
before publishing the replacement snapshot atomically. Historical versions
remain readable. If the planner finds no work, the Worker path records
the skipped result described above.

Without that deployment, the connector can confirm a no-work result under
the current catalog pointer, actor and table lease. It rejects a rewrite
that needs a Worker publication. The separate `rewrite_manifests` procedure
and ordinary snapshot, orphan-cleanup and reference mutations remain
unavailable for enrolled tables. On ordinary SDK tables, compaction keeps
the planning snapshot's data sequence number so later delete files still apply.

For an ordinary JDBC Iceberg table, five small files in one partition meet
the default BinPack minimum. After five single-row commits, `COMPACT` can
report `files_compacted = 5` and `files_produced = 1`. Read the result row
from the command. Use `FOR VERSION AS OF` with the snapshot IDs from before
and after compaction to compare their contents.

On ordinary Iceberg tables, each index generation holds its own snapshot
tag across compaction. Releasing a newer generation leaves the old tag
intact. A Pangrova owner tag must point to its exact snapshot and carry an
explicit maximum reference age of `Long.MAX_VALUE` milliseconds. Replacing
it with a branch, setting a shorter lifetime or inheriting the table default
blocks pin validation, removal, discovery and snapshot expiration, including
dry runs. Restore the exact owner reference before retrying. User-managed
references outside the owner namespace retain their normal SDK semantics.

Iceberg expiration is metadata-only. Dry runs use the official SDK planner on
an immutable observed metadata base, including retained tags, branches and
retention defaults. A successful mutation reports the number of expired
snapshots in the acknowledged exact metadata commit, not a later catalog read.
Both dry run and execution return `cleanup_mode = METADATA_ONLY` and
`deleted_file_count = 0`; no file deletion or cache-removal receipt is implied.
The connector rejects automatic metadata-file deletion during this operation.
Physical reclamation requires its own complete reachability and ownership
proof; expiration does not authorize that deletion. Local Hadoop behavior and
JDBC metadata CAS have separate qualification boundaries.

**Paimon procedures:**

| Procedure | Arguments | Description |
|-----------|-----------|-------------|
| `compact` | `table_name` | Compact table files |
| `expire_snapshots` | `table_name [, retain_max] [, retain_min] [, dry_run]` | Local SDK expiry (may remove files); defaults come from the table policy (10 snapshots by default). Dry-run snapshot counts are estimates. Exact physical reclamation remains unqualified. |
| `remove_orphan_files` | `table_name [, older_than_ms] [, dry_run]` | Local SDK cleanup path; minimum cutoff age 24 hours. A non-dry run checks that every candidate path is absent through the same table FileIO. A still-present path or failed check means cleanup is unconfirmed. These path observations are not proof of exact-version physical reclamation. |

Ordinary Iceberg and Paimon DDL cannot create or drop tags or branches
under `pangrova_index_` or `pangrova_materialization_`, including spelling
variants that differ only by case. These names are also unavailable as
branch sources. Paimon reserves `pangrova_publication_v1_` as well and
requires each tag or branch name to be a single path component. Use the
owning operation to release its hold. A Paimon tag that remains present
after an SDK removal leaves the operation unconfirmed.

For ordinary tables, both the expiration preview and execution check protected
references. Paimon also checks before orphan cleanup. A temporary owner tag or
a known tag that points to a different snapshot blocks maintenance. Verify the
original snapshot and retention with the owner before retrying. This check
does not serialize external writers or authorize physical version deletion.

Snapshot rollback, cherry-pick, branch and tag mutation through CALL have no
maintenance-policy contract and are rejected. Use the dedicated authorized SQL
DDL where supported. Connector implementation availability alone does not grant
permission to invoke a procedure.

Paimon connector discovery lists `compact`, `expire_snapshots`,
`remove_orphan_files`, `create_tag`, `delete_tag`, `rollback_to`, `create_branch`
and `delete_branch`. This list describes implemented connector operations;
the SQL `CALL` admission rules above still apply. The unsupported Paimon
operations listed below are excluded from discovery as well as rejected on
direct connector invocation.

`create_branch` and `delete_branch` accept only a user-managed branch name. A
blank name and the default `main` branch are rejected before the connector is
invoked: retained publication reads the table through `main`, so a branch
procedure must not be able to remove the branch the publication authority
depends on. A rejected call leaves snapshots and data files untouched.

Each local procedure attempt has a unique lease holder, including concurrent requests
on the same coordinator. The lease is renewed during execution and checked before
the connector is invoked and before success is recorded. Lease loss before
execution skips the operation; loss after execution starts records a failed run.
Such a failure does not prove that the format commit rolled back: inspect the
table state before retrying. External engines remain outside Pangrova's lease,
so format-level concurrency checks and the LINKED version checks still apply.

Where a procedure documents a positional `dry_run` argument, it accepts a
Boolean preview flag. Iceberg candidate counts and Paimon SDK preview results
are non-destructive inspection, not an exact immutable deletion grant. This is
neither named-argument syntax nor a universal maintenance option. The existing
physical-cleanup routes require separate correctness and production qualification.
Procedures that are not implemented for a connector fail with an unsupported-operation error
instead of reporting a no-op success; `merge_branch`, `repair`,
`rewrite_file_index`, `reset_consumer`, and `rescale_bucket` are currently
unsupported on Paimon.

## Compaction scope ceiling

A COMPACT run refuses a source scope larger than 1,500,000 snapshot data files **before** any staging output is written. That bound is the largest scope one official Iceberg single-snapshot `RewriteFiles` commit was measured to accept on a 2 GiB heap; the official SDK offers no bounded or streaming commit contract, so a larger scope is rejected rather than silently split into several snapshots.

## Accepted-table procedure eligibility

For an accepted (enrolled) Iceberg table only `compact` has a receipt-backed publication path. `rewrite_manifests`, `expire_snapshots`, `remove_orphan_files`, `rollback_to_snapshot`, `set_current_snapshot` and `cherrypick_snapshot` are rejected for such tables, and the rejection names the requested procedure.
