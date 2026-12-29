---
title: "Data Governance"
description: "Schema evolution, lineage, quality rules, classification, and enforcement boundaries"
sidebar_label: "Data Governance"
---

# Pangrova — Data Governance

> **Accuracy scope.** This is a living architecture document. Content explicitly marked
> draft, proposed, planned, phase, target, or remaining work is design intent rather
> than implemented support. For current behavior, code wiring and end-to-end tests
> take precedence.

> **Summary.** Data lineage, data-quality rules, and data classification.

## Stable ownership of quality definitions and results

### Dedicated Meta QUERY

On a Meta-managed Iceberg table, the dedicated QUERY Coordinator supports
`CREATE DATA QUALITY RULE`, `SHOW DATA QUALITY RULES` and
`DROP DATA QUALITY RULE` for the authenticated owner. The table ID in these
results is the native Iceberg UUID. The Coordinator checks the current
catalog deployment, tenant membership and schema-wide `SELECT`. CREATE and
DROP also require schema-wide `ALTER`. A grant attached only to a table name
cannot establish rights over its current incarnation.

With a dedicated quality result provider, the owner can also measure a
predicate before removing it. The example uses a single-file managed Iceberg
table with a BIGINT column named `id`.

```sql
CREATE DATA QUALITY RULE positive ON lake.sales.orders CHECK (id > 0) SEVERITY WARNING;
SHOW DATA QUALITY RULES ON lake.sales.orders;
RUN DATA QUALITY CHECK ON lake.sales.orders;
DROP DATA QUALITY RULE positive ON lake.sales.orders;
```

The dedicated QUERY host uses Meta for definitions and measurements.
At publication the host checks the original accepted query and authenticated
subject, then verifies active membership at the selected authorization
revision within the remaining publication deadline. A measurement can
outlive its initial membership read. Changed authorization or a lost
identity blocks publication without rerunning the measurement.
It rejects scheduled definitions and does not enforce candidate writes.
A manual read requires a signed, authorized snapshot, a Ready Worker
with the Native runtime, and the versioned frame route described in
[Coordinator configuration](../configuration/coordinator.md). The supported
predicate compares a BIGINT field with a nonnegative integer using `>`.
A row fails if the predicate is false or unknown. An unavailable source or
unsupported plan fails the check without publishing a partial measurement.

### Maintenance discovery on Meta

Only the elected maintenance process can read scheduled rules through
the `QualityScheduleReader` client. It captures the applied log index as an upper
bound and visits at most 16 rule IDs per page in ascending order. Each page
checks the current process identity and term, resolves the table UUID to
its current name and checks the owner's access in the same read view.
A rename preserves the binding. Reusing a name cannot transfer the rule.

The scan cursor counts visited IDs, including rules that cannot currently
run. These IDs are private to maintenance. A failed read cannot be treated
as an empty page. Start a new scan after a leadership change. Discovery
does not grant execution rights. A scheduled query must still present its
original term at admission and journal commit. A successor cannot use a
previous holder's pending admission to launch a second query.

To execute scheduled rules, use the
[combined Meta host without JDBC](../configuration/coordinator.md#scheduled-quality-checks-without-jdbc).
Only this host accepts a schedule on the dedicated Meta path. For example,
with the same signed snapshot and Worker as a manual check, the owner can
request one check every five minutes.

```sql
CREATE DATA QUALITY RULE positive_scheduled ON lake.sales.orders
CHECK (id > 0) SEVERITY WARNING SCHEDULE '*/5 * * * *';
```

The elected host reads its first page on election and waits 60 seconds
between completed discovery passes. Large rule sets take multiple passes.
The five-field UNIX expression uses UTC. A timer carries the original
planned UTC second even if dispatch is delayed. Discovery arms the next
future occurrence. It does not backfill missed checks after an outage.

Each occurrence belongs to one tenant, persisted rule ID and planned
instant. The host refreshes the rule, its revision and the owner's authority
before submitting a query for just that rule. A missing or changed binding
skips the stale timer. Only the current maintenance term may admit work.
On shutdown the host stops discovery and joins timer callbacks before
closing the shared query result reader.

Before submitting, the host checks the exact occurrence in the Meta query
journal. Only an authoritative absence allows a first submission. Pending,
closed and expired records block another attempt. If the local result owner
disappears or a Flight connection fails, the host can check the original
records without resubmitting SQL. Recovery requires the same authorized
rule and maintenance term, a finished and retired execution, both original
journal frames and an exact version of the measurement. The host verifies
the execution, acceptance, rule revision, source versions and content digests.

The tenant observation bounds the initial admission calls. The scheduled
execution expires at the earlier of its query timeout and original execution
grant limit. Each child read and the result publication require fresh
authorization under the original term. A lease renewal cannot extend the
frozen execution.

An admitted check must return its matching measurement and finish draining
before the callback can confirm the outcome. A measurement with failing rows
is distinct from an unknown outcome. If the original owner cannot be
confirmed or the wait times out, inspect `event=scheduled_check_unconfirmed`
for the rule ID and planned time. Reconcile the original execution with Meta
before interpreting the result. A later timer is a separate occurrence.
Do not resubmit the same check to infer its outcome.

### Interrupted timers on the combined Meta host

The elected Coordinator reports a skipped, rejected or unconfirmed timer
once. Meta checks the live process fence and maintenance term, the tenant,
the immutable rule ID, the table UUID and the planned second. The receipt
separates that report from what Meta observed in one Raft transition.
An inactive or retired rule discloses no query history. With a current
authorized rule, Meta distinguishes no admission, a frozen request, a
pending or closed transfer, an accepted query and its terminal state.

A pending transfer may still complete. A finished query alone cannot prove
the counts. Use the original journal frames and the versioned measurement
to verify both passing checks and checks with failing rows. A lost audit
reply permits one status lookup for the original request within the
remaining deadline. An absent or unavailable receipt leaves the audit
unconfirmed. A successor cannot write under the previous holder's term.

These observations share the bounded source receipt budget and its archive
policy. The revision and retention cut must both cover a receipt before
retirement. Keep the corresponding archives for investigations. This path
does not provide an unbounded actor or time-range history query.

### Manual measurement records on Meta

One accepted execution measures up to 64 caller-owned rules in ascending
rule ID order. The selection must fit in one page. An empty selection
returns no rows. All measurements must agree on the source revisions
and total row count. The immutable payload includes each rule definition,
table UUID, execution identity, source revisions, counts and diagnostic
result. A change of source revision or payload under the same logical
event conflicts with the first reservation. The payload is limited to
1 MiB. Meta stores the commitment and the exact version reference.

The Coordinator reserves the event. Only a newly committed START allows
the separately enrolled quality result provider to upload it once.
The provider acknowledges the returned version and verifies its contents
before the Coordinator can commit. A replayed START or a lookup cannot
authorize another upload. A provider can acknowledge an outstanding
version after authority changes, but that acknowledgment alone cannot
publish a result. Recovery verifies the event and execution index together.

The Coordinator reads the committed batch through `ReadQualityResult`
before returning the SQL rows. A lookup by any member rule checks the
current table, owner and every rule in the batch. Dropping one rule
prevents retrieval of the batch through a remaining rule. Recreating a
rule under the same name never restores access to the old result.

### Governance service with a controlled table registry

Production rule reads and saves use a stable controlled-table UUID. Catalog, schema
and table names are diagnostic projections from the current registry. Rename keeps
the rule; a new table under a released name cannot inherit it. A non-ACTIVE table or
replaced catalog deployment cannot execute the rule. Scheduled callbacks reload the
rule by ID before evaluating it, so a captured diagnostic name is not policy authority.

`quality_rule_identity` retains the table owner after rule deletion. A numeric rule ID
cannot be reassigned to a different table UUID; new targets require new rule IDs.
Bound definitions and audit results reference that permanent owner. Results retain
the captured UUID, including an evaluation finishing after its rule was deleted.

V101 preserves historical name-only definitions and results as unbound. It neither
claims a current table nor changes historical counts/expressions. Enabled unbound
rules fail closed in the production adapter until an administrator verifies and
explicitly binds their intended owner or retires them. Assigning every old rule the
UUID currently found at its name is not a supported migration.

These ownership checks do not qualify actual data evaluation or candidate-write
validation. Production bootstrap rejects attempted checks without an authorized
data-plane query runner; definition validity cannot produce a passing result.
The Native runner reads committed data. The write gate can also check the
literal append inputs described in the write validation section below.

## Quality read contract and execution identity

Enabled rules require a persisted principal and tenant. V74 preserves old rules but
disables definitions without an execution subject; an authorized administrative
operation must assign that subject before re-enabling them. The store persists
replacement identities across restarts. An identity is not an authorization grant:
the execution adapter must recheck current privileges and policies.

`SHOW DATA QUALITY RULES` and `RUN DATA QUALITY CHECK` select only rules owned
by the current principal in the active tenant. The authorized catalog, schema,
table name and stable table UUID must match each selected rule. Before each
manual check the coordinator repeats authorization and reloads that rule by ID.
A changed target, owner or definition stops the statement before that rule runs.
Results of earlier completed checks remain in the audit history.

`QualityReadRequest` carries catalog, schema, table, stable table UUID, predicate,
result shape and any source revisions for a sample read. When the count finds
violations, the coordinator obtains the source revisions from the completed
query's dispatched splits. The sample query requests those exact revisions
through normal planning and authorization. It verifies its own dispatched
revisions and the bounded number of samples before saving a result. Missing,
ambiguous or nonnumeric revisions reject the check. A concurrent append cannot
change the rows sampled for the previous count.

`QualityReadSql` uses Pangrova's production grammar and constructs an SQL AST from the parsed
expression and exact identifier components. It rejects added statements, outer
query clauses and unbound parameters, preserves read subqueries, and treats keywords
inside literals as data. Saved predicates retain the grouping of operands
under `NOT` and `IS NULL`. For example, `NOT (id <= 0 OR id = 99)` rejects
a row containing 99 during both admission and a later manual check.
A FALSE or NULL result is a violation. Sample SQL uses the engine's LIMIT
syntax and specifies the columns explicitly. PostgreSQL validates the
predicate separately from the Native execution tests.

Legacy cron callbacks reload their own rule by ID, skip disabled or deleted rules,
and record failed evaluations as FAILED. A leader Boolean gates admission but
does not guarantee exactly-once execution across coordinator replacement.
`GovernanceContext.initialize(false)` permits a process host to supply a separate
durable scheduler. These primitives do not establish production SQL/REST rule
management, durable execution wiring or candidate-write validation.

## 1. Data Governance Architecture Overview

![Data governance pipeline: query and table facts feed lineage, quality, and classification; durable records live in PostgreSQL, the lineage backend, and query audit](../../website/static/img/diagrams/governance-pipeline.svg)

---

## 2. Schema Evolution

### 2.1 Supported Schema Changes

![Schema Evolution Support](../../website/static/img/diagrams/generated/data-governance-01-6a2c0f3b68.svg)

### 2.2 Schema Evolution SQL

Schema changes are connector-dependent. The recognized scalar SQL shapes
include:

```sql
ALTER TABLE orders ADD COLUMN shipping_address VARCHAR(500);
ALTER TABLE orders DROP COLUMN deprecated_field;
ALTER TABLE orders RENAME COLUMN old_name TO new_name;
ALTER TABLE orders ALTER COLUMN amount TYPE DECIMAL(20, 4);
```

Check the [DDL reference](../sql-reference/ddl.md) and connector limits.
Column AFTER, COMMENT and nested ADD/DROP FIELD examples are not current
public grammar contracts.

### 2.3 Schema Compatibility Check

> **Authoritative implementation**: The sole implementation of Schema change compatibility validation is `SchemaEvolutionValidator` in [metadata.md §3.7](./metadata.md). This validator acts as a pre-interceptor for `MetadataService.alterTable()`, supporting compatibility checks for five change types: AddColumn / DropColumn / RenameColumn / ChangeType / ChangeNullability.
>
> Validation rule summary:
> - **Safe changes (allowed)**: int → bigint, float → double, increasing decimal precision, increasing varchar length, non-nullable → nullable
> - **Unsafe changes (rejected)**: bigint → int, double → float, nullable → non-nullable, any narrowing type change
>
> This module (Data Governance) does not redefine validation logic; it invokes it through the unified `MetadataService` entry point.

---

## 3. Data Lineage

### 3.1 Lineage Architecture

![Data Lineage Architecture](../../website/static/img/diagrams/generated/data-governance-03-7b247bdda4.svg)

### 3.2 Lineage Event Model

```java
/**
 * OpenLineage event emitter
 */
public class LineageEventEmitter {

    private final OpenLineageClient client;

    /**
     * Emit the START event when the query begins
     */
    public void emitStartEvent(QueryContext context, ExecutionPlan plan) {
        RunEvent event = RunEvent.builder()
            .eventType(RunEvent.EventType.START)
            .eventTime(ZonedDateTime.now())
            .run(Run.builder()
                .runId(context.getQueryId().toString())
                .build())
            .job(Job.builder()
                .namespace("pangrova")
                .name(context.getQueryId().toString())
                .facets(JobFacets.builder()
                    .sql(SqlJobFacet.builder()
                        .query(context.getSql())
                        .build())
                    .build())
                .build())
            .inputs(extractInputDatasets(plan))
            .outputs(extractOutputDatasets(plan))
            .build();

        client.emit(event);
    }

    /**
     * Extract input datasets
     */
    private List<InputDataset> extractInputDatasets(ExecutionPlan plan) {
        return plan.getSourceTables().stream()
            .map(table -> InputDataset.builder()
                .namespace(table.getCatalog())
                .name(table.getSchema() + "." + table.getTable())
                .facets(DatasetFacets.builder()
                    .schema(extractSchemaFacet(table))
                    .columnLineage(extractColumnLineage(plan, table))
                    .build())
                .build())
            .toList();
    }

    /**
     * Extract column-level lineage
     */
    private ColumnLineageDatasetFacet extractColumnLineage(ExecutionPlan plan, TableRef table) {
        Map<String, List<ColumnLineageField>> lineage = new HashMap<>();

        // Analyze the execution plan and trace the origin of each column
        for (OutputColumn output : plan.getOutputColumns()) {
            List<ColumnLineageField> sources = traceColumnSources(plan, output);
            lineage.put(output.getName(), sources);
        }

        return ColumnLineageDatasetFacet.builder()
            .fields(lineage)
            .build();
    }
}
```

### 3.2.1 Source revision identity

<!-- behaviour: lineage.source-revision-identity -->

The terminal query lineage carries the exact source revision each input dataset was read
from, as `SourceSnapshot(connectorId, identity)` on the lineage dataset:

* **Authority.** The dispatched wire split is the only authority for what a stage actually
  read. `DAGDispatchEngine` reports `DataSplit.source_snapshot` for every planned split, and
  the lineage owner joins those observations to the captured logical sources by qualified
  source id (including dynamic-table renames captured at plan time).
* **One revision per source.** A query reads one revision per source, so a second distinct
  revision for the same source is rejected instead of being reconciled.
* **Connector-scoped identity.** The identity is whatever the connector pinned: an Iceberg or
  Paimon snapshot id, a Lance dataset version, or the exact metadata location a system read
  selected.
* **Query-lifetime ledger.** Observations are held for exactly as long as the query that produced
  them: the ledger is created with the captured plan lineage and released when the terminal audit
  fact is emitted. Nothing in it is time-expired or shed under load, so a query that runs for hours
  publishes every revision it read. A registry-size warning marks a query that never reached its
  terminal release as the lifecycle bug it is, and a revision that no captured input can name is
  reported as a join miss rather than dropped.
* **Emission.** The OpenLineage backend publishes it as the dataset `version` facet on both
  input and output datasets. Metadata maintenance publishes the expired snapshot through the
  same structured field instead of embedding it in the operation text.

### 3.3 Lineage Query API



> **Registration status:** `system.lineage` virtual tables and their table-function
> registration are proposed. The current metadata module exposes
> `InternalCatalogHandle`, but no lineage table-function registration is wired.

**Return Schemas**:

| Function | Return Columns | Description |
|----------|---------------|-------------|
| `system.lineage.upstream(table_name)` | `source_table VARCHAR`, `depth INT`, `job_name VARCHAR`, `last_run_time TIMESTAMP` | Upstream dependency tables |
| `system.lineage.downstream(table_name)` | `target_table VARCHAR`, `depth INT`, `job_name VARCHAR`, `last_run_time TIMESTAMP` | Downstream consumer tables |
| `system.lineage.column_lineage(table_name, column_name)` | `source_table VARCHAR`, `source_column VARCHAR`, `transformation_type VARCHAR`, `expression VARCHAR` | Column-level lineage |
| `system.lineage.path(source, target)` | `hop INT`, `table_name VARCHAR`, `job_name VARCHAR`, `transformation VARCHAR` | Data flow path between two tables |

**Proposed data source:** A future lineage connector may translate queries to
Marquez or DataHub REST APIs and return an Arrow-backed virtual table scan. No such
connector is present in the repository today.

```sql
-- Query a table's upstream dependencies (which tables produced this table's data)
SELECT * FROM system.lineage.upstream('iceberg.warehouse.fact_orders');

-- Query a table's downstream impact (where this table's data flows to)
SELECT * FROM system.lineage.downstream('iceberg.warehouse.dim_customers');

-- Query column-level lineage
SELECT * FROM system.lineage.column_lineage('iceberg.warehouse.fact_orders', 'total_amount');

-- Query the data flow path
SELECT * FROM system.lineage.path(
    source => 'iceberg.raw.orders',
    target => 'iceberg.warehouse.fact_orders'
);
```

---

## 4. Data Quality

### 4.1 Data Quality Architecture

![Data Quality Architecture](../../website/static/img/diagrams/generated/data-governance-06-3f5ae9fe04.svg)

### 4.2 Quality Rule Definition



> **SQL commands** include `CREATE DATA QUALITY RULE`, `DROP DATA QUALITY RULE`,
> `SHOW DATA QUALITY RULES ON` and `RUN DATA QUALITY CHECK ON` in the ordinary
> Coordinator statement dispatcher. The controlled-table deployment uses its
> durable metadata datasource. Every command requires current active tenant membership and SELECT
> permission. CREATE and DROP also require ALTER TABLE. SHOW, RUN and DROP
> apply only to rules owned by the caller's principal and tenant. Rule names
> are unique within each tenant and stable table UUID. A duplicate cannot
> overwrite an existing rule. A schedule must be a valid five-field UNIX
> cron expression. Predicates are row-level scalar expressions; aggregates and
> windows are rejected before persistence. Unbound parameters cannot be persisted.
>
> Rule definitions fail closed at construction: a non-positive rule ID, blank
> name/catalog/schema/table/expression, or missing severity is rejected before
> persistence, scheduling or query admission.
>
> The production coordinator installs `CoordinatorQualityQueryRunner` behind
> `SqlQualityRuleExecutor` once the ordinary query runtime and tenant authority
> exist. Each rule re-validates its stable table UUID against the live ACTIVE
> control record, then runs through normal query admission with the persisted
> principal and tenant, the active tenant membership check, current access
> controls and Worker execution; counts and samples arrive from the result
> stream. The runner consumes the admitted endpoint as soon as it is ready,
> including while the query is RUNNING, because Worker OUTPUT cannot finish before
> its reader consumes the stream. After closing that stream, it requires the same
> query to finish successfully and retire its original physical ownership within
> the original deadline before a subsequent check can acquire tenant capacity.
> Late failure or cancellation rejects evaluation instead of returning counts.
> Before installation the fail-closed executor rejects evaluation and
> retains the captured table UUID. RUN, the write gate and the cron scheduler
> use the installed runner. Execution failure propagates rather than fabricating
> zero counts: RUN fails, writes are rejected regardless of rule severity, and
> scheduled failures are recorded by the existing governance audit trail.
> Measured WARNING/INFO violations remain non-blocking. Actual Worker/client acceptance must be recorded
> separately from parser or dispatch tests.
>
> A `COMBINED` Coordinator with Meta discovers the persisted schedules
> after its query runner is installed. The handler reloads each rule by ID and
> submits each read under the original maintenance term. Meta checks the
> holder, epoch and expiry when committing `QUEUED`. A stale timer cannot
> switch to an ordinary JDBC admission. A host without this scheduler rejects
> `SCHEDULE` before saving the rule. Manual checks and write gates keep their
> parent execution grants.

```sql
-- Create a quality rule
CREATE DATA QUALITY RULE order_amount_positive
ON TABLE iceberg.sales.orders
CHECK (amount > 0)
SEVERITY ERROR
MESSAGE 'Order amount must be positive';

CREATE DATA QUALITY RULE order_customer_present
ON iceberg.sales.orders
CHECK (customer_id IS NOT NULL)
SEVERITY ERROR
MESSAGE 'Customer ID is required'
SCHEDULE '*/5 * * * *';

-- View rules
SHOW DATA QUALITY RULES ON iceberg.sales.orders;

-- Manually run checks
RUN DATA QUALITY CHECK ON iceberg.sales.orders;

-- Remove the scheduled rule and keep its recorded measurements
DROP DATA QUALITY RULE order_customer_present ON iceberg.sales.orders;
```

DROP returns the removed definition. It checks the table UUID, owner, tenant,
rule ID, name and revision before deleting the active definition. A missing
rule and a rule owned by someone else produce the same error. New checks
stop and any previously started check can finish recording its results.
Creating the same name again assigns a new rule ID.

RUN also returns two VARCHAR columns. `rule_sha256` identifies the executed
definition, including its owner, stable table UUID and timestamps. `source_version`
is the numeric target revision observed by the completed count query, including
when the count finds no violations. A nonnumeric metadata location stays private
and this column is NULL. Sampling requires the same source revisions.

An explicitly empty table has no numeric snapshot before its first insert.
The count must return zero rows evaluated and no samples. The authorized plan
must bind the same single physical target as empty, and completed lineage
must identify that target without any dispatched revision. Only then can
the runner record an empty source map and a NULL version. A missing revision
on an ordinary scan still rejects the check. The first literal insert remains
subject to the candidate check.

### 4.3 Quality Rule Storage

`org.pangrova.persistence.governance.postgresql.JdbcQualityRuleStore` owns the
PostgreSQL `quality_rules` and `quality_check_results` tables; governance is the
single owner of the store, while metadata decorates it with the stable
table-identity projection (`org.pangrova.metadata.governance`). V53 converges the old
CDC-prefixed tables into this authority. Rule definitions may be updated;
execution results append history. During Coordinator assembly, the PostgreSQL provider checks that the canonical rule, identity and result relations resolve before exposing the store. The check reads no rows and creates no schema objects.

V382 records each measured SQL result with its exact UTF-8 JSON
`rule_definition`, `rule_sha256`, the complete `source_snapshots` map from the
read and an `includes_append` flag. A true flag includes the additional verified
literal input in the counts. The version still describes the committed read.
A delayed result keeps its captured definition even if DROP completes first.
The database checks the digest and identifiers and rejects updates to versioned
rows. Results without SQL evidence carry NULL in all four fields. Restrict access
to this audit table because it contains predicates, principal names and physical
source identities. RUN only returns measurements authorized for its caller.

V363 scopes rule-name uniqueness to the stable table UUID and execution tenant.
Two tenants sharing a table can each define a rule named `positive`. Within
one tenant the name is reserved across principals because the write gate
enforces that tenant's rules together. A duplicate creation fails without
changing the original predicate, owner, or history. SHOW and manual RUN remain
private to the creating principal in that tenant.

A producer's `resultId=0` requests a new database-issued identity, including
across processes and store restarts. Existing explicit result IDs are preserved;
a duplicate insert reports SQLSTATE `23505` and leaves the original result intact.
V67 upgrades the result identity allocator beyond the existing positive high-water
mark, retaining legacy rows, including a row with ID zero. Apply the production
Flyway migrations before using the new writer. Fresh standalone schemas use the
same identity definition below.

```sql
CREATE TABLE IF NOT EXISTS quality_rules (
    rule_id            BIGINT        NOT NULL PRIMARY KEY,
    rule_name          VARCHAR(512)  NOT NULL,
    catalog_name       VARCHAR(255)  NOT NULL,
    schema_name        VARCHAR(255)  NOT NULL,
    table_name         VARCHAR(255)  NOT NULL,
    check_expression   TEXT          NOT NULL,
    severity           VARCHAR(32)   NOT NULL,
    message            TEXT,
    enabled            BOOLEAN       NOT NULL DEFAULT TRUE,
    schedule           VARCHAR(255),
    created_at         TIMESTAMP     NOT NULL,
    updated_at         TIMESTAMP     NOT NULL
);

CREATE TABLE IF NOT EXISTS quality_check_results (
    result_id          BIGINT        GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY,
    rule_id            BIGINT        NOT NULL,
    rule_name          VARCHAR(512)  NOT NULL,
    table_name         VARCHAR(255)  NOT NULL,
    severity           VARCHAR(32)   NOT NULL,
    check_time         TIMESTAMP     NOT NULL,
    passed             BOOLEAN       NOT NULL,
    total_rows         BIGINT        NOT NULL DEFAULT 0,
    failed_rows        BIGINT        NOT NULL DEFAULT 0,
    execution_time_ms  BIGINT        NOT NULL DEFAULT 0,
    error_message      TEXT,
    table_id           UUID,
    rule_definition    TEXT,
    rule_sha256        TEXT,
    source_snapshots   JSONB,
    includes_append    BOOLEAN
);
```

PostgreSQL's [sequence allocator](https://www.postgresql.org/docs/16/functions-sequence.html)
issues distinct values across concurrent sessions. Sequence gaps are valid;
result IDs are identities, not execution counts. Data-plane quality evaluation
and its complete SQL/CDC chain remain in the acceptance inventory.

**Write-time gate.** When governance is enabled, the coordinator installs a
`RuleBasedWriteQualityGate` on the distributed write path
(`pangrova.governance.write-quality-gate.enabled`, default `true`). Before a
write records its durable commit intent and calls the connector, the gate
uses the effective tenant bound to the write intent. It evaluates all enabled
rules owned by that tenant on the target table, including rules created by
another principal in the same tenant. Rules from other tenants sharing the
table cannot block the write or receive results from it. A missing tenant
rejects the write even if the table has no rules.

- An `ERROR`-severity failure fails the query with error code
  `GOVERNANCE-0002`; the catalog is never asked to commit, and no durable write
  intent is recorded. Writers receive a generic rejection. The rule name,
  predicate, row counts, samples and execution diagnostics stay out of the
  write response even when the writer belongs to the rule owner's tenant.
- Measured `WARNING` and `INFO` violations are recorded but do not block.
- A gate that cannot evaluate its rules (store unavailable, no recoverable
  target table, runner failure) rejects the write regardless of severity.
- Measured rule results are appended to `quality_check_results`. An execution
  error propagates without creating a result containing fabricated zero counts.

The gate uses the coordinator's configured `QualityRuleExecutor`. After query
bootstrap installs `CoordinatorQualityQueryRunner`, the executor evaluates the
rule through ordinary query admission with the persisted principal and tenant
and the current tenant membership; before that installation point it rejects
evaluation with an explicit missing-runner error. A nonblank expression is never
evidence that table data passed a rule. The handler and write gate append measured
results with their captured table UUIDs; a measured `ERROR` violation blocks the
write before durable commit intent or connector publication. An executor failure
rejects evaluation without manufacturing row counts, even for `WARNING`/`INFO`.
Tables with no enabled rules continue through the gate.

For a Meta-managed Iceberg table, a catalog pointer change without a verified
gate result requires an empty active rule set. Meta checks the tenant and
table UUID in the same state-machine view as the expected table head. A rule
added after planning blocks that change, even for a caller with ALTER access.
An exact replay of an already accepted operation returns the original receipt.

The pre-commit callback receives the tenant, catalog, schema and table name.
The connector has yet to publish the attempt's files. The installed runner
executes a SELECT against the target table through ordinary query admission;
that read observes committed rows. With V362 installed, a manual check or write
holds its tenant slot while a single quality read uses that reservation. The
coordinator revalidates membership and the parent grant. PostgreSQL binds a
fresh child execution to the exact live owner, incarnation, fencing token and
tenant. The count and sample reads retire in sequence. A second child, a
nested child, or a stale parent cannot acquire this reservation. An interrupted
parent retains the charge until recovery can retire it after the reader drains.
Scheduled checks acquire their own capacity under the maintenance term.

On the MetaServer path, the Coordinator obtains a separately fenced child
through the execution owner API. A child cannot reserve Coordinator work,
start an ordinary statement or lend the slot again. The parent retains its
charge through expiry and recorded work exit until the child has drained and
retired. A lost reply requires resolution of the original operation before
the caller can release the child. This reservation alone grants no table
access. A dedicated `QUERY` host can run manual checks with the signed
snapshot and independent provider described above. Scheduling also requires
the elected `COMBINED` host and an active maintenance term.

Count and sample reads carry the positive ID of the persisted rule. Scheduled
admission includes that ID in the original read fingerprint. Recreating a
rule with identical SQL against the same table produces a distinct identity.
CREATE validates the predicate before a rule ID exists.

For managed Iceberg, an admitted write selects the table's complete rule
roster across owners in the same tenant. The authenticated writer needs
schema-wide SELECT and ALTER. Each rule executes with its own owner's current
read permissions. The gate rejects incomplete rosters, revoked owners and
more than 64 rules. SHOW and manual RUN still select only the caller's rules.

The gate pins the table UUID, catalog revision, head revision, original
execution and commit fingerprint. With rules present it publishes one
protected result with ordered counts and the source digest, even for a
measured failure. The result is private to the gate. At publication Meta
checks the roster revision even for an empty roster. A missing result,
changed head, changed rule or failed ERROR rule prevents publication.

When the committed read passes, the write gate also checks a provable literal
append. An eligible INSERT has one elected connector PageSink task, one closed
output manifest and a source-free literal input. The coordinator verifies the
registered plan digest, execution owner, tenant, principal, target, allocation
and the Native terminal receipt for the exact fragment in the pending write.
The verified output handle supplies the column order. Values come from the
issued plan, never the submitted SQL text or a reported task counter.

The gate accepts typed literal rows, ordinal projections and `UNION ALL`
over literal branches with matching physical types. It counts duplicates.
Every branch must qualify in the same elected task. An unverified branch or
a deduplicating union leaves the entire append outside the candidate count.
The gate allows signed integer widening and decimal precision widening at the same
scale. The plan limit is 1 MiB and nesting is limited to 32 levels.
All branches share a budget of 65,536 cells for input, projections and output. Projected strings have a combined limit of 1,048,576
UTF-16 code units, including repeated fields.

| Output type | Candidate checks |
|---|---|
| TINYINT, SMALLINT, INTEGER, BIGINT | Signed comparisons and literal membership |
| DECIMAL | Exact comparisons and membership at the same scale, without floating-point conversion |
| BOOLEAN | Boolean expressions, equality, membership and `IS [NOT] TRUE`, `FALSE` or `UNKNOWN` |
| VARCHAR | Column equality and inequality against a string literal or another VARCHAR column |

Use `IS NULL` and `IS NOT NULL` on any supported column. Use `IN` or `NOT IN`
with same-type literal lists that may include NULL. Combine supported
predicates with `AND`, `OR` and `NOT`. The gate checks the entire predicate
before evaluating any row, up to 32 levels and 128 terms.
Each comparison, test, logical operator and membership list item costs one term.

SQL UNKNOWN propagates through negation. For example, `id NOT IN (1, NULL)`
is UNKNOWN for 2, while `id IS NULL OR id > 0` passes for a NULL id.
Only a final TRUE passes, matching the committed read's `IS NOT TRUE` failure
count. A failing `ERROR` check stops the entire append before the journal
records an intent. Candidate values never enter the sample query.

Write-time diagnostics in `quality_check_results.error_message` begin with
a scope marker even for passing checks. Read `passed` for the outcome.
The coordinator records the same scope in `write_quality_measured` by query ID.

| Scope | Rows counted |
|---|---|
| `COMMITTED_AND_APPEND` | Authorized committed rows plus all rows of the verified append |
| `COMMITTED_ONLY` | Committed rows only. Candidate values were not evaluated |

An existing committed violation retains the committed counts and samples.
Multiple write tasks, scans, generated columns, implicit type conversions,
unsupported or over-budget predicates and other write modes also use `COMMITTED_ONLY`.
A missing or inconsistent receipt for an eligible append rejects evaluation.
A passing append check covers the observed rows and the append input. It does
not certify other concurrent commits or a future table snapshot.

Scheduled checks use the same installed runner and reload the rule by ID before
evaluating it. The runner reauthorizes the persisted principal's tenant mapping
and relies on ordinary query admission and execution for relation access control
and the Worker result snapshot.

The governance evaluator checks each returned rule ID, table UUID, table name,
rule name, severity and row counts against the captured rule. A provider cannot
convert an ERROR failure into a WARNING or supply another rule's pass. The scheduler
admits one recurring registration per rule ID. Replacing or cancelling the registration
lets an in-flight check finish and prevents it from scheduling another occurrence.
Invalid cron expressions are rejected at registration.

### 4.4 Quality Alerting

```java
/**
 * Data quality alerter
 */
public class DataQualityAlerter {

    private final AlertChannelRegistry channels;

    public void alert(QualityCheckResult result) {
        if (result.isPassed()) return;

        DataQualityRule rule = result.getRule();

        Alert alert = Alert.builder()
            .severity(rule.getSeverity())
            .title("Data Quality Check Failed: " + rule.getName())
            .message(String.format(
                "Table: %s.%s.%s\nRule: %s\nFailed Rows: %d / %d\nMessage: %s",
                rule.getCatalog(), rule.getSchema(), rule.getTable(),
                rule.getName(),
                result.getFailedRows(), result.getTotalRows(),
                rule.getMessage()))
            .timestamp(Instant.now())
            .labels(Map.of(
                "table", rule.getFullTableName(),
                "rule", rule.getName(),
                "severity", rule.getSeverity().name()))
            .build();

        // Send to the configured alerting channels
        for (AlertChannel channel : channels.getChannels(rule.getSeverity())) {
            channel.send(alert);
        }
    }
}

//
/**
 * Alert channel SPI — extensible alert delivery.
 * If designed as an SPI extension point, register in 00 §5.1 SPI summary table.
 */
interface AlertChannel {
    String name();
    void send(Alert alert);
    boolean supports(Severity severity);
}

/**
 * Registry for discovering and managing alert channels.
 */
interface AlertChannelRegistry {
    List<AlertChannel> getChannels(Severity severity);
    void register(AlertChannel channel);
}
```

---

## 5. Data Classification

### 5.1 Classification Tag System

![Data Classification](../../website/static/img/diagrams/generated/data-governance-10-7df05ba21e.svg)

### 5.2 Tag Management SQL

Column-level `SET TAG` / `UNSET TAG` is wired end to end. Tags are durable, bound
to the table's stable `table_id`, and query enforcement derives classification
masks directly from those canonical bindings.

```sql
-- Create a tag
CREATE TAG sensitivity_level WITH VALUES ('PUBLIC', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED');
CREATE TAG pii_type WITH VALUES ('PII_NAME', 'PII_EMAIL', 'PII_PHONE', 'PII_SSN', 'PII_ADDRESS');
CREATE TAG data_domain WITH VALUES ('FINANCE', 'HR', 'SALES', 'MARKETING', 'OPERATIONS');

-- Tag a column
ALTER TABLE iceberg.hr.employees ALTER COLUMN email SET TAG pii_type = 'PII_EMAIL';
ALTER TABLE iceberg.hr.employees ALTER COLUMN ssn SET TAG pii_type = 'PII_SSN';
ALTER TABLE iceberg.hr.employees ALTER COLUMN salary SET TAG sensitivity_level = 'RESTRICTED';

-- Remove a tag
ALTER TABLE iceberg.hr.employees ALTER COLUMN email UNSET TAG pii_type;

-- Query tags
SHOW TAGS ON TABLE iceberg.hr.employees;
SHOW TAGS ON COLUMN iceberg.hr.employees.email;

-- Search by tag
SELECT * FROM system.metadata.tables WHERE tags['sensitivity_level'] = 'CONFIDENTIAL';
SELECT * FROM system.metadata.columns WHERE tags['pii_type'] IS NOT NULL;

-- Auto-classification (based on column-name patterns)
CALL system.auto_classify(
    catalog => 'iceberg',
    schema => 'hr',
    rules => ARRAY[
        ROW('email', 'PII_EMAIL'),
        ROW('phone', 'PII_PHONE'),
        ROW('ssn', 'PII_SSN'),
        ROW('salary', 'RESTRICTED')
    ]
);
```

Rules enforced by the DDL path:

- The table must be `LINKED` or `MANAGED`. Tagging an `OBSERVED` table fails with
  `AccessDeniedException`; run `ALTER TABLE ... ADOPT` first.
- The column must exist; unknown columns are rejected before any write.
- Table-level `SET TAG` and `CREATE TAG` are not implemented yet; only the
  column-level statements above are accepted.
- `UNLINK` and `DROP TABLE` clear that table's durable tags, its `table_id`-scoped
  bindings, and the auto-masks derived from them.

### 5.3 Tag and Security Policy Integration

The default Metadata tag API resolves the actual canonical column through the caller's
connector session for SET, UNSET and listing; DDL delegates the same admission instead
of performing a different name/type check. An exact name wins; a case-insensitive match
must be unique. PII masks require a declared VARCHAR type even for direct API callers.
Fresh physical identity is checked before and after declaration resolution, and a
missing or changing schema fingerprint rejects the operation. Persistence receives the
captured control owner and cannot retarget to a replacement UUID. These admission
checks do not close concurrent external schema evolution after admission: durable
field-bound policies and query-bound consumers remain required.

`governance.core.classification.ColumnTagAuthority` persists one `COLUMN_TAG` governance binding with stable table
identity and framed `(column, tag key)` reference. `TableControlColumnMaskStore` combines
identity-bound authored masks with mandatory PII masks derived from these bindings.
`ColumnMaskingProcessor` renders their SQL through the same typed operator contracts
used by ordinary queries. The resulting expression executes in Native.

`PostgresTableControlWriteAuthority` reads the current table/catalog identity and the same
bindings on the durable publication transaction through the Workflow provider. A background raw-artifact read cannot
bypass a canonical classification merely because another coordinator has not received
an event. Production bootstrap does not create a second event-maintained mask authority.

Deferred subjects do not reconstruct authentication groups. An enabled role-scoped
row policy or mask cannot be omitted merely because its roles are absent from the
restored direct assignments: applicability is unknown, so the read is rejected
until a current identity-context resolver can establish it. This also applies to
constant expressions without context functions and to masks outside a raw read's
projection. Matching current durable roles still render the policy; proven mask
exemptions retain their existing behavior, and disabled policies do not block.
Security-transformed replay must also match the captured policy content. Ordinary
authenticated requests retain their current group-to-role resolution.

`ColumnTagService` events carry `tableId`; its cache and retirement operations use that
captured identity. It fans out notifications and reports listener failures after fanout.
Persistence precedes notification, so a notification failure does not undo the security
policy. Restarted policy readers consult the canonical store without event replay.
`TagBasedSecurityPolicy` remains an explicit component for standalone event consumers;
it is not production authorization's durable source.

Authored masks persist their stable table ID. Name reuse cannot apply an old identity's
mask to a replacement. Unbound historical authored masks are rejected until explicitly
rebound; the upgrade does not guess ownership from a matching name. The `auto_pii_`
namespace is reserved for classification and cannot be written or deleted through the
authored-mask API.

The name-keyed lineage catalog and downstream tag propagation example live in test
sources. The example lacks tenant-scoped, stable target identity and cannot install
durable downstream policy. Five in-memory governance repositories also serve tests.
Coordinator and Server test fixtures borrow the quality-rule and audit-config stores
from the Governance test-classifier artifact.

The accepted PII values, VARCHAR requirement, NULL/short-string behavior and migration
rules are specified in [column tag SQL](../sql-reference/ddl.md#alter-table).
Table-level tags, tag catalog DDL, tag search SQL and automatic classification examples
in §5.2 remain target design; they are not implemented by this column-tag path.

Physical table rename first persists its source intent and reserves both source and
target names under one table ID. Queries, CREATE and governance mutation fail closed
while the outcome is uncertain. Registry mutation, name reservations and invalidations
commit atomically. Successful rename preserves classification identity; ambiguous
connector exceptions retain RENAMING for reconciliation, rather than inferring failure
from one observation that the old path still exists. Automatic crash reconciliation and
stable identity for authored row policies/quality rules require separate completion.

---

## 6. Configuration Summary

```yaml
# governance-config.yaml
governance:
  # Schema Evolution
  schema-evolution:
    compatibility-check: true
    allow-incompatible-changes: false

  # Data Lineage
  lineage:
    enabled: true
    backend: marquez  # marquez, datahub, custom
    marquez:
      url: http://marquez:5000
    emit-column-lineage: true

  # Data Quality
  data-quality:
    enabled: true
    default-schedule: "0 0 * * *"  # Run daily
    alert-channels:
      - type: slack
        webhook: ${SLACK_WEBHOOK}
        severity: [ERROR, WARNING]
      - type: email
        recipients: [data-team@example.com]
        severity: [ERROR]

  # Data Classification
  classification:
    auto-classify: true
    pii-patterns:
      email: ".*email.*"
      phone: ".*phone.*|.*mobile.*"
      ssn: ".*ssn.*|.*social.*security.*"
```

---



## 7. Observability Integration

This section defines the metrics and tracing integration points for the data governance layer. For the full observability design, see [observability.md](./observability.md).

### 7.1 Metrics

| Metric | Source Component | Description |
|--------|-----------------|-------------|
| `pangrova.governance.schema_evolution.total` | SchemaEvolutionValidator | Schema evolution operations |
| `pangrova.governance.schema_evolution.rejected` | SchemaEvolutionValidator | Rejected incompatible changes |
| `pangrova.governance.lineage.events_emitted` | LineageEventEmitter | OpenLineage events emitted |
| `pangrova.governance.quality.checks.total` | DataQualityExecutor | Quality checks executed |
| `pangrova.governance.quality.checks.failed` | DataQualityExecutor | Quality checks failed |

### 7.2 Tracing Spans

- `governance.schema_check` — Schema compatibility validation (child of `query.optimize`)
- `governance.lineage.emit` — Lineage event emission (child of `query.execute`)
- `governance.quality.check` — Data quality check execution (SERVER span)

### 7.3 Log Events

- Schema evolution validation results (INFO)
- Data quality check failures with rule details (WARN)
- Tag change events triggering security policy updates (INFO)

See [14 §7](./observability.md) for structured logging format.



> **Lineage-Observability Integration (§3)**: OpenLineage events emitted by `LineageEventEmitter` are also forwarded to the observability pipeline in [observability.md §4](./observability.md) as tracing spans with `span.kind = LINEAGE`. This enables unified query tracing that includes both execution spans and lineage events. The integration point is `ObservabilityBridge.forwardLineageEvent(OpenLineageEvent)`.


> **ColumnMaskStore Integration (§5.3)**: `TagBasedSecurityPolicy` calls `ColumnMaskStore.createOrUpdateMask(tableName, columnName, maskExpression, tag)` defined in [security.md §5.3](./security.md). See DEF-165 fix in 12 for the complete `ColumnMaskStore` interface.


> **FederatedCatalog SPI**: The authoritative FederatedCatalog SPI definition is in [metadata.md §3.8](./metadata.md). Former references to "11 §6.2" in this document and others have been corrected. §6 of this document contains configuration summaries only, not SPI definitions.


`LineageEventEmitter` closes its backend after the final physical send and reports a
transport close failure to its owner. HTTP mode persists each accepted fact in the
outbox before returning and acknowledges only confirmed sends. LOG mode keeps a
bounded in-memory queue. When full, it retains queued events and counts the rejected
incoming event. These delivery guarantees apply to their respective provider modes.
