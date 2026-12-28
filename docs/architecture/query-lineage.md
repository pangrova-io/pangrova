---
title: "Query Lineage Publication"
description: "Logical query START and terminal publication with ownership boundaries"
---

# Query lineage publication

Governance API defines `ColumnDerivationKind`. The Calcite planner classifies output columns
as DIRECT, TRANSFORM or AGGREGATE. Query audit records carry that same classification to
OpenLineage publishers. Connector plugins share the host's
lineage contract when they load a query lineage fact.

<!-- behaviour: lineage.query-event-cardinality -->

A logical query emits START from `QueryManager.submitQuery`, after its local state and
connector authority have been registered, within the submitting trace scope, before
admission or execution can terminate it. `QueryTerminalCleanup` owns the single logical
terminal effect: FINISHED maps to COMPLETE, FAILED to FAIL, CANCELLED to ABORT. Required
write commit finishes before the task completion owner can signal logical success.
Task completion and query dispatch do not publish another logical query event.

`pangrova-query` owns immutable query/split events (`org.pangrova.query.api.event`)
and `org.pangrova.query.api.event.QueryEventListener`. Query Core owns
`org.pangrova.query.event.QueryEventDispatcher`; it invokes observers synchronously
on the publisher thread and isolates `java.lang.RuntimeException` from each listener. It does
not provide durable delivery, replay, deduplication, or exactly-once guarantees.

The actual `QueryAuditDispatcher` publishes admission/terminal observations and records
lineage facts directly through `LineageEventEmitter`. It does not install a second
`LineageQueryEventListener`. The independently tested listener adapter remains available
for explicit integrations; the borrowed-parent behavior of `withListener` is tested but
is not the production lineage publication path. A parent never retains a child's listener.
When a metadata datasource is configured, `QueryRuntimeFactory` installs the JDBC
event listener as the durable `query_events` history sink. Split-completion
publication is not wired by production assembly; class presence there must not be
interpreted as an enabled split audit pipeline.

The Meta Query Journal can retain the observed input and output datasets
inside a query's private terminal object, even when no lineage emitter is
configured. Captured observations preserve their original roles, snapshots
and input receipts. Start time is present only when a START fact exists.
This evidence shares the receipt's size and retention limits. The JSON
profile exposes the existing audit fields only. Dataset search and external
lineage delivery still require the governance repository and outbox.

The governance repository reads each terminal fact and its audit owner
in one statement. It selects the deployment namespace, active tenant and
authenticated principal before decoding a query payload or applying a
dataset page limit. The repository verifies the query ID, namespace,
category, event ID and original timestamp against the stored payload.
The Coordinator checks the selected owner and requested query or dataset
role, then rechecks current tenant membership before returning results.
Missing ownership hides a fact. A mismatched durable identity fails the
read and also prevents delivery of that row.

Terminal inputs/outputs supplement admission metadata, as permitted by the OpenLineage
object model. Dataset and column identifiers remain structured even when they contain
dots. Existing direct, transformed and aggregate derivation categories are preserved;
the HTTP adapter does not label every expression IDENTITY. SQL is a job SQL facet and
query failure detail is a run errorMessage facet.

For correlated `UNNEST`, Calcite may type the correlation variable with the
left relation followed by the expanded output columns. Column origins and
derivation classification accept only an exact name/type match for the left
relation's field prefix and only references into that prefix. A missing owner,
reordered field or changed type still rejects lineage capture rather than
attributing the array to another input.

Standalone `GENERATE_SERIES` produces a transformed column with no physical
source columns. For `CROSS JOIN LATERAL TABLE(GENERATE_SERIES(...))`, the
generated column inherits the source columns of its start, stop and step
arguments. Repeating a left-side column preserves its original lineage.

<!-- behaviour: lineage.backend-selection -->

Coordinator bootstrap discovers `LineageBackendFactory` providers and selects the ID
from `pangrova.lineage.backend`. LOG is the default and uses the process-local queue.
HTTP requires the PostgreSQL outbox and `OPENLINEAGE_URL`. It optionally authenticates
with `OPENLINEAGE_API_KEY` and reads `pangrova.lineage.namespace` (default `pangrova`).
Duplicate IDs, incompatible factory versions and missing dependencies fail initialization.
The provider owns SDK configuration, and the Server transfers its fresh transport to
the emitter. External providers declare either transient or durable-outbox delivery.

Durable HTTP delivery is at least once. Each published fact carries
`run.facets.pangrova_delivery.eventId`, derived from the deployment namespace,
query identity and START or terminal category. A receiver that performs side
effects must persist this ID and apply its effect in the same transaction.
The run UUID is shared by START and terminal. The delivery ID distinguishes
these facts and stays constant when a successor resends an accepted event
after a Coordinator stops before its PostgreSQL acknowledgement commits.
A terminal becomes eligible after the START acknowledgement commits.

Operators can sample the outbox with read access to the Coordinator's
PostgreSQL schema. Set the psql variable `namespace` to the deployed lineage
namespace. The oldest age measures time since the original event. The rate
counts acknowledgements committed in the trailing minute, including recovered
facts. An outstanding lease continues to count toward the backlog.

```sql
SELECT count(*) AS pending,
       EXTRACT(EPOCH FROM statement_timestamp()) -
           min(created_at_ms) / 1000.0 AS oldest_event_age_seconds
FROM query_lineage_outbox
WHERE namespace = :'namespace' AND delivered_at IS NULL;

SELECT count(*) / 60.0 AS acknowledgements_per_second
FROM query_lineage_outbox
WHERE namespace = :'namespace'
  AND delivered_at >= statement_timestamp() - interval '1 minute';
```

The emitter consumer owns its HTTP transport. Actual queued sends and shutdown drain
finish before the consumer closes the transport. A logical terminal event, a timeout,
or a cancel request is not evidence of physical query or transport drain.

Journal SQL cleanup may be attempted both by its caller and the background
reaper. The cleanup owner rechecks completion after acquiring exclusive cleanup
ownership, so a stale competing attempt cannot return the same SQL owner twice.
A failed physical connection close remains owned and can be retried.

Focused integration tests deploy the real Marquez 0.50.0 HTTP API with real PostgreSQL,
send through the production OpenLineage SDK, then query the reference backend's actual
`lineage_events` journal. They retain UUID and success/failure assertions and cover
START/terminal cardinality, cancellation, structured dataset names, SQL/error facets,
derivation categories, and independent listener owners.

On ARM64 Docker hosts, the upstream Marquez 0.50.0 AMD64 image runs under
emulation. Its request latency can exceed the integration tests' HTTP budgets.
Prepare the native Java 17 image and set MARQUEZ_IMAGE to the exact tag reported by that preparation before running the Maven command:

```bash
python3.12 .pangrova/scripts/prepare-lineage-test-image.py \
  --runtime-image eclipse-temurin:17-jre
mvn -pl :pangrova-metadata-catalog -am \
  -Dtest=QueryLineageHttpRecoveryIntegrationTest \
  -Dsurefire.failIfNoSpecifiedTests=false \
  -Dpangrova.test.marquez.image="$MARQUEZ_IMAGE" test
```

Use a digest-qualified Java 17 runtime image for repeatable preparation. The
script copies the unmodified application and entrypoint from an immutable
upstream image, verifies the application's SHA-256, and emits the resulting
image ID, native architecture, source digest and runtime image ID. Preparation
containers remain stopped and are removed after use. The resulting local image
is used by the existing reference-backend fixture; PostgreSQL, real HTTP
ingestion, test deadlines and assertions are unchanged. Retain the receipt and
test reports with validation evidence. This removes emulation overhead; it does
not establish production backend throughput or cold-start latency.

This unit does not establish lossless delivery: the existing bounded in-memory queue
can drop events and its shutdown drain can report failed sends. The unsupported
relational node approximation also requires a separate durable/correctness closure.
Lineage capture is not a shedding cache: its ledger lives exactly as long as its query
and is released with the terminal audit fact, so a query that runs for hours publishes
every source revision its dispatched splits pinned. Real full query coordinator/JNI execution and
owning module regression are mandatory; source completion or leaf ingestion tests
alone do not qualify the whole governance chain.
