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
Query history comes from the authenticated MetaServer journal pair. Registering an
observer does not create an additional durable event stream. Split-completion
publication is not wired by production assembly; class presence there must not be
interpreted as an enabled split audit pipeline.

The Meta Query Journal can retain the observed input and output datasets
inside a query's private terminal object, even when no lineage emitter is
configured. Captured observations preserve their original roles, snapshots
and input receipts. Start time is present only when a START fact exists.
This evidence shares the terminal object's size limit. Audit lookup checks
the current grant independently of the original submission's replay deadline.
The JSON profile exposes the existing audit fields only.

Dataset search reads terminal candidates under one authorization revision
and one read horizon. It verifies the event and the submitting principal in
the active tenant, then applies the requested dataset role and page limit.
A changed membership or unavailable original prevents a successful read.
External lineage delivery uses its own acknowledgment and replay contract.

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
HTTP requires the MetaServer outbox and `OPENLINEAGE_URL`. It optionally authenticates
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
after a Coordinator stops before its MetaServer acknowledgement commits.
A terminal becomes eligible after the START acknowledgement commits.

The Coordinator reads the pending count from MetaServer for its configured
namespace. An outstanding claim continues to count toward the backlog. When an
HTTP send succeeds but the MetaServer acknowledgement remains unconfirmed, the
Coordinator leaves the claim intact. A successor can claim the same frozen fact
after expiry if the acknowledgement did not commit. A failed send can release
its claim early. An earlier claim token
cannot acknowledge the successor's delivery. Changing the namespace does not
move a pending delivery to the new namespace.

The emitter consumer owns its HTTP transport. Actual queued sends and shutdown drain
finish before the consumer closes the transport. A logical terminal event, a timeout,
or a cancel request is not evidence of physical query or transport drain.

Run the standalone QUERY host check with `--lineage` to exercise MetaServer
claim expiry, a lost local acknowledgement after HTTP acceptance, explicit HTTP
rejection, shutdown during a send and delivery of a retained backlog. The
receiver in this check inspects the payload sent by the real HTTP SDK.

External receiver tests deploy Marquez 0.50.0 with its own PostgreSQL database,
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
