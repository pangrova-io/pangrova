---
title: "Feature Views"
description: "Feature View compilation, snapshot export, and security boundaries"
---

# Feature View compilation and snapshot export

Use a Feature View to define a governed, versioned relational export from one pinned source. This is a storage/data-delivery contract; it is not an online feature-serving or training runtime.

## Define and publish

The SQL reference uses the following statement shapes (replace the definition, object names, version and positive snapshot identifier with actual values from your authorized catalog):

```sql
CREATE FEATURE VIEW prod.analytics.features VERSION 1 AS '<definition-json>';
ALTER FEATURE VIEW prod.analytics.features PUBLISH VERSION 1;
MATERIALIZE FEATURE VIEW prod.analytics.features VERSION 1 SNAPSHOT '<positive-snapshot-id>';
```

The JSON definition supplies the logical `source_query`, exact `source_table`, `entity_keys`, `event_time`, `schema`, `transform_version`, `freshness_target_ms` and `lineage`. Use the source table's actual types and a retained snapshot. Publication and materialization require the configured governed storage and authorization path; global cross-Worker result acceptance remains a separate qualification gate.

## Definition and execution boundaries

Feature View definitions accept logical `source_query`, an exact
`catalog.schema.table` source, entity keys, a TIMESTAMP event column, output
schema, transform version, freshness target and lineage. Client execution plans
(`source_plan_base64`, plan hashes or other executable payloads) are rejected.

Use a positive signed 64-bit integer for `freshness_target_ms`. The lineage array
must include the fully qualified source table. Entries must be unique, nonblank
strings. Additional descriptions never authorize a read. The server rejects
duplicate JSON keys and trailing values. PUBLISH checks the stored definition
and its digest before advancing the publication epoch.

CREATE and every MATERIALIZE compile the logical SQL through the same
authenticated, query-scoped SQL compiler as ordinary queries. The source catalog
and schema, not the Feature View's namespace, bind relative source names. Actual
compiled output names/types must match the declared schema, entity keys and event
column. Stored server plans are audit evidence only and are never replayed.

MATERIALIZE accepts one canonical positive numeric snapshot. The Coordinator
binds the requested historical read before compiling the protected query and
uses the same connector selection to plan the Worker splits. The selected
declaration must match the compiled scan schema. A missing snapshot fails
before job creation. Lance records each
published version's typed handle and actual manifest SHA in the catalog CAS
transaction, then uses Native exact-version checkout to verify physical schema
and manifest SHA before exposing historical metadata or splits. Missing historical
publication evidence fails closed; current schema is not backfilled as history.

Export generations include the source snapshot, current principal, secured plan
digest, exact policy observation digest, and stage graph identity (terminal
purpose and partition cohorts). Durable dispatch, renewal and final
publication reauthorize the subject against the current persistent tenant,
membership, roles, grants and observed policies. A changed policy requires a fresh
MATERIALIZE. Rows and artifact bytes remain in the Native Worker data plane;
Coordinator publication handles only checksummed immutable object metadata.

Single-source definitions may include aggregates, windows, sorting and limits.
Their protected compiler-owned export DAG is frozen with exact stage parallelism,
globally unique page ordinals, original pinned source allocations and complete
producer dependencies. Only the final relation stages acquire a TABULAR_EXPORT
sink. Such jobs require the configured governed external shuffle service; they
are never run independently as one full SQL plan per split. Joins still require
the forthcoming explicit per-source snapshot map, and model/retrieval stages
require observed frozen model bindings before admission.
Zero-result filters still produce a schema-bearing stream and a published
zero-row manifest; execution failure is not an empty result.

Publication reuses the stage graph already verified by the current authorization
check in the publication transaction. After locking the job, the Coordinator
reads completed page allocations and their output objects together. Each terminal
partition must have its complete output roles, each compute partition must have
completed without publishing objects, and the page count must match the job.
Dispatch and recovery validate the exact split payloads and producer dependencies
when they use them. Publication uses the resulting fenced page states and outputs.

TABULAR_EXPORT has one relation-output contract: `RELATIONAL_PARTITION` pages
publish `TABULAR_DATA` in exact `WORK_UNIT` scope, without physical row locators
or physical-source output coverage. Even an empty input has a real terminal Native
task.

### Durable export admission

MetaServer commits the export binding, job, dispatch specification, all page
assignments and the scheduling entry together. The tenant and job identify the
original. A tenant cannot reuse an idempotency key or an artifact generation
for another submission. If the acknowledgement is lost, recover the original
operation and compare its recorded input before requesting any further work.

An encoded submission may occupy up to 448 KiB and contain up to 4,096 pages
and 256 exact table permissions. The bound includes the stage graph, security
scope and split assignments. The enclosing catalog command must also fit its
512 KiB limit. A submission outside either bound fails before publication.

The scheduler reads up to 128 queue entries per request, applying the available
Worker memory limit before returning candidates. A page may contain no eligible
jobs and still have a continuation. For every new artifact execution, MetaServer
checks the execution ID against the exact tenant and job, verifies every segment
and index of the original, and checks current grants in the same transaction
that issues the execution fence. A recovery fence permits draining only.

For a first stage without upstream exchanges, a claim advances one position
in ordinal order and writes the page lease in the same apply operation.
Renewal requires the same tenant, job, original digest, attempt, process,
enrollment, execution owner and live page fence. The expiry cannot outlast the
execution owner. Expiry alone cannot issue a replacement. A missing receipt
requires resolving the exact original operation.

For a single output stage, the Coordinator records the chosen Worker process
and task attempt before sending work. Completion requires the original Native
report and its drain acknowledgement. Each multipart reservation binds one
chunk ordinal, target and digest to the page fence. MetaServer checks the
cumulative reservation before the next upload and keeps the original part
ETags, object version and independent readback proof. A reserved chunk cannot
publish until that exact version appears in the accepted report.

The final page receipt makes the export eligible for publication. An authorized
successor can replay the completed reports in page order and seal the manifest
without dispatching the work again. It must hold a current execution anchor
and the same effective grant as the original pages. A pending upload or
missing Worker report requires resolution of its original attempt.

An accepted submission does not establish physical readiness. Worker execution
requires a qualified stage owner and a current grant. Publication requires
the original accepted Worker reports and an authorized publication owner.
Each artifact report must match its durable job and tenant before it may
advance a Training Dataset. A deployment missing those services cannot serve
the staged generation.

External exchanges have separate immutable allocation and finalized-data evidence.
The allocation records exact graph/stage/snapshot identity, producer cohort and
partition endpoints, without access capabilities or provider credentials. The
ordinary shuffle lifecycle can restore that allocation and renew short-lived
grants at the actual service. Its actual finalize response bytes and checksum are
bound to the original allocation and the current backend owner; metadata page
success is not a data-durability proof. Consumer page claims validate this evidence
under the same current-security/execution-anchor transaction and remain blocked
until every incoming exchange is finalized. The DAG and leaf paths use the same
canonical task factory and HTTP dispatch boundary as live queries. Recovery uses
original Native winner bytes and their original owners/epochs, not reconstructed
Worker results. A failed pass retains external allocations; consumer claims still
require the real finalized-data barrier. End-to-end global cross-Worker result
acceptance is not yet verified; metadata/planner checks are not a substitute for
that gate, and a deployment without actual external shuffle cannot execute global
jobs.

If a relational export loses authorization during replay, the Coordinator
rechecks the original subject and permissions in PostgreSQL before cancelling
the job. The same transaction verifies the current execution owner and fences
unfinished pages. A restored grant, an ownership transfer or a job already ready
for publication prevents a late denial from cancelling that job. Existing
Worker attempts still require their own drain receipts. A Shuffle deployment
mismatch leaves the graph available for recovery after the deployment is fixed.

The durable graph uses format 4. It hashes canonical operator bindings, indexed
logical result types, exact published input pointers, observed model identities,
and the planner's proof that eligible HASH inputs can be coalesced.
Old envelopes are explicitly rejected and require secure resubmission; their
stored jobs and allocations are not removed. Replay never discovers a new model
version or publication. A partition claim loads its exact immutable publication
objects and checks canonical source split digests on the claim connection. The
remaining task-local materialization is pure metadata computation and does not
borrow another database connection, perform network calls, or hold data rows.
Eligible compute stages freeze both their input ranges and physical producer
count before dispatch. A new owner reuses that decision during recovery.

Global relational export must reuse the generic stage DAG and durable artifact
barrier: pin each authorized source, schedule map/exchange/global relational
stages, and attach the existing TABULAR_EXPORT sink only to the final output
partitions. Publication must depend on every final partition's winning fenced
attempt, not on one arbitrary source split. Point-in-time multi-source features
add entity/event-time join semantics and independently pinned source watermarks;
they are not implemented by this single-source path. Online serving and training
dataset export require their own end-to-end acceptance evidence.
