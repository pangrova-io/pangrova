---
title: "REST API"
description: "Query submission, lifecycle, and error endpoints"
---

# REST API

Submit and manage queries over the Coordinator HTTP API.


## REST API

### Base URL

```
http://<coordinator-host>:<port>/v1
```

This contract is REST API version 2. `GET /v1/server/info` advertises the
current and minimum supported versions in `api_version` and `min_api_version`.
Version 1 is rejected on version-checked endpoints because live query responses
require `result_disposition`.

The Java HTTP SDK exposes `PangrovaRestClient.serverInfo()`. The returned
`ServerInfo` gives the product name, optional Coordinator build version
and supported API range. Discovery checks that the range includes this
client. A malformed identity or incompatible range raises
`INVALID_SERVER_INFO_RESPONSE`. The Python equivalent is
`Client.server_info()`. Each discovery call contacts the service.


### Endpoints

Use the service's configured HTTPS endpoint for credential-bearing requests.
Examples with `http://localhost:8080` assume an isolated local development
profile; they do not prescribe a production transport.

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/v1/server/info` | Discover current and minimum supported API versions |
| `POST` | `/v1/query/submit` | Submit a SQL query |
| `GET` | `/v1/query/{queryId}/state` | Get query execution state |
| `GET` | `/v1/query-status` | List your local queries as a bounded page |
| `GET` | `/v1/query-status/{queryId}` | Detailed status for your local query |
| `GET` | `/v1/query-status/{queryId}/stages` | Stage breakdown for your local query |
| `GET` | `/v1/query/{queryId}/receipt-recovery` | Recover the terminal outcome for a signed, keyed receipt |
| `GET` | `/v1/query/{execution}/quality/{rule}` | Read a committed write measurement for a rule you own |
| `POST` | `/v1/query/{queryId}/cancel` | Cancel a running query |
| `GET` | `/v1/query/profile/{queryId}` | Get query flame graph (SVG) |
| `GET` | `/v1/query/profile/{queryId}/json` | Get audit totals and retained Native task-attempt counters |
| `GET` | `/v1/lineage/query` | Query lineage for a query you submitted |
| `GET` | `/v1/lineage/source` | Your queries that read a dataset |
| `GET` | `/v1/lineage/target` | Your queries that wrote a dataset |
| `GET` | `/v1/lance/snapshots` | List registered external Lance snapshot metadata |
| `POST` | `/v1/lance/snapshots` | Register external Lance snapshot metadata |
| `GET` | `/v1/health` | Health check (`503` when not ready) |

Lineage source and target searches apply their requested limit to the
authenticated caller's own terminal queries in the active tenant, not to
matches from other users of the same dataset.

#### Internal control-plane endpoints

Worker membership is managed over authenticated MetaServer RPCs.
The [distributed architecture](../../architecture/distributed.md) describes
registration and renewal. The following HTTP routes belong to CDC consumers.

| Method | Path | Purpose |
|--------|------|---------|
| `POST` | `/v1/streaming/cdc/register` | CDC consumer registration |
| `POST` | `/v1/streaming/cdc/heartbeat` | CDC consumer heartbeat |

Use an authenticated QUERY endpoint with streaming enabled. Each operation
requires JSON and a fresh `Idempotency-Key`. Both the key and the stream ID
must be nonzero UUIDs in lowercase, hyphenated form. An optional `tenant_id`
must match the authenticated principal's active tenant.

Register with `{"consumer_id":"live-feed"}`. Positive integer options
`max_concurrent_writes` and `max_pending_bytes` default to 4 and 67108864.
HTTP 200 returns `streamId`, `maxConcurrentWrites`, `maxPendingBytes`,
`heartbeatIntervalMs` and `leaseTtlMs`. Send the returned ID in
`{"stream_id":"<streamId>"}` every 30 seconds. A heartbeat returns HTTP 204.
After the 90-second lease expires, register a new stream with a new key.
If the HTTP response is lost, reuse the original key and unchanged body
under the same tenant and principal. The Coordinator first checks the
original MetaServer receipt. A match returns the original result without
extending the lease. Reusing a key with different parameters conflicts
with the original operation. An unavailable receipt leaves the outcome
unresolved. Do not issue a replacement registration to infer its outcome.

### Query Profile

Query profiles are scoped to the authenticated submitting principal. The Web UI lists
that principal’s active queries. An available SVG profile requires a live local query.
The JSON profile uses the owning Coordinator's retained terminal audit record.
It returns HTTP 404 until that record is available or after it leaves local retention.
Use `?history=true` on either JSON profile endpoint to read durable audit history.
The history lookup requires the submitting principal. In a Meta deployment
without a metadata database, it also requires current membership in the same
tenant and a retained terminal receipt. The default window is ten minutes
after completion. A missing or expired record returns HTTP 404. If the complete
audit evidence exceeded the terminal object's size limit or cannot be verified,
the lookup fails. A different Coordinator can return retained totals while
the attempt list and execution graph remain local to the original Coordinator.

The Java SDK exposes the existing JSON profile through an explicitly selected
diagnostic source:

```java
import org.pangrova.client.http.PangrovaRestClient;
import org.pangrova.client.http.enums.QueryProfileSource;

try (var client = PangrovaRestClient.builder().coordinatorHost("localhost").build()) {
    var profile = client.queryDiagnostics().profile(
            queryId, QueryProfileSource.DURABLE_HISTORY);
    System.out.println(profile.totals().wallTimeMs());
    System.out.println(profile.taskAttempts().size());
}
```

The same Java diagnostic facade also exposes the current live flame graph as
raw `byte[]` using `client.queryDiagnostics().flameGraph(queryId)`. Like the
Python `query_profile_svg` operation, it requires an available authorized SVG
profile, uses a bounded 16 MiB GET, and does not render or interpret the bytes.
It does not read durable history or acquire result authority.

Use `CURRENT_COORDINATOR` for the local retained owner profile and
`DURABLE_HISTORY` for the recorded audit history. Each call is a single bounded
GET (16 MiB maximum response), with no implicit retry or owner receipt recovery.
The detached snapshot has typed audit totals and a deeply immutable
`document()` containing all current fields, including the complete recorded
attempts, operator counters, Native I/O and execution graph where available.
Numbers retain exact signed 64-bit values; missing nullable telemetry remains
null. An empty attempt list does not imply that no execution occurred.
The profile can contain the submitting principal's SQL: do not log the entire
document. It never grants access to query results or asserts physical drain.

The JSON profile returns query audit timing and memory totals. Each element of `attempts`
identifies an issued stage, partition, plan epoch, task attempt, and Worker. `reportState`
and `reportSequence` identify the measured snapshot. The attempt includes measured output
backpressure and per-operator counters in nanoseconds, bytes, and rows. Attempts for a
retry and its predecessor appear separately. If the Coordinator retains no attempt
counters, `attempts` is empty and `telemetryAvailable` is false.

When an attempt uses the immutable artifact cache, `nativeArtifactCache`
reports `hitCount` and `hitBytes` for verified reuse, including readers that
waited for another attempt to populate the file. `missCount` and `missBytes`
count successful fills by this attempt. Bytes refer to complete artifacts.
`evictions` and `admissionRejections` count displaced entries and denied
admissions. A cancelled transfer contributes no completed fill. The field is
null or absent when no cache event was recorded.

An attempt may have storage or delivery evidence before any operator runs.
In that case its operator timing fields are null or absent. Audit totals for
Native CPU and spill remain absent unless the Coordinator retained measurements
from at least one attempt with operators.

An attempt with a Native read owner reports `nativeObjectReads`. This includes
`requestedBytes` reserved for Native file reads and `returnedBytes` reported by
the file adapter, together with `payloadCalls`, `metadataCalls` and
`failedCalls`. Reported lengths can include logical gaps in vector reads.
Metadata calls include adapter opens and size lookups. Call counts and
returned lengths are recorded when the scoped operation exits. A failed multi-range read
can retain bytes from earlier successful ranges. Configured Native S3 reads
also report `s3SdkAttempts`, `s3SdkRetries` and `s3ResponseBodyBytes`. The SDK
reports attempts and retries for HEAD and ranged GET operations. The byte
counter measures HTTP response bodies received by the SDK, including failed
attempts, and excludes headers and transport framing. These observations
are independent of the adapter's admitted byte grant.

For exact S3 Parquet reads, `parquetRangeHitBytes` counts bytes served from
RAM after verifying the original version and size under the current task's
credentials. This includes ranges promoted to RAM from a validated Worker
SSD checkpoint. The counter alone cannot distinguish the two tiers.
`parquetRangeFillBytes` counts bytes published to RAM from a successful
provider range read. Bypasses and failed lookups contribute to neither
counter. Hits still consume the requested-byte grant. Both counters exclude
whole artifacts, local integrity headers and disk padding.

A successfully delivered Native `OUTPUT` attempt reports `nativeResultDelivery`.
It includes `payloadBatches`, `firstPayloadNanos`, `producerEofNanos`, and
`transportCompleteNanos`. The three times are measured from opening the
Worker Flight reader, so an attempt that was detached and resumed reports
the batches of the reader that ended it. An empty result has no
first-payload time. Transport completion is recorded when the server commits
the stream after writing EOF.
Client receive time and physical query release use their own observations.


Each operator reports `blockedNanos` and the selected reasons
`waitForProducerNanos`, `waitForConsumerNanos`, `waitForSplitNanos`, and
`waitForConnectorNanos`. Velox accumulates these intervals across that
operator's drivers. Drivers and operators can overlap, so the counters are
distinct from query wall time. An Exchange can report split wait while it
can still receive either an input announcement or a data page. The connector
counter measures time awaiting a connector future. Object request latency
and decoding time use their own measurements.

The operator field `jvmFunctions` groups completed Java callbacks by
`SCALAR`, `BATCH` and `GOVERNED`. Each group reports batches, selected rows
and elapsed nanoseconds for decoding, boxing, JNI preparation, Java argument
wrapping, invocation, normalization and result writeback. A `CASE` expression
counts only rows selected for the Java call. A row used by two calls counts
once in each call. Empty selections contribute no batch.

`decodeNanos` measures Native input decoding and row selection. `prepareNanos`
covers acquiring the JNI environment and callback generation, preparing the
outer batch array and copying the task context. `boxNanos` covers the per-row
argument arrays and values. `invokeNanos` measures the Java function body,
including any provider wait. `transportNanos` sums physical provider attempt
intervals inside invocation. Parallel attempts can overlap, so adding these
two counters would double count time. `writeNanos` includes copying the Java
results back to the selected Velox rows. These counters describe individual
phases and exclude callback scope setup and teardown in Java.

`copiedBytes` counts transferred string, binary and vector payloads
in both directions. `allocatedBytes` is available only when the JVM measured
callback-thread allocations in every batch. Track GC time separately with
the process gauge `jvm.gc.time`. No argument values or authority bytes enter
these metrics.

A Java callback accepts at most 4,096 arguments and 1,048,576 argument and
row slots per batch. Each transferred payload is limited to 16 MiB and their
combined input and output size to 64 MiB. Exceeding a limit fails the query.
An invalid return type or result row count also fails the query without
repeating the function call.

`executionGraph` describes the physical Stage and Exchange topology registered by the
owning Coordinator. It includes planned parallelism, Exchange distribution and read
mode, and observed stage transitions with retry generation. Transition `elapsedNanos`
uses one Coordinator monotonic clock and starts at graph registration. The graph is
retained with the in-process telemetry and can be absent from historical profiles.
Planned widths and observed attempt counts are separate measurements.
`selectedAttempts` identifies physical successes accepted by a logical task slot
and stage generation. A speculative copy can settle its original logical slot.
The record carries both task IDs and the physical attempt’s plan epoch. It can
include earlier stage generations from a retried query.

`runtimeFilterWaits` lists the recorded cross-stage decisions in probe stage order.
Each entry identifies the build and probe stages, the probe generation, and the
range count. Independent probes share the query's 200 ms wait window and may
release at different times. Each interval runs from `startedNanos` to
`finishedNanos` on the graph's Coordinator clock and can overlap Native execution
and the acknowledgement of already-issued tasks. Outcomes are `APPLIED`,
`EMPTY_BUILD`, `MISSING_SUMMARY`, `TIMED_OUT`, and `QUERY_TERMINATED`. An empty
list means the graph recorded no completed build wait.

`downstreamPreparations` describes work submitted to the live read preparation
executor. Each entry covers one executor submission, which can handle multiple
coalesced wakeups. The `submittedNanos`, `startedNanos` and `finishedNanos`
offsets share the graph's monotonic origin. A queued entry has only a submission
offset. A rejected entry also has a finish offset. The other outcomes are
`RUNNING`, `COMPLETED`, `SKIPPED` (inactive when drained), and `FAILED`.
Queue time is the start minus submission, and execution time is the finish
minus start. Parallel work can overlap these intervals.

`stageDispatchWork` contains measured intervals for each live stage and
generation. The phases are `SERIALIZE_PLAN`, `ENUMERATE_SPLITS`,
`VALIDATE_AND_BIND_PLAN`, `SUBMIT_TASKS`, and `OBSERVE_COHORT_ACK`.
Every started synchronous phase records its completed interval, including
failures such as connector enumeration timeout or Worker admission rejection.
The `successful` field is false for failed operations; no interval is invented
for later phases that never started. The item count identifies completed split
enumeration or task partition submission as applicable and is absent for a
failed synchronous phase whose complete count is not known. The ACK interval
starts after submission and measures how long the Coordinator still waits for
the cohort; it uses the same clock as the stage transitions and reports whether
the cohort acknowledged successfully.

### Bind positional values with the Java HTTP SDK

```java
var query = client.beginQuery("SELECT score-? FROM orders WHERE id=?",
        java.util.List.of(-3, 42), java.util.Map.of());
```

The Java client renders values before submission. Other operations such as
`beginSessionQuery` can take the SQL returned by `SqlParameters.bind(sql, values)`.
Supply one value per unquoted `?` outside comments. Supported values include
null, strings, booleans, byte arrays, UUIDs, boxed primitive numbers,
`BigInteger` and `BigDecimal` within SQL precision and scale. Non-finite
numbers and custom numeric classes are refused. Keep identifiers in the
template and treat submitted SQL as containing the actual values.

### Submit a Query

Request:

```bash
curl -X POST http://localhost:8080/v1/query/submit \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer <token>" \
  -H "X-Pangrova-Api-Version: 2" \
  -d '{
    "query": "SELECT * FROM catalog.schema.table LIMIT 10",
    "session_properties": {
      "catalog": "iceberg_prod",
      "schema": "analytics"
    }
  }'
```

Response:

```json
{
  "query_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "state": "QUEUED",
  "result_disposition": "PENDING",
  "result_endpoint": null,
  "column_names": []
}
```

`result_disposition` is required and has three values:

- `PENDING`: the query has not resolved whether it will expose a result stream.
- `STREAM`: the response carries an Arrow Flight `result_endpoint` for Worker
  output or Coordinator control-plane rows.
- `NONE`: the query intentionally returns no client result set, as with resultless
  DDL and DML completion.

`STREAM` always carries an endpoint, `NONE` never carries one, and `PENDING` cannot
survive `FINISHED`, `FAILED`, or `CANCELLED`. An empty `SELECT` is still `STREAM`.
The initial receipt can have no column names while planning is pending. Poll the
state endpoint until the disposition is `STREAM` or the query reaches a terminal
state. The endpoint identifies the host serving Arrow Flight results (`ticket`
is opaque and `protocol` identifies the transport); this can be a Worker or the
Coordinator for bounded control-plane rows. A control-plane ticket admits one
Flight read. An unopened result expires after five minutes. Reading, expiry, or
revocation retires the ticket, and a later read returns Flight `NOT_FOUND`.
The protocol is canonical and must be
`grpc` or `grpc+tls`. Consume a readable `RUNNING`
or `FINISHING` stream before waiting for `FINISHED`; bounded output can require an
active reader to finish. The `session_properties` field is optional and defaults
to an empty map.

Ordinary and session submissions use a tenant-scoped
request fingerprint. An ordinary submission requires authentication by
the configured issuer. The Coordinator commits the initial event to
MetaServer after verifying its immutable object version. It publishes a
distinct terminal event under the same execution grant. Selecting a
session or changing its revision changes the request identity. An
ordinary request cannot issue a session assignment.

If MetaServer cannot confirm an ordinary query's journal reservation, or
the original reservation is still pending when you resubmit the same
request, the Coordinator returns HTTP 503 with `COORDINATOR-0002`. The
reservation may already exist. Keep the original `Idempotency-Key` and
request unchanged. Using a different key could start another execution.

MetaServer binds the authenticated principal, the key digest and the
canonical request fingerprint to the initial query receipt. A stateless
request without `Idempotency-Key` creates a fresh query identity. A matching
retry with an explicit key can return the original query ID
and acceptance receipt without executing the SQL again. Changing SQL or
session properties returns HTTP 409. Each principal has an independent key space.
When tenant capacity is full, an explicit key can still retrieve a matching
retained acceptance. The Coordinator looks up that receipt without reserving
another execution slot.
Once the acceptance receipt is returned, the query continues under its
execution deadline. Poll its status for the transition to a readable result or
terminal outcome. If dispatch rejects already accepted work, status reports a
terminal failure. Its error type is `ASYNC_SUBMIT_QUEUE_FULL` for dispatch
saturation or `ASYNC_SUBMIT_STOPPING` when the executor is observed shutting
down. SQL authorization failures discovered after acceptance also appear in
terminal status as `FAILED` with their original security error code. Requests
rejected before acceptance receive the HTTP error directly.

Successful `USE BRANCH` includes `branch_selection` in terminal status and receipt
recovery. Use its table and branch to set the corresponding
`branch.routing.<catalog>.<schema>.<table>` session property on later requests.
A null branch clears the property.

The default query submission replay window ends ten minutes after the
terminal event. Before a terminal event exists this timer has not started.
An expired receipt does not free its key for another execution. Keep the
original signed receipt for recovery. Replaying a submission requires the
original Coordinator to be Ready. If it has exited, use the receipt recovery
endpoint to check the drained terminal outcome. Recovery does not restore
the result stream.

### Durable SQL sessions

The lifecycle endpoints use MetaServer for session state and assignment
receipts. Query-serving Coordinators require authenticated tenancy, signed
query peers, persistent admission ownership and a dedicated issuer.

| Method and path | Receipt |
|---|---|
| `POST /v1/sql-sessions` | Open with an explicit `Idempotency-Key`, `properties` string map and integer `lifetime_ms` from 1,000 through 86,400,000. Returns the original revision-zero receipt, also on matching retries within the replay contract. |
| `GET /v1/sql-sessions/{sessionId}` | Observe the active head. |
| `GET /v1/sql-sessions/{sessionId}/receipts/{queryId}` | Retrieve an accepted SET assignment receipt by query UUID, including after active closure. |
| `DELETE /v1/sql-sessions/{sessionId}` | Close the active head (204). Already admitted queries retain their frozen defaults. A repeated Meta close requires confirmation of the same owner’s closed session within its receipt window. |

Each operation requires active tenant membership. A missing or inactive
membership returns HTTP 403. If the authenticator supplies a `tenant_id`
identity attribute, a mismatch also returns HTTP 403.

The Coordinator resolves the authenticated principal against
the current signed tenant roster on each operation. If the Coordinator
cannot establish a single current membership or loses its Ready lease,
the request fails with HTTP 503. If the response is lost after dispatch,
keep the original open key or session ID for recovery. A failed response
alone does not establish whether a mutation committed.

Each revision receipt contains `session_id`, `revision`, `properties` and
`expires_at`. Only `catalog`, `schema`, `timezone` and `locale` can be stored
as SQL session defaults. A selected query submits the exact receipt identity,
not a mutable connection preference, and requires its own retained
`Idempotency-Key`:

```json
{
  "query": "SET 'schema' = 'sales'",
  "session_properties": {},
  "sql_session": {
    "session_id": "12345678-1234-1234-1234-123456789abc",
    "revision": 0
  }
}
```

Use the actual session UUID and revision returned by the open or head receipt.
After accepting SET, consume the normal Arrow Flight result containing
`session_id` and `revision`; recover the immutable assignment receipt by its
accepted query ID if necessary. Subsequent submissions explicitly select
the new revision. An expired original open replay horizon returns HTTP 410,
and a new open above eight active sessions per principal or 128 per tenant
returns HTTP 429 (`SESSION_ACTIVE_QUOTA`). Closing releases an active slot.
Replaying the same OPEN after closure returns revision zero and its original
expiry within the receipt window. The active head
remains unavailable (HTTP 404). Changing the defaults or lifetime under a
retained OPEN key returns HTTP 409 (`SESSION_OPEN_CONFLICT`).
When Meta runs out of storage, receipt capacity or concurrent RPC slots,
the Coordinator returns HTTP 503 (`COORDINATOR-0002`). Keep the original key
and payload for receipt recovery. Closing a session does not reclaim its
retained receipts.

Without durable Session prerequisites, the lifecycle route is absent and
ordinary stateless requests remain unchanged. See [SQL Session](../../sql-reference/session.md)
for release qualification boundaries and client examples.

### Query Lifecycle

```
Submit → QUEUED → PLANNING → SCHEDULING → RUNNING → FINISHING → FINISHED
                                                             ↘ FAILED
                              CANCELLED ← (any non-terminal state)
```

States `FAILED` and `CANCELLED` can be reached from any non-terminal state.
The `state` field carries these values exactly, in upper case. The bundled Java
clients expose them as `org.pangrova.common.client.enums.QueryLifecycleState`,
whose `terminal()`, `streamReadable()`, and `unsuccessful()` predicates are the
same facts the wait loops use, so a client never compares a spelling of its own.

### Get Query State

```bash
curl http://localhost:8080/v1/query/a1b2c3d4-e5f6-7890-abcd-ef1234567890/state \
  -H "X-Pangrova-Api-Version: 2"
```

Response:

```json
{
  "query_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "state": "FINISHED",
  "result_disposition": "STREAM",
  "version": 7,
  "drained": false,
  "stats": {
    "elapsed_time_ms": 1234, "queued_time_ms": 12, "rows_returned": 100,
    "rows_written": null, "affected_rows": null
  },
  "result_endpoint": { "host": "worker-1", "port": 9090, "ticket": "...", "protocol": "grpc" }
}
```

Every counter inside `stats` is a value the engine proved for this query, and
`null` means it proved nothing — never zero, which a caller would read as
evidence that nothing was matched or written. A resultless DML publishes
`rows_written` and `affected_rows` from the catalog commit itself, counting the
files that commit published. An append-shaped write proves both numbers because
it publishes exactly the rows the statement supplied. A rewrite-shaped DML
(`DELETE`, `UPDATE`, `MERGE`, overwrite) publishes survivors and rebuilt rows, so
its `affected_rows` stays `null`: the rows the rewrite touched are not the rows
that left the table. Counts are never summed from per-task reports, because a
speculative or abandoned attempt's rows never entered the published files.

Absent optional `error`, `stats`, and `result_endpoint` fields are omitted from
live state responses rather than serialized as null. When `stats` is present,
every counter key is serialized, so an unproven count is visible as `null`
instead of disappearing. `result_disposition`,
`version`, and `drained` are mandatory for live state responses. Field availability
otherwise depends on the current query state and retained execution evidence.

### Query Listing

`GET /v1/query-status` returns a bounded page of queries submitted by your
authenticated principal and held by this Coordinator. The Coordinator checks
ownership before counting matches and applying the page offset, including when
two users share a tenant. Without authentication, callers share the `anonymous`
principal and can see each other's anonymous queries.

The page is ordered newest first, with the query id as tie-break. The
token is a live offset. Repeated calls on an unchanged registry
return the same projection, but a query submitted, finished, or filtered out by a
state change between two pages can shift the offset, so a page may repeat or skip
an entry. Callers that need a stable traversal must re-list and reconcile instead
of assuming cross-page snapshot isolation.

```bash
curl "http://localhost:8080/v1/query-status?pageSize=2&pageToken=0&state=RUNNING"
```

| Parameter | Default | Meaning |
|-----------|---------|---------|
| `pageToken` | `0` | Zero-based offset into the ordered projection. Must be within `0..10000`; any other value is rejected with HTTP 400. |
| `pageSize` | `50` | Requested page size, clamped to `1..200`. |
| `state` | absent | Optional case-insensitive state filter, for example `RUNNING`. |

```json
{
  "queries": [
    {
      "queryId": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
      "state": "RUNNING",
      "createdAt": "2026-12-05T04:25:57.019Z",
      "elapsedMs": 1234,
      "tenantId": "tenant-a",
      "terminal": false
    },
    {
      "queryId": "c9e3cfe0-190a-4a90-924c-07648b8b1ca1",
      "state": "RUNNING",
      "createdAt": "2026-12-05T04:25:55.019Z",
      "elapsedMs": 3234,
      "tenantId": "tenant-a",
      "terminal": false
    }
  ],
  "totalCount": 7,
  "nextPageToken": "2"
}
```

`totalCount` counts all your local queries that match the filter across all pages.
`nextPageToken` is present only while more matches remain after the returned page.

`GET /v1/query-status/{queryId}` returns the same identity with error code, error
message, and stage count, and `GET /v1/query-status/{queryId}/stages` returns the
stage breakdown sorted by stage id. Both return the same HTTP 404 response for a
query owned by another principal or absent from this Coordinator.

The Web UI listing `GET /api/queries` uses the same bounded projection, restricted to
the queries owned by the authenticated principal. It returns a bare JSON array and
reports paging through response headers:

| Header | Meaning |
|--------|---------|
| `X-Total-Count` | Number of queries owned by the calling principal. |
| `X-Next-Page-Token` | Offset of the next page; absent on the last page. |

Both listings reject a `pageToken` outside `0..10000` with HTTP 400, and
`GET /api/queries/{queryId}/profile` answers `503` when the profiling service is not
wired and `404` when no stored profile is visible to the caller. Each of these
rejections carries the same flat `error_code`/`error_type`/`message` body as every
other Coordinator route (`REST_BAD_REQUEST`, `REST_SERVICE_UNAVAILABLE`,
`REST_NOT_FOUND`), so a Web UI client needs no separate error parser. The Coordinator
retains only `pageToken + pageSize` candidates while projecting a page, so a listing
request never materializes the whole registry.

### Write quality measurements

To inspect one committed measurement, pass `catalog`, `schema`, `table` and
the canonical table UUID as `table_id` to `GET /v1/query/{execution}/quality/{rule}`.
The authenticated writer must own the rule and retain access to that table.
The response contains `rule_id`, `committed_revision`, `total_rows`, `failed_rows`
and `passed`. Missing and hidden measurements both return `404`. Loss of tenant
membership returns `403`. A pending measurement returns `503`.

### Query lineage

On a dedicated Meta query host, use `GET /v1/lineage/query?query_id=...`
for an exact terminal lookup. The host reads the verified journal object
under the submitting principal and current tenant. It checks the stored
namespace and returns the original dataset roles without the private SQL
text. A query without a recorded terminal lineage fact returns `404`.
Dataset lookups traverse the caller's terminal audit records under a fixed
revision and recheck membership before returning the page. All three routes
set `Cache-Control: private, no-store`.

`GET /v1/lineage/query?query_id=...`, `/source?dataset=...`, and `/target?dataset=...`
return facts only for queries submitted by the
authenticated principal in its active tenant. Ownership comes from the durable query
audit record even after the live query is evicted. Another principal or tenant
receives `404` for a query lookup and cannot see that query in a dataset search.
The service selects only your terminal facts before applying the dataset limit
(default 20, range 1–100). It checks active tenant membership again before returning
the response. A revoked or changed membership returns `403`. A deployment without
tenant resolution denies lineage reads. Omitting
`query_id` or `dataset` is rejected with HTTP 400, and every rejection uses the same flat
`error_code`/`message` body as the other Coordinator routes.

### External Lance snapshot registration

`POST /v1/lance/snapshots` records an immutable external Lance snapshot declaration
(`datasetUri`, `version`, `manifestPath`, `manifestSha256`, `schemaSha256`).
Both digests must be 64 lowercase hexadecimal characters. This declaration does not
by itself register a governed table, change its head, or make it queryable.
`GET /v1/lance/snapshots?dataset=...` lists declarations by version. Repeating
an identical registration returns the original stored receipt. Reusing the same dataset
URI and version with different manifest or schema digests returns `409` and leaves the
stored registration unchanged. A missing `dataset` parameter or an invalid declaration returns
`400`. Both rejections use the flat `error_code`/`error_type`/`message` body described above
(`REST_BAD_REQUEST`, `REST_CONFLICT`), so a client classifies them like any other route.
Both endpoints require an authenticated producer with the `OWNER` or `ADMIN`
role in the active tenant. A catalog or table grant alone is insufficient.
MetaServer checks membership at the time of each operation. The dataset URI
and positive version identify one immutable declaration within that tenant.
Changing the manifest path also returns `409`. The registration timestamp
comes from MetaServer and is unchanged on replay. The list operation returns
complete results in ascending version order, with limits of 512 declarations
and a 4 MiB read budget. Requests that exceed these limits fail without
returning a partial history.

### Cancel a Query

```bash
curl -X POST http://localhost:8080/v1/query/a1b2c3d4-e5f6-7890-abcd-ef1234567890/cancel \
  -H "X-Pangrova-Api-Version: 2"
```

Response (HTTP 202):

```json
{
  "query_id": "a1b2c3d4-e5f6-7890-abcd-ef1234567890",
  "cancelled": true,
  "outcome": "CANCEL_ACCEPTED"
}
```

### Error Responses

All error responses use a consistent format:

```json
{
  "error_code": "REST_NOT_FOUND",
  "error_type": "USER_ERROR",
  "message": "Query not found: invalid-id"
}
```

| HTTP Status | Error Code | Meaning |
|-------------|-----------|---------|
| 400 | `REST_BAD_REQUEST` | Malformed request (missing query field) |
| 401 | `REST_AUTHENTICATION_REQUIRED` | Authentication is required |
| 403 | `REST_ACCESS_DENIED` | Access denied |
| 404 | `REST_NOT_FOUND` | Query ID not found |
| 405 | `REST_METHOD_NOT_ALLOWED` | HTTP method not supported |
| 406 | `REST_NOT_ACCEPTABLE` | Request media type not acceptable |
| 409 | `REST_CONFLICT` | Unregistered worker (registration conflict) |
| 413 | `REST_PAYLOAD_TOO_LARGE` | Request payload exceeds limit |
| 415 | `REST_UNSUPPORTED_MEDIA_TYPE` | Request media type not supported |
| 422 | `REST_API_VERSION_UNSUPPORTED` | Invalid or unsupported API version |
| 429 | `REST_RATE_LIMITED` | Rate limit exceeded |
| 500 | `REST_INTERNAL_ERROR` | Server-side failure |
| 503 | `REST_SERVICE_UNAVAILABLE` | Service temporarily unavailable |

SQL session lifecycle errors use the `SESSION_*` family:

| HTTP Status | Error Code | Meaning |
|-------------|-----------|---------|
| 404 | `SESSION_UNAVAILABLE` | Session does not exist or has expired |
| 409 | `SESSION_REVISION_CONFLICT` | Session revision conflict |
| 409 | `SESSION_MUTATION_CONFLICT` | Session mutation conflict |
| 409 | `SESSION_OPEN_CONFLICT` | Session open conflict |
| 409 | `SESSION_REVISION_LIMIT` | Session revision limit exceeded |
| 429 | `SESSION_ACTIVE_QUOTA` | Session active quota exceeded |
| 410 | `SESSION_RECEIPT_EXPIRED` | Session receipt has expired |

A query that fails after acceptance is a different channel: `HTTP 200` status carries the failure in
its `error` object, whose `error_code` is the Coordinator domain code rather than one of the values
above. `COORDINATOR-0001` means no active Worker served the required capability and can converge on a
later attempt, while a governance or catalog refusal such as `AI-0001` or `AI-0009` is permanent for
that query. See
[Model Resolution and Failure Semantics](../../sql-reference/functions/ai-functions.md#model-resolution-and-failure-semantics).

The Java HTTP SDK maps each body to a typed exception. A flat `ErrorDetail` body
raises `PangrovaClientException` for 4xx and `PangrovaServerException` for 5xx,
carrying `error_code` as `errorCode()`. An Iceberg REST catalog error body
(`{"error":{"message","type","code"}}`) raises `PangrovaClientException` whose
`errorCode()` is the published `type`, such as `NoSuchTableException` or
`NotAuthorizedException`, so a caller classifies on the catalog contract instead
of the status alone. A catalog body missing `type` or `message` is malformed and
raises `PangrovaProtocolException` with `UNEXPECTED_HTTP_STATUS`, whose `httpStatusCode()` reports the
status that arrived. A failure the client detects on its own side
carries a code from the shared client failure catalog on every HTTP channel, retried control request and
bounded file, Dataset and diagnostic transfer alike: `REQUEST_TIMEOUT` when a per-request deadline expires,
`CONNECTION_TIMEOUT` when a connection does not establish, `CONNECTION_REFUSED`, `DNS_RESOLUTION_FAILED`,
`INTERRUPTED`, `CONNECTION_INTERRUPTED` and `CONNECTION_FAILED`. The channel is named in the message, for
example `Dataset read request deadline expired`, rather than being invented as a code the catalog cannot
resolve, so a caller branches on one taxonomy no matter which SDK method it called. The JDBC driver reports
the timeout codes as `SQLTimeoutException` (SQLSTATE `HYT00`) and treats the connection codes as the
endpoint's fault.

### Authentication Headers

| Header | Description |
|--------|-------------|
| `Authorization: Bearer <jwt-token>` | JWT authentication |
| `Authorization: Basic <base64(user:password)>` | Base64-encoded UTF-8 credentials for password authentication; use TLS |
| `X-Pangrova-Api-Version` | Client's REST contract version. Send `2`. An omitted header is served at the current version; a value outside the supported range, or a non-integer, is rejected with HTTP 422 and `API_VERSION_UNSUPPORTED`. The response always advertises the server's current version. |
| `X-Pangrova-Request-Id` | Client-generated request ID. The Coordinator does not read it today; only `Idempotency-Key` deduplicates retries. |
| `Idempotency-Key` | Deduplicates retried `POST /v1/query/submit` requests |

### Health Check

```bash
curl http://localhost:8080/v1/health
```

Returns `200` when the node is ready and `503` otherwise:

```json
{
  "ready": true,
  "nodeType": "COORDINATOR",
  "checks": { "metadata": true, "storage": true },
  "lastProcessedInvalidationId": 0,
  "resultServerPort": 9090,
  "resultServerRunning": true
}
```

---

### REST API — Pagination and Large Results

For queries returning large result sets, the REST API returns a `result_endpoint` pointing to the Worker serving results via Arrow Flight transport. The client fetches results in batches:

```
1. POST /v1/query/submit and retain query_id.
2. Use the submit response only when its disposition is STREAM. Otherwise wait
   on the accepting Coordinator for STREAM or the terminal outcome. NONE means
   there is no result reader to open.
3. Consume Arrow Flight batches through EOF while the query is RUNNING or FINISHING.
4. Confirm FINISHED on the owner. FAILED or CANCELLED can arrive after partial output.
5. Close the result reader and client.
```

The Java SDK uses `beginQuery(sql, sessionProperties)` for a query execution
handle. The submit receipt contains `owner_endpoint` with `coordinator_id`,
`incarnation`, `host`, and the bound HTTP `port`. An idempotent replay returns
the original receipt and owner. For a Meta foreground query, the
Coordinator can return an owner address only while the original process
can prove its current registration. If a matching ordinary submission
without a SQL session reaches a different process, the Coordinator returns
HTTP 503 with `COORDINATOR-0002`. It does not start another execution or
issue a replacement owner address. Keep the original key and query ID.
If you saved the signed route ticket, use it for receipt recovery. A new
key would request a different execution.

The SDK sends status and cancellation to that
origin when it matches an endpoint configured for the client. It uses the
configured HTTP scheme for the match. When the Coordinator cluster enables
query peer routing, the receipt also contains `owner_endpoint.route_ticket`.
For a shared ingress, pass it as `X-Pangrova-Query-Route` on status, cancellation,
and profile requests. The Java SDK carries the ticket on waits and cancellation
when it addresses the ingress. Use the submitting principal's credentials on
each request.
To reconnect from a fresh Java REST client, pass the saved receipt to
`resumeQuery(receipt)` using the original submitting principal's credentials.
`awaitStatus(target, deadlineEpochMs)` takes a
`org.pangrova.common.enums.QueryWaitTarget` and requests that owner event. Live
status responses include `version` and `drained`. The `drained` flag becomes
true after the Coordinator records physical resource release.

HTTP callers can use `GET /v1/query/{queryId}/state?afterVersion=0&waitMs=0`
to read the live owner's current version. Supply a positive `waitMs` up to 5000
and a stable UUID in `X-Pangrova-Query-Observer` to suspend the request. With
`until=NEXT_VERSION`, supply the last observed version in `afterVersion`.
`RESULT_OR_TERMINAL`, `TERMINAL`, and `DRAINED` wait for a readable result or
terminal state, the logical terminal state, or physical release, respectively.
Use `afterVersion=0` when starting a targeted wait without a prior status read.
Timeout returns the current snapshot. The Coordinator
allows one pending wait per observer, principal and query, with additional
principal, tenant and process limits. Duplicate observers receive HTTP 409.
Exhausted wait capacity returns HTTP 429. If the HTTP executor stops while
resuming a wait, the request returns HTTP 503 with `QUERY_STATUS_WAIT_UNAVAILABLE`.
Coordinator metrics record active waiters, completion counts, and capacity
hold time. Completion counts and hold time use only the wait target and
outcome as labels, including separate `TERMINAL` and `DRAINED` outcomes.
A configured ingress routes a ticketed
live request to the Coordinator incarnation that issued the receipt.
Live waits return `QUERY_OWNER_UNAVAILABLE` when the owner cannot serve the
request. Ordinary state reads use the live owner projection. State, wait, and
cancellation requests are scoped to the submitting principal.
`GET /v1/query/{queryId}/state?history=true` reads diagnostic history and returns
only `query_id` and the recorded `state`.

In Meta mode, live query status, cancellation, query lists, the web UI and
resident profiles require the submitting principal and the original tenant.
A supplied `tenant_id` must match active membership. The owner checks this
scope on forwarded requests and again before returning a suspended status
response. A tenant change can therefore hide an earlier query from the same
principal. An unavailable membership authority returns HTTP 503. These reads
do not acquire a query slot.

For Meta diagnostic history, use the submitting principal with active membership in
the original tenant. The serving Coordinator reads the retained journal
by query ID, including when the original Coordinator is offline. An
accepted query without a committed terminal event reports `QUEUED`.
A terminal event reports `FINISHED`, `FAILED` or `CANCELLED`. A missing
or expired record, or a record owned by a different subject, returns
HTTP 404 to an authorized caller. A pending reservation or unavailable
authority cannot establish the state. The request fails without consulting
a local or PostgreSQL journal. Diagnostic history does not establish
physical retirement or recover the result stream.

The Java SDK exposes this exact diagnostic observation separately from the live
query handle:

```java
try (var client = PangrovaRestClient.builder().coordinatorHost("localhost").build()) {
    QueryHistoryStatus history = client.queryDiagnostics().history(queryId);
    System.out.println(history.state());
}
```

It reads the selected query with one bounded request (64 KiB maximum metadata
response), through the existing authenticated REST ingress. It neither waits for
a live owner nor recovers a signed receipt, and it does not automatically replay a
failed request. The immutable history response has no result endpoint, live
version, physical drain assertion, or authority to read query data, including
when the recorded state is terminal.

#### Recover a signed receipt

After `QUERY_OWNER_UNAVAILABLE`, call
`GET /v1/query/{queryId}/receipt-recovery` using the original
`X-Pangrova-Query-Route` value and the submitting principal. A known receipt whose
physical release is still pending returns HTTP 503 with `QUERY_RECOVERY_PENDING`.
A missing, expired or nonmatching receipt returns HTTP 404. A recovered terminal
outcome returns HTTP 200 with `drained: true` and omits `version` and
`result_endpoint`. For a successful terminal outcome, `NONE` means the query
was resultless and `UNAVAILABLE` means the original stream cannot be recovered.
Once an outcome is recovered, clients can keep it for the lifetime of the query
handle. An unavailable stream has no Flight ticket to open or resume.
If a cancellation response cannot be established with the original owner, the
SDK can check for physical retirement with a read. It does not replay the
cancellation request.

In Meta mode, recovery requires current membership in the original tenant
and the original signed route ticket. A new ticket for the same query and
principal on a different endpoint cannot recover the receipt. The serving
Coordinator verifies the retained event versions even when the issuing
Coordinator is offline. Lease expiry or transfer of ownership alone cannot
establish physical release. If the authority or the referenced objects are
unavailable, recovery fails with HTTP 503. Keep the original ticket private. A missing execution proof or
a change to the journal during verification can also return HTTP 503.
Only `QUERY_RECOVERY_PENDING` confirms a known receipt awaiting retirement.
A failed query can report `[diagnostic omitted]` when its diagnostic text
cannot be encoded within the accepted event size limit.

Java SDK applications use `client.openResult(endpoint, deadlineEpochMs)` in
try-with-resources. Read the schema with `columns()`, advance with `next()`,
and read values with zero-based `value(column)`. The cursor decodes values
from the active Flight batch and returned values can outlive the batch.
After closing the cursor at EOF, use the query ID to confirm the terminal
outcome before reporting success.

To hand an unfinished result back to the worker instead of cancelling it, call
`detach()` on the cursor and keep the returned `DetachedResult`, then open a
reader that continues from the first batch the worker has not handed out with
`client.resumeResult(authority)`. A resume never repeats a batch it has
already released, but batches the transport had delivered to the reader
process that the application had not surfaced are discarded when `detach()`
closes the stream, so a detach does not preserve an exactly-once position. An
authority is bound to its detach generation, so a superseded authority cannot
resume a later detach, a detach requested after the attempt delivered its last
batch is refused, and a resume after the worker's retention deadline fails
explicitly. Closing a cursor that was never detached keeps cancelling the
attempt.

For the Java REST client, `useTls(true)` with `trustStorePath` loads the configured
JKS/PKCS12 trust store into the HTTPS context. A store requires HTTPS; an orphan
store password, missing file, or invalid password is rejected. A supplied shared
`HttpClient` cannot be combined with a configured store because its immutable trust
policy cannot be overwritten. Result transport uses independent PEM credentials.
`httpExecutorThreads(n)` sets a positive owned HTTP executor size independent of
failover endpoint count. Combining it with a supplied shared `HttpClient` is
rejected instead of ignoring the executor configuration.
Closing seals HTTP admission and refuses to retire an executor while a real request
is active; retry after the request exits. JDK 17 exposes no HTTP socket close/drain
API, so executor termination must not be presented as a physical network receipt.
Query cancellation rejects HTTP authentication/authorization/server errors and
malformed or conflicting replies. Logical outcomes require the exact requested
`query_id`, boolean `cancelled` and outcome to match the service's 200/202/404
contract. `CANCEL_ACCEPTED`, `ALREADY_TERMINAL` and `NOT_FOUND` are not physical
execution or network-drain evidence; even a 404 from an unrelated proxy is rejected.

## Java SDK materialization metadata

Use `client.catalogMetadata().listMaterializations(timeout)` to stream the
existing [`SHOW MATERIALIZATIONS` SQL result](../../architecture/query-optimization.md).
Its 33 named columns include publication, refresh-attempt, and schedule metadata
for visible materializations, including unpublished objects. The SDK validates the
declared SQL types and preserves nulls; listing does not request a refresh or
observe source freshness.

```java
try (var rows = client.catalogMetadata().listMaterializations(java.time.Duration.ofSeconds(30))) {
    while (rows.next()) {
        var status = rows.row();
        System.out.println(status.value("name") + ": " + status.value("published_readable"));
    }
    rows.awaitDrained();
}
```

## Java SDK Stage import lifecycle

The Java REST SDK exposes the existing public Stage-to-managed-FILE job
operations through `client.stageImports()`. Supply one caller-retained
import UUID, the exact logical Stage and managed destination table IDs,
and one typed selection of bounded distinct relative object paths. No provider URLs,
credentials, or direct object reads are required by this control-plane API.

```java
var stage = client.stageImports();
var request = new StageImportRequest(importId, stageId, destinationTableId,
        StageSourceSelection.discoverCurrent(List.of("images/first.jpg", "documents/first.txt")));
var submitted = stage.submitImport(request);
var progress = stage.status(submitted.importId());
var terminal = stage.await(submitted.importId(), Duration.ofMinutes(10));
```

To require previously observed exact source revisions, use the same request
with `StageSourceSelection.expectedExact`:

```java
var exactSelection = StageSourceSelection.expectedExact(List.of(
        new StageSourceSelection.Source("images/first.jpg", immutableVersionId, sizeBytes)));
var exactRequest = new StageImportRequest(importId, stageId, destinationTableId, exactSelection);
```

Use the actual FILE stat immutable version ID and exact size, never a provider
version hint or current-path substitution. Current discovery has no assertion
of an earlier revision; exact selection must match each assertion before
positive discovery is accepted. Both modes use the same canonical request
and cannot be mixed. Source paths are ordered canonically and duplicates are
rejected. The selection type is in `org.pangrova.common.file`.

These request and receipt types live in `org.pangrova.common.client.stage`. Submission and
cancellation are one-shot SDK HTTP operations; retain the exact intent UUID
and request for explicit recovery after an uncertain response.
`stage.cancel(id)` requests cancellation and returns current job state, not
physical-drain proof. Only `PUBLISHED`, `ABORTED`, and `FAILED` are terminal;
inspect the actual outcome instead of treating all terminal jobs as success.
A wait uses one monotonic deadline, does not implicitly cancel, and propagates
HTTP/protocol errors rather than inventing success. The facade borrows the
existing REST client and its authentication, TLS and lifetime; it has no
independent transport or storage authority. This does not qualify new
connector or provider transfer paths.

The same facade exposes the bounded positive source observations. A single
`sourcePage(id)` requests at most 64 entries; `sourcePage(id, offset, limit)`
allows explicit continuation with a maximum limit of 128.
`stage.sources(id, pageSize)` returns a lazy iterable holding one page at a
time. It checks the immutable requested count, contiguous ordinals, exact
continuation, logical path order, and non-regressing positive job evidence.
Stopping iteration early creates no additional request. Pages are current
authorized observations, not a frozen cross-page snapshot or access grants;
progress may legitimately advance between page reads. A verified source is
not a published job, and the response never authorizes reading media bytes.

## Java SDK versioned Blob reads

Use an open `PangrovaRestClient` with the required result transport credentials.
The last two coordinates are the exact table version and stable row ID.
Resolution uses the catalog's `read_blob` procedure and fetches only a descriptor.
An [enrolled OSS reader](../connectors/lance.md#reading-a-sealed-oss-publication)
accepts only the current sealed version. Each window verifies that same
version, so a concurrent append may terminate a read.

```java
var value = client.mediaRef("lake_lance", "sales", "assets", "payload", 5, 4,
        java.util.Map.of(), java.time.Duration.ofSeconds(30));
if (value.isPresent() && value.get().size() >= 3) {
    var media = value.get();
    byte[] selected = media.readAt(1, 2);
    try (var channel = media.open()) {
        channel.position(media.size() - 3);
        var tail = java.nio.ByteBuffer.allocate(3);
        while (tail.hasRemaining() && channel.read(tail) != -1) {}
    }
}
```

An empty optional denotes SQL NULL. A present empty Blob reports zero bytes.
Each range checks the manifest SHA-256 and size. Offsets start at zero.
A single `readAt` accepts up to 65,536 bytes. Each channel has an independent
position, borrows the same client and fetches at most one window per read.
Session properties are captured at resolution. The timeout applies separately
to each descriptor or range query. See [managed Blob storage](../connectors/lance.md#managed-blob-v2-on-s3).

## Java SDK streaming FILE reads

Close each FILE scope after use. Closing its owning REST client seals new
admissions and closes remaining FILE scopes, including active range readers
and seekable channels. If cleanup fails, retain the owner and retry close
after pending operations have exited.

The Java client reads named Stage and Volume objects through the existing
Coordinator authorization and the signed Worker FILE data plane. Configure the
reachable Worker HTTPS origins explicitly. Worker trust is independent of REST
trust; supply a separate PEM CA path through `FileTransportConfig` when using a
private deployment CA. The Worker client does not forward Coordinator
credentials, use ambient proxies, follow redirects, or access provider keys.

```java
import org.pangrova.client.http.FileTransportConfig;
import org.pangrova.client.http.enums.FileSpaceKind;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.file.FileSpace;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;

var policy = FileTransportConfig.secure(Set.of(URI.create("https://worker.example:8443")));
try (var files = client.files(policy)) {
    var space = new FileSpace(FileSpaceKind.STAGE, "lake", "raw", "media");
    var location = new FileLocation(space, "images/example.jpg");
    var version = files.stat(location); // fresh HEAD; requires a real current version
    var page = files.listPage(space, "images", null, 128);
    long end = Math.min(version.size(), 64L * 1024 * 1024);
    try (var reader = files.openRange(version, 0, end);
         var output = Files.newOutputStream(Path.of("example.part"))) {
        reader.transferTo(output);
    }
}
```

`metadata(location)` returns current provider metadata even if a version is
unavailable. `stat(location)` requires a real current conditional-read version;
`FileStat.immutableVersionId()` is separately optional and must not be inferred
from an ETag or a generic provider version. Listing pages use exact opaque
continuations, bounded page size, and live observations rather than a snapshot.

Each range is half-open, checked against the observed size, and requests a fresh
authorized read. A changed current object fails the precondition; this API
does not read arbitrary historical versions or silently restat/replay partial
transfers. For very large files, use the same observed version and an application-owned
`FileRangeCheckpoint`. Its JSON encoding is the same as the Python SDK's
`FileRangeCheckpoint.to_dict()`: only the logical location, current version,
size, optional ETag/content type, original range and confirmed next offset.
It contains no provider URL, access grant, or fabricated metadata.

```java
import org.pangrova.client.http.file.FileRangeCheckpoint;

import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

// Inside the FILE facade scope, using its previously observed version.
var checkpoint = FileRangeCheckpoint.begin(version);
try (var channel = FileChannel.open(Path.of("example.part"),
        StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
    var output = Channels.newOutputStream(channel);
    while (!checkpoint.complete()) {
        var window = checkpoint.nextWindow(64L * 1024 * 1024).orElseThrow();
        try (var reader = files.openCheckpoint(checkpoint, 64L * 1024 * 1024).orElseThrow()) {
            reader.transferTo(output);
        }
        channel.force(true); // confirm the destination before advancing
        checkpoint = checkpoint.advance(window.start(), window.stop());
        var persisted = checkpoint.toJson(); // durably replace the application's checkpoint state
    }
}
```

Restore with `FileRangeCheckpoint.fromJson(persisted)`. The application must
durably retain the checkpoint (for example, write a temporary state file, fsync,
and atomically replace it), verify the destination's committed length, and
position its output at the confirmed offset before resuming. Read completion
does not advance the immutable checkpoint automatically. A complete checkpoint
opens no grant or Worker request. The reader accepts caller-owned buffers and caps each read;
`transferTo` uses one bounded buffer, never accumulates the file, and does not
close the caller's destination. The configured timeout and signed grant expiry
bound a read; a stalled body is closed rather than waiting indefinitely.
Close each reader on early stop and close the FILE facade before its borrowed
REST owner. The facade owns its independent Worker transport and active ranges.

For range-aware Java consumers, open a standard read-only
`SeekableByteChannel`. It does not materialize the object or expose Worker
grants:

```java
try (var channel = files.openSeekable(version, 1024 * 1024, 256 * 1024)) {
    channel.position(knownMediaOffset); // signed 64-bit offset; no request yet
    var buffer = ByteBuffer.allocate(256 * 1024);
    int count = channel.read(buffer);
}
```

The adapter holds one aligned cache window, at most 8 MiB, and caps each read
into the caller's buffer; standard channel reads may return fewer bytes than
the requested capacity. A newly needed window is conditionally read against
the same observed current version. EOF, seeking and cached reads make no new
request. A failed window cannot advance the cursor or substitute a changed
version. Close the channel to release its cache and active range; closing the
parent FILE facade also invalidates its channels.

## Java SDK streaming FILE upload

Use `putFile` for one complete binary Stage or Volume object of known length,
including an empty object, up to 5 GiB. The SDK streams the local source through
bounded buffers and sends one signed Worker request with the exact declared
length and `application/octet-stream` content type. It never forwards
Coordinator credentials, accumulates the file, or silently replays a write.

```java
var path = Path.of("images/example.jpg");
try (var files = client.files(policy)) {
    var version = files.putFile(location, path, Files.size(path));
    try (var reader = files.openRange(version)) {
        reader.transferTo(destination);
    }
}
```

The overload accepting a `SeekableByteChannel` transfers ownership to the SDK;
the channel must start at position zero, have exactly the declared size, stay
unchanged, and support closing a pending read. The SDK closes it on any outcome.
The returned version comes from the completed upload receipt, not a later HEAD.
A failed, cancelled, malformed or timed-out receipt is inconclusive: the object
may already have committed. Reconcile actual object evidence before deciding
whether to submit a new mutation. Closing the FILE facade cancels its active
request and closes its source; cancellation does not prove rollback.

### Multipart uploads with durable source evidence

Use explicit multipart for nonempty objects requiring multiple upload parts
or a caller-selected MIME type. The current Worker advertises a 64 MiB part
size, at most 10,000 parts. The part count and total length are validated;
file bytes are always read in the configured bounded chunks (at most 8 MiB),
not buffered as an entire part or file. The session has its own absolute
expiry and every operation obtains a fresh signed write grant.

```java
// persist implements org.pangrova.client.http.MultipartReceiptWriter:
// atomically write and fsync
// the supplied receipt in application-owned private durable storage.
var source = Path.of("media/sample.wav");
var receipt = files.beginUpload(location, Files.size(source), "audio/wav");
persist.write(receipt); // preserve the returned opaque token immediately
receipt = files.bindUploadSource(receipt, source, persist);
while (receipt.acceptedBytes() < receipt.totalBytes()) {
    receipt = files.uploadNextPart(receipt, source, persist);
}
var version = files.completeUpload(receipt, persist);
```

The source-binding scan is bounded and computes the whole and each exact
part's SHA-256 before any part request. This is local source evidence, not a
provider-confirmed digest. Each upload part independently verifies its actual
streamed bytes before recording the accepted part. The path overload reopens
at the confirmed offset; channel overloads transfer ownership and close their
source on each call. Keep the local data unchanged across calls.

`org.pangrova.client.http.file.MultipartReceipt` provides `toJson()` and
`fromJson()`, sharing the exact current Python SDK receipt encoding, including the explicit nullable `sourceManifest` at
new-session state and mandatory per-part source digests after binding. The
receipt contains a sensitive upload token; never log or expose it. One
application owns the session and serializes its mutations; the receipt is
not server status or a cross-process concurrency lock. Restore the last
atomically persisted receipt before resuming, and preserve the completed
`FileVersion` separately when the final upload returns successfully.

The SDK records mutation intent before sending each part/completion and
records a validated part acknowledgement before proceeding. A
`org.pangrova.client.http.exception.MultipartOutcomeUncertain` carries the
attempted receipt. Do not replay an uncertain part or completion. Explicit abort is available before completion
was attempted, including an uncertain part; an attempted completion must be
reconciled from actual object/provider evidence. A local digest or current
path and length alone does not prove that this multipart transaction committed.

### Exact-version deletion and explicit delivery URLs

`files.delete(version)` requires a previously observed exact `FileVersion`.
It obtains a fresh authorized delete grant and succeeds only on the Worker’s
actual `204 No Content` acknowledgement. A missing object, unknown outcome,
failed precondition, or other service error is not success and is never
silently replayed. The operation targets the observed data version; it is
not a promise that the logical key and all earlier versions disappeared, nor
is it the engine's physical garbage collection protocol.

For a Stage, `files.stageUrl(location)` returns a stable authenticated link
at the same Coordinator, requiring authorization on every subsequent access.
The SDK does not follow this link or promise historical-version retention.

When the storage provider supports presigning, explicitly request one
bearer delivery receipt:

```java
import org.pangrova.client.http.enums.ProviderUrlMode;

var signed = files.presign(location, ProviderUrlMode.READ, 30);
// signed.uri() is sensitive bearer material; do not log or share it unintentionally.
var expiry = signed.expiresAt();
```

The SDK validates the path, read/write mode, HTTPS URL and actual expiry;
it never sends Coordinator credentials to or follows the provider URL.
A requested lifetime is an upper bound, not a guaranteed duration. The
current S3 adapter implements provider presigning; Local and OSS currently
return an unsupported-storage error through this existing route. No
synthetic URL or successful receipt is returned for those backends.

## Versioned Dataset reads

Dataset lifecycle SQL creates a logical version with an explicit read strategy.
See [Dataset SQL](../../sql-reference/versioning.md#dataset-versions). A completed
MATERIALIZED PUBLISH statement is a submission acknowledgement, not a published
artifact manifest. SNAPSHOT publication establishes retained logical identity
without an export job. In either case, inspect the authoritative state before
reading. The following routes require a Coordinator with durable
Dataset and tenant authorization services. All require the authenticated owning
principal and current tenant, resource and publication authorization.

| Method | Route | Result |
| --- | --- | --- |
| GET | `/v1/training-datasets/{catalog}/{schema}/{name}/versions/{version}` | Exact version metadata and state |
| POST | `/v1/training-datasets/{catalog}/{schema}/{name}/versions/{version}/open-snapshot` | Ordinary authorized snapshot query and Flight endpoint |
| POST | `/v1/training-datasets/{catalog}/{schema}/{name}/versions/{version}/blob-window` | One bounded media window from a qualified singleton Lance S3 snapshot |
| POST | `/v1/training-datasets/{catalog}/{schema}/{name}/versions/{version}/blob-flight` | Direct binary Flight result from an independently qualified Worker |
| POST | `/v1/training-datasets/{catalog}/{schema}/{name}/versions/{version}/physical-members` | One page of immutable member starts for a qualified snapshot |
| POST | `/v1/training-datasets/{catalog}/{schema}/{name}/versions/{version}/physical-page` | Admitted member page at an exact physical position with an ordered projection |
| POST | `/v1/training-datasets/next-page` | Authorized bounded prefix of an immutable materialized range |
| POST | `/v1/training-datasets/open-range` | One authorized immutable range and signed Worker endpoint |
| DELETE | `/v1/training-datasets/reads/{readId}` | 204 close/cancel intent; not physical drain evidence |

Version metadata contains `catalog`, `schema`, `name`, positive `version`,
`state`, `generation`, `manifestSha256`, `schemaSha256`, ordered `columns`,
`splitRowCounts`, `orderVersion`, `epoch`, `retentionUntilEpochMs`, `jobId`,
`readStrategy`, `readCapability` and the nonempty canonical `sourceVersions`
list of logical source IDs, formats and opaque source snapshots. Manifest fields
are populated when a durable publication exists. Only an unexpired `PUBLISHED`
version may be considered for a new read; actual admission reauthorizes it.

When status advertises `physicalRead`, use `physicalMembers(status, after,
limit, timeout)` for metadata discovery. Start with null and continue
with the returned cursor, up to 256 starts per call. The Java SDK method
`exportPhysicalPageArrowIpc(status, checkpoint, columns, maxRows, draft, timeout)`
opens the existing physical read and checks every member-local locator before
writing application columns. It returns a `PhysicalPageCandidate` only after
terminal success and accepted close. The caller owns the draft and must
confirm it together with its candidate checkpoint. A full page can require
a final empty page to establish exhaustion. See the [physical CLI workflow](cli.md#discover-and-resume-physical-snapshot-members).

The Java REST SDK exposes this exact observation through the existing
authenticated client owner:

```java
import org.pangrova.common.client.dataset.DatasetVersionId;

var status = client.trainingDatasets().versionStatus(
        new DatasetVersionId("lakehouse", "training", "samples", 7));
System.out.println(status.state());
System.out.println(status.sourceVersions());
```

The response is a detached immutable status, including pending, failed and
retired versions. The bounded GET never opens a read lease or follows a
Worker endpoint; it does not infer a row count for a logical snapshot or
claim read authority from publication alone.

For a published, unexpired **materialized** version, the typed Java SDK also
discovers a nonempty bounded prefix without opening a read:

```java
import org.pangrova.common.client.dataset.DatasetRangeRequest;

var request = new DatasetRangeRequest(status, 0, Math.min(status.rowCount(), 1000),
        java.util.List.of("id"));
var page = client.trainingDatasets().nextPage(request);
System.out.println(page.request().stop());
System.out.println(page.fullObjectBytes());
```

Use this only when the materialized version contains at least one row and the
requested columns exist. The returned range is the next contiguous immutable
prefix, with up to 256 referenced objects and 64 MiB of full referenced object
bytes, not the bytes of a projected Arrow batch. The SDK checks the exact
range echo, retention timestamp and counters in one bounded request; it does
not retry the observation, follow object paths or acquire a read lease.
To plan all pages of the logical range under a single deadline, use the
single-consumer lazy metadata iterator (the same planner used internally by
the logical-range row cursor and Arrow IPC exporter):

```java
var pages = client.trainingDatasets().iteratePages(
        request, java.time.Duration.ofMinutes(5));
while (pages.hasNext()) {
    var planned = pages.next();
    System.out.println(planned.request().start() + ":" + planned.request().stop());
    System.out.println(planned.fullObjectBytes());
}
```

Only `next()` makes a metadata request; no data stream or read lease is
opened, and planning does not acknowledge application consumption.
Actual data reads remain a separate operation. Use the returned exact page
to open one bounded row cursor:

```java
try (var cursor = client.trainingDatasets().openRange(
        page.request(), java.time.Duration.ofMinutes(5))) {
    while (cursor.next()) {
        System.out.println(cursor.value(0));
    }
    var completion = cursor.completion().orElseThrow();
    System.out.println(completion.drained());
}
```

For a published logical snapshot, use
`client.trainingDatasets().openSnapshot(status, timeout)` instead. It streams
the complete defined projection without promising a row count, ordinal
range, or resume position. The Java SDK borrows its existing Flight result
transport and retains a bounded current batch, plus the final detached
materialized row until actual EOF and live FINISHED are confirmed. The read
cursor must be closed before its REST client. Admission, live status and
close stay on the original admitting Coordinator; an uncertain admission
or close is not replayed. Successful completion includes the actual accepted
close intent and the independently observed drain flag, not an inferred
physical drain. Application consumption and checkpoint advancement remain
the caller's responsibility.

For a complete nonempty logical materialized range, an application can also
stream all its pages into one native Arrow IPC draft without decoding Java
rows or collecting an Arrow Table:

```java
try (var draft = java.nio.channels.FileChannel.open(
        java.nio.file.Path.of("dataset.arrow.draft"),
        java.nio.file.StandardOpenOption.CREATE_NEW, java.nio.file.StandardOpenOption.WRITE)) {
    long rows = client.trainingDatasets().exportLogicalRangeArrowIpc(
            request, draft, java.time.Duration.ofMinutes(5));
    draft.force(true);
    System.out.println(rows);
}
// Publish the caller-owned draft only after successful export and file close.
```

The SDK keeps one reusable Arrow writer/schema and bounded native result
buffers. Each exact admitted page reaches terminal FINISHED and accepted
close before the next plan. Dictionary values, nulls, and field/schema
metadata are preserved across pages. To plan and stream one contiguous
prefix under a shared deadline, call
`exportNextPageArrowIpc(remaining, draft, timeout)`. Its returned
`DatasetPage.request()` identifies the actual half-open interval.
The [CLI page command](cli.md#resume-one-materialized-page-at-a-time)
uses this path and saves a separate candidate checkpoint. To export only
an already planned page, use
`exportRangeArrowIpc(page.request(), draft, timeout)`; a logical snapshot uses
`exportSnapshotArrowIpc(status, draft, timeout)` and reports only observed rows.
These methods do not close the output or commit an application checkpoint.
Discard an unpublished draft whenever reading, writing or completing its
read lifecycle fails.

| Strategy | Capability | Published manifest | Physical fields |
| --- | --- | --- | --- |
| `SNAPSHOT` | `SNAPSHOT_SQL` | Logical source, selection, schema, policy and retention identity | `generation`, `splitRowCounts`, `orderVersion`, `epoch`, `jobId` have no value |
| `MATERIALIZED` | `MATERIALIZED_RANGE` | Exact immutable output manifest | Generation, row counts, order, epoch and export job identity |


### Inspect retained event progress

`GET /v1/training-datasets/retained-history/sources/{stream}/progress`
takes the stream as one URL-encoded path segment. Use the same authenticated
client as for [retained event history](../../sql-reference/streaming.md).
A successful read returns the latest nonempty committed batch visible to
the caller. A trailing control-only commit leaves that batch selected. HTTP
404 indicates that no readable batch is available.

```java
var progress = client.trainingDatasets().retainedHistoryProgress("orders_stream");
var executionId = progress.source().originalCommitExecutionId();
```

The JSON object has seven fields. `source` contains `stream`, `catalog`,
`schema`, `table`, `baseSnapshotId` and `originalCommitExecutionId`.
`committedRows`, `committedStages` and `committedBytes` count only that
batch. `baseVersion` and `baseRowCount` describe the current Lance base.

| Original `source.baseSnapshotId` | `baseVersion` | `baseRowCount` | `mergedIntoVersion` |
| --- | --- | --- | --- |
| 2 | 2 | 0 | `null` |
| 2 | 3 | Rows in the merged single stage | 3 |
| 3 | 3 | Rows already in the base | `null` |

The read neither pins the batch nor starts a merge. Save the original
execution ID to enroll this batch independently of later commits.

### Read retained Blob bytes

Use the Dataset version's `manifestSha256`, the directly projected Blob column,
the source's stable `rowId` (not a Dataset page ordinal), and a byte `offset` and
`length`. Each POST to the version's `blob-window` is a separate request under
the current caller's authorization. It reads at most 65,536 bytes without
exposing a storage path or credential. Declare the projected field as
`ROW(data VARBINARY, uri VARCHAR)` in the singleton snapshot's `schema` object.
The planner checks the child names and types, not just the outer ROW.
The S3 route requires both public singleton and public S3 Blob qualification.
OSS is not a production-qualified Dataset Blob route. OSS implementation
testing requires an independently signed public REST role, the original retained
OSS source, and the matching enrolled Worker. Private qualification and
table-level media reads do not grant public Dataset access.

The JSON result echoes `manifestSha256` and includes `sourceManifestSha256`,
`isNull`, `sizeBytes`, and `dataBase64`. Use offset and length zero to check
the whole cell's size without downloading payload bytes. NULL returns null
size and bytes. An empty, non-NULL cell has size zero and an empty encoded
string. Invalid ranges fail instead of returning a partial window. Combine
windows only when both manifest identifiers agree.

For a direct binary result, send the same five fields to `blob-flight`. In
addition to the public singleton Lance S3 Blob qualifications, this route
requires a separately qualified Worker. An OSS test deployment also needs
its own signed public Flight role; neither OSS REST nor S3 Flight qualification
opens it. The Coordinator returns `manifestSha256`, `readId`, `resultEndpoint`,
and `admissionDeadlineEpochMs` in the same shape as a snapshot admission.
The bytes are delivered by the Worker, not through the REST response.

The Flight result is exactly one row with two required 32-byte binary values
(`manifest_sha256` and `source_manifest_sha256`), then nullable BIGINT
`size_bytes` and nullable binary `data`. NULL cells have null size and data;
an empty non-NULL window has a zero-length binary value. Finish consuming the
stream and confirm the originating Coordinator's FINISHED status and accepted
read close before using the result. Closing early requests cancellation; it
does not prove physical drain. Do not fall back to REST on a failed Flight read.

The Java SDK validates the binary schema before returning a cursor. For one
detached result after confirmed physical drain, use
`client.trainingDatasets().readBlobWindowFlight(status, window, timeout)`.
The Python SDK's `pangrova.dataset_blob.read_dataset_blob_window_flight`
returns the same detached window using the optional Arrow dependency. Both
detached operations verify the originating query's actual physical drain
within the original admission and operation deadline. A close intent is not
enough; the generic streaming cursor still exposes its observed completion
flag rather than inferring physical drain.

### Ordinary snapshot read

Send exactly this body to the version-specific `open-snapshot` route:

```json
{ "manifestSha256": "<exact published logical SHA-256>" }
```

The response contains `manifestSha256`, `readId` (the normal query ID),
`resultEndpoint` (the ordinary Flight endpoint), and
`admissionDeadlineEpochMs`. The client must stop delivery by that deadline;
it is not a guarantee that Workers have drained. The server reauthorizes the
current owner, validates the immutable source and plan, and runs the complete
published projection through ordinary query execution. No client projection,
ordinal range, epoch or cursor is accepted. Query status at the originating
ingress must confirm FINISHED after consuming the stream; EOF alone does not
prove success. If status cannot be confirmed, fail the read rather than silently
retrying it. Close through the common read DELETE route. The source remains
held until normal execution retirement proves all participants are drained.
Snapshot mode exposes no count, stable row order, or resumable position.
Reopening is a new authorized query beginning at the start of the same logical
version. With a published multi-source SNAPSHOT, the same manifest selects
every enrolled table at its respective original snapshot. Opening the read
requires current SELECT on each source and a valid retention owner for each.

### Materialized range reads

The materialized wire contract retains split `all`, epoch 0 and order version
`artifact-manifest-order-v1` as fixed compatibility values, not a training
policy or schedule.

Submit the exact manifest identity and a nonempty half-open global ordinal
interval, with a unique ordered column projection:

```json
{
  "catalog": "lake",
  "schema": "training",
  "name": "samples",
  "version": 7,
  "manifestSha256": "<exact published SHA-256>",
  "split": "all",
  "epoch": 0,
  "orderVersion": "artifact-manifest-order-v1",
  "start": 0,
  "stop": 128,
  "columns": ["feature", "label"]
}
```

For large logical intervals, submit this same request first to
`/v1/training-datasets/next-page`. Its response contains only an exact
`range` echo of the request, `pageStop` (exclusive global row ordinal),
`fullObjectBytes`, and `objectCount`. A nonempty page is the maximal contiguous
prefix under both bounds: at most 64 MiB of full referenced immutable object
bytes and at most 256 objects. Even partially selected objects are charged
their full bytes because the Worker must verify their checksums. A page may
end before the requested stop; it is never allowed to skip rows or change
projection/order. Empty versions have no nonempty read to open.

Open exactly the returned half-open interval using `/open-range`, replacing only
`stop` with `pageStop`; after complete acknowledged consumption, advance
`start` to that global row ordinal and discover the next page. An oversized
open is rejected before Worker dispatch, never silently truncated. Discovery
creates no lease, ticket, or storage grant. Both discovery and each open
independently reauthorize the current owner, manifest, retention and storage
authority and verify immutable manifest metadata. The server does not expose
object locations or issue an unbounded manifest segment list. Publication
atomically validates and indexes the complete canonical manifest. Each
operation uses a bounded row-offset seek and verifies the selected immutable
object receipts and contiguous range against the exact publication proof.
The page limits are admission and metadata-work bounds, not a latency SLA.
An old oversized object cannot be read as a partial-byte page.

The actual admitted Worker must independently advertise the Native-configured
immutable artifact cache capacity and exact cache/materializer and tabular
export capabilities. Zero/unadvertised or insufficient capacity cannot qualify.
The configured capacity is a ceiling, not free cache space or a reservation;
the Worker still enforces its exact resource grant, physical cache pinning and
concurrent admission.

The successful open response contains an exact `range` echo, `readId` (the
actual query execution ID), `resultEndpoint` (host, port, protocol and opaque
signed Flight ticket), and `expiresAtEpochMs`. The expiry is bounded by the
request's actual execution owner lease, configured task deadline and version
retention; no automatic ticket renewals or replays. The Coordinator derives
object ranges from verified immutable export metadata, not paths supplied by
clients, and the Worker enforces the exact storage authority and version
receipts. It uses one Native direct-result task and requires a configured
immutable artifact cache, sufficient capacity for the selected whole objects,
and the ordinary Worker admission budget. The Coordinator checks the current
Native cache capability; exact cache capacity is enforced on the Worker.

A range is not visible until normal query/tenant admission, exact Worker
issuance, durable read-lease preparation and a real authenticated Worker
acknowledgement have succeeded. An explicit close is idempotent and can be
sent through a different Coordinator; the execution owner observes durable
close intent and cancels the exact query. Closing or expiring a ticket is
never evidence of physical release. Normal and recovered exact Worker drain
receipts settle the durable read lease before reclamation can advance.
The client is documented in [Python Dataset reads](python-training.md),
with a distinct [live acceptance procedure](python-acceptance.md).

### Stage import source observations

When the Stage import runtime is explicitly enabled, read the submitting
principal's current authorized progress without accessing media:

```http
GET /v1/stage-imports/{importId}/sources?offset=0&limit=64
```

Responses include the existing job `status`, zero-based `offset`,
`nextOffset` (null at the end), and the bounded source observations
(`relativePath`, `ordinal`, `phase` and positive identity/content metadata).
The default page contains 64 sources, with a maximum of 128. Requested names
are immutable across pages; observed progress can advance between requests.
Neither a prepared source nor cancellation intent is proof of publication
or physical cleanup. Content SHA-256 and MIME are only reported after
governed FILE verification. The response contains no provider URI, raw
version, grant or bearer, and does not open media or take an execution lease.

See [Stage import metadata progress](../catalogs/volumes-stages-files.md#stage-import-metadata-progress)
for exact phase/field semantics and the qualification boundary.

## Troubleshooting

| Issue | Cause | Fix |
|-------|-------|-----|
| `Connection refused` | Coordinator not running or wrong host/port | Verify with `curl http://host:port/v1/health` |
| `SQLException: query field is required` | Empty query string | Ensure query is not null or blank |
| `SSL handshake failed` | Wrong trust roots, missing client certificate, or hostname mismatch | REST HTTPS uses `sslTrustStore`/`sslTrustStorePassword`; result transport uses independent PEM `ResultTransportSecurity` trust roots and a paired client certificate/key for mutual TLS |
| Slow first query | Possible JVM warmup, cold caches, Native initialization, or storage latency | Inspect the query profile and logs; do not assume subsequent queries will be faster |
| `Query not found` after submit | Query was removed or results are no longer available | Inspect query status and result authorization deadline; Worker terminal retention does not extend either |


## Java native catalog metadata

The Java HTTP SDK exposes connector-neutral native SQL catalog queries through
`client.catalogMetadata()`. This is distinct from the open-catalog REST
interop API. Results follow the submitting identity and existing SQL authority;
there is no additional provider routing or credential handling.

```java
try (var tables = client.catalogMetadata().listTables(
        List.of("lake"), "raw%", "%", Duration.ofSeconds(30))) {
    while (tables.next()) {
        var table = tables.row();
        System.out.println(table.namespace() + "." + table.name());
    }
    // Complete only after all observed child queries consumed results and drained.
    if (!tables.complete()) throw new IllegalStateException("Incomplete catalog listing");
}
```

Use `listCatalogs`, `listSchemas`, `listTables`, `describeTable`,
`describeTableExtended`, `listColumns`, and `describeCatalog` for typed native
metadata. Name patterns use case-sensitive JDBC percent, underscore, and
backslash-escape semantics. Names and rows retain their actual native query
identity and order. Extended column metadata includes nullable MANAGED or
EXTERNAL FILE ownership; it does not fabricate a declaration for ordinary
columns.

Single-query metadata cursors yield detached typed rows within the underlying
bounded Flight transport. EOF is not success until the actual terminal query
status is FINISHED. `completion()` retains that evidence; `awaitDrained()`
requires actual physical drain within the original observation budget.
Closing an abandoned owned metadata cursor releases its Flight stream and
requests query cancellation once; an uncertain outcome is not replayed or
reported as drained. Detached query-job control remains separately explicit.

Catalog-wide table listing builds only a bounded unique schema-name manifest
(defaults: at most 4096 names and 16 MiB of UTF-8 names; callers may lower the
limits with `TableScanOptions`). It consumes and actually drains the schema
query before issuing any table query, then processes table queries sequentially
with actual drain between them. No two query slots are required, no spill is
hidden, and table rows are not buffered as a complete list. Exceeding the
manifest bound fails explicitly; select an exact schema instead. This is live
metadata traversal, not a cross-query snapshot.


Native file-space discovery also supports typed `listViews`, `listStages`,
`listVolumes`, `describeStage` and `describeVolume`. The Stage and Volume
contracts retain their own declared INTERNAL/MANAGED/EXTERNAL types and
Stage directory status. Native descriptions include observed creation and
update times; they are not object versions. An external location is the
declared structural storage URI, not a signed URL or a permission to access
the provider. These metadata methods do not follow the location.

Use `listSnapshots`, `listDataFiles`, `listManifests`, and `listPartitions` for
connector-native metadata. The format determines whether a relation exists
and the actual schema it exposes. A `CatalogMetadataRow` contains its real
column descriptors and detached typed values, including SQL nulls. The
cursor's `columns()` is available before reading rows, including an empty
result; no fields are fabricated to make different formats look alike.

```java
try (var snapshots = client.catalogMetadata().listSnapshots(
        new MetadataTableIdentifier(List.of("lake", "raw"), "items"),
        Duration.ofSeconds(30))) {
    System.out.println(snapshots.columns());
    while (snapshots.next()) {
        var row = snapshots.row();
        System.out.println(row.values());
    }
    snapshots.awaitDrained();
}
```

`listTableControls` returns the stable native table ownership, version and
statistics schema, including nullable metadata and 64-bit revision/statistics
values. An uncollected statistic remains the native `-1` sentinel.

`listStreams` and `describeStream` expose only the declared public stream
metadata and observed lifecycle state. For event streams, inspect
`row.value("target_kind")` and `row.value("event_worker_capacity")` on
the [description row](../../sql-reference/streaming.md#describe-stream).
Worker capacity is sampled for the requesting tenant. Provider configuration
and private runtime diagnostics stay on the Coordinator. `listIndexes`
returns actual native index descriptors, including the 32-bit generation
field. `listSemanticViews` submits `SHOW SEMANTIC VIEWS` using the session
namespace or a supplied schema or catalog/schema sequence. Its ten columns
retain 64-bit versions and publication epochs, boolean activity and SQL null
for an unpublished active version. `listEmbeddingModels` submits the existing
`SHOW EMBEDDING MODELS` and validates its eight public columns, including
32-bit dimension, batch size and version. Both validate the exact schema even
when no rows are visible. `listBranches` and `listTags` retain their connector-defined native
schemas. Unavailable relations are reported by the actual query; the client
does not emulate them.

## Review an exact retained-media annotation

External review tools can record human actions with
`POST /v1/training-datasets/{catalog}/{schema}/{name}/versions/{version}/external-media/annotation-events`.
Use the same authenticated, TLS-protected Dataset connection as other metadata routes.
The action requires the original retained Dataset authority, its existing ALTER permission
and current access to the exact original Stage member. Do not share bearer credentials
between annotators and reviewers.

For an initial submission send these fields (replace every placeholder with the exact
observed identity or checksum):

```json
{
  "eventId": "1d121460-d041-4244-a27a-33c5407136b3",
  "annotationId": "eb14b672-d704-4af8-b107-3abde6cb66d8",
  "predecessor": null,
  "action": "SUBMIT",
  "annotationSha256": "<sha256 of the external annotation revision>",
  "target": {
    "manifestSha256": "<retained Dataset release sha256>",
    "mediaRootSha256": "<retained media proof root sha256>",
    "memberId": "cam",
    "offset": 4294967296,
    "length": 2,
    "taxonomySha256": "<external taxonomy sha256>"
  }
}
```

The absolute byte interval must be inside the original published member. To approve or
reject, an independently authenticated reviewer sends a new `eventId`, the original
target, checksum and `annotationId`, and the preceding event ID as `predecessor`.
`WITHDRAW` normally extends the exact current approved decision. To withdraw an
older approval, send its exact approval event UUID as `withdrawalOf`, the current
review head UUID as `predecessor`, and the original approved target and checksum.
Only `WITHDRAW` accepts `withdrawalOf`. This does not replace the current review
head or revoke a different approval. A new `SUBMIT` can follow a
decided revision only with a different annotation checksum. Retries must replay the original
event ID, body and identity. Competing actions against a superseded head are rejected.
The server records the authenticated actor and time; `actor` is not an accepted input.

No label bytes, object paths, or storage credentials are carried in the review request.
An approval or withdrawal changes the review journal, not an immutable published Dataset.
Read permissions are still evaluated on each use; review does not authorize raw media access.

To require an approval for a new derived publication, add a nonempty
`annotationApprovals` array to the existing `external_media_derivation` recipe.
Each item contains `annotationId`, the exact approval `eventId`, and
`annotationSha256`. All are for the recipe's original Dataset release and media
root. A SUBMIT or REJECT event, a withdrawn approval, an unrelated release, and a
different annotation checksum are rejected in the same transaction that
publishes the new proof root. An explicit withdrawal blocks subsequent delivery
from that approval's derived releases and their data descendants, without rewriting
their stored roots or making the unrelated original input unreadable. Ordinary
supersession is not withdrawal. A newly corrected release with an independent
approval can still be published and read.
