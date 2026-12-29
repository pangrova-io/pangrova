---
title: "Python SDK"
description: "Install the Python SDK for authenticated SQL, Arrow streaming and catalog discovery"
---

# Python SDK

The SDK uses the same public HTTP query API and Arrow Flight result stream as
the Java client. Query submission is `POST /v1/query/submit`; the negotiated
`api_version` capability is separate from the URL prefix. Both clients use
owner-bound query receipts. It does not invoke internal Worker
control endpoints.

## Install from source

Python 3.10 or later is required. Install the SDK and its optional Flight extra
from the repository root:

```bash
python -m pip install './pangrova-client/pangrova-client-python[arrow]'
```

The distribution is named `pangrova`. This source package does not imply that a
release is available on a public package index.

## Connect and stream SQL results

The repository includes `examples/python/pangrova-sdk.ipynb`, a runnable
notebook against a configured Coordinator.

Set `PANGROVA_URL` to the Coordinator origin (for example,
`https://coordinator.example.com:8080`) and obtain `PANGROVA_TOKEN` from the
deployment's configured identity provider.

```python
import os
from pangrova import Client

with Client(
    os.environ["PANGROVA_URL"],
    token=os.environ["PANGROVA_TOKEN"],
) as client:
    assert client.server_info()["api_version"] >= 2
    query = client.submit(
        "SELECT ? AS label, ? AS count",
        ["O'Reilly", 42],
    )
    print(query.query_id)
    with query.batches() as stream:
        print(stream.schema)
        for batch in stream:
            # Arrow RecordBatch, read incrementally rather than a whole table
            print(batch)
        assert stream.terminal_status.state == "FINISHED"
```

Use `username=` and `password=` instead of `token=` for Basic authentication.
Use HTTPS in authenticated deployments; local plaintext development requires
explicit `allow_insecure=True`. Configure `ca_file` for REST trust roots. Flight
uses independent PEM trust roots (`flight_ca_file`) and optional paired
`flight_certificate_file` and `flight_key_file` for mutual TLS. The SDK never
disables certificate or hostname verification and never forwards credentials to
an origin from a redirect or query receipt.

The Flight client follows the Coordinator’s `grpc` or `grpc+tls` result endpoint.
The ticket is opaque, encoded as UTF-8. REST authentication is sent to the
configured Coordinator, not to a Worker Flight endpoint. Plaintext Flight
requires explicit `allow_insecure=True`.

### Parameter values

The REST API accepts SQL text and session properties, not a server-side array
of bind values. This SDK renders positional `?` parameters as typed SQL
literals before submitting the request. It follows the canonical lexer for
single-quoted strings, double-quoted/backtick identifiers, doubled delimiters,
line comments and block comments. Markers inside quoted tokens/comments are
not bind parameters.

Supported value types are `None`, `bool`, `int`, finite `float` and `Decimal`,
`str`, `bytes`, `date`, timezone-naive `time` and `datetime`, `UUID`, and
explicitly typed `SqlArray`. Python integers
within signed BIGINT use the server's integer grammar; wider exact integers
that fit `DECIMAL(38,0)` use a decimal literal instead. Finite `Decimal`
values are checked for the server's maximum precision (38) and nonnegative
SQL scale before submission. Scale-zero decimal values use an explicit
exponent marker, so a wide value is never misparsed as BIGINT. Fractional
decimal values preserve their exact digits and scale, including scale 38.
The SQL planner still infers the result type of a small integral literal;
use `CAST(? AS DECIMAL(p,s))` if the declared DECIMAL type is required.
Temporal literals are always written with six fractional digits, because that
is the scale the engine stores: `TIME '12:30:00.000000'` rather than the
shorter text `isoformat()` would produce for a whole second. The digits sent
are the digits declared.

Neither client-side formatting nor this bound promises that arbitrary
arithmetic or approximate float coercions are supported by the server.

Use `SqlArray` when a bound value is an ordinary SQL ARRAY. Its element type
is explicit even for empty or entirely null arrays; nested `ARRAY(type)` uses
the same canonical SQL type syntax. Values are detached at construction.
For example:

```python
from pangrova import SqlArray

client.execute_update("INSERT INTO training VALUES (?, ?)", [
    SqlArray("VARCHAR", ["lake", None, "river "]),
    SqlArray("ARRAY(BIGINT)", [[10, 20], None, []]),
])
```

The element type is read through the engine's canonical type grammar, the same
vocabulary a result schema and `DESCRIBE` publish: `BOOLEAN`, `TINYINT`,
`SMALLINT`, `INTEGER`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL(p,s)`, `VARCHAR`
or `VARCHAR(n)`, `CHAR(n)`, `VARBINARY` or `VARBINARY(n)`, `BINARY(n)`, `DATE`,
`TIME[(p)]`, `TIMESTAMP[(p)]`, `UUID`, and nested `ARRAY(<element>)`. Vendor
spellings are refused instead of guessed, so `INT`, `STRING`, `NUMERIC` and
`DOUBLE PRECISION` raise rather than silently mapping onto a similar domain.
`REAL` is admitted as the SQL-standard spelling of this engine's 32-bit `FLOAT`.
`DECIMAL` always carries its precision and scale, and a bare temporal name
defaults to the stored scale, so `TIME` and `TIME(6)` render the same
`CAST(... AS TIME(6))`. An element value finer than its declared scale is
refused at construction rather than truncated by the engine.
Large media must continue through the governed FILE/Blob streaming path,
not inline SQL parameters. Timezone-aware temporal parameters are not
supported by the current typed SQL parameter contract. Unsupported types, out-of-range exact
numbers, missing or excess values, and unterminated quotes/comments fail
locally. Do not use a value parameter for an identifier, SQL operator, or
fragment. Session properties are explicit text-to-text mappings.

### Query and result lifecycle

- `query.status()`: current logical state, result disposition, version and
  physical drain flag.
- `query.wait("NEXT_VERSION")`: one bounded owner status observation using the
  same version and observer protocol as the Java client. If no previous live
  status has been observed, the call establishes the current version without
  suspending. Otherwise it can wait up to five seconds for a version change,
  subject to the HTTP and caller
  deadlines. The server may return the unchanged snapshot when that window
  expires. Compare `status.version` and `status.drained`; a terminal query may
  later publish physical release. A recovered, drained receipt has no live
  version and is returned as such.
- `query.wait("TERMINAL")`: logical completion;
  `query.wait("DRAINED")`: physical release evidence.
- `query.cancel()`: logical cancellation acknowledgement only.
- `query.receipt`: copy of original acceptance (contains sensitive route/result
  tickets). Save securely and use `client.resume_query(receipt)` to reconnect
  without issuing SQL again.
- `query.profile()` or `query.task_attempts()`: authenticated query diagnostics,
  including retained Native attempt snapshots. These are **not** Worker task
  management APIs.

A `Query` is a caller-owned handle; concurrent callers should use separate
handles, and a process must construct its own `Client`. Submission includes
an idempotency key and is never automatically replayed. To reconcile an
uncertain submission, supply the same explicit `idempotency_key` and identical
SQL/session properties, within the server's acceptance window. See the
[REST API](rest-api.md) for receipt expiry and recovery semantics.

A managed `Query` context closes its local result and requests logical
cancellation if the query is not known terminal. If cancellation was not
confirmed, `close()` raises; while the owning Client is open, explicitly call
`close()` again on that same Query to retry the existing cancellation. The
handle stays locally closed, never resubmits SQL, and does not prove physical
drain. An earlier observed stream cleanup failure remains visible rather than
being cleared by logical cancellation. After the Client closes, reconcile
through the saved receipt with a fresh authorized Client.

For streaming queries, `batches()` waits for a readable result or terminal
outcome, **not** terminal completion before opening the reader. It yields one
Arrow batch at a time and then confirms terminal success after actual EOF;
a late `FAILED` or `CANCELLED` outcome raises `QueryError`. Resultless queries
yield no batches. Closing early cancels the Flight read without reporting
query success; explicitly cancel the query if required. A recovered
`UNAVAILABLE` result cannot be reopened. A consumed or opened ticket is not
retried.

The SDK pulls one batch at a time and applies a gRPC inbound message bound
(`max_flight_message_bytes`, default 64 MiB plus 64 KiB framing, maximum
256 MiB plus 64 KiB matching the Native/Java wire ceiling) and decoded Arrow acceptance bounds
(`max_batch_bytes`, default 64 MiB retained buffers, and `max_batch_rows`,
default 65,536 rows). These are not a strict process memory/RSS or allocator
cap: decompression and Arrow/transport internals can allocate before decoded
batch validation. Keep server batch sizes and concurrency within the workload
memory budget. Do not accumulate batches in a list when a bounded consumer is
required.

Configure `query_timeout` (seconds) for a bounded status-and-Flight observation
horizon, including application pauses between batches, and `timeout` (seconds)
for blocking Coordinator HTTP socket operations. A socket timeout is not a
guaranteed process-wide wall-clock deadline for a slow response. The REST response size is limited by
`max_response_bytes` (16 MiB by default). The SDK retains no global pool of
Flight readers. Each stream has one consuming iterator. EOF or explicit close
releases the stream’s references to the Flight reader and client. The schema
and batches already returned remain usable. Closing the owning
Client can cancel an active blocked Flight read from another thread; a
concurrently opening reader is never delivered by a Client that already
closed. PyArrow 20 returns the reader only after DoGet receives the schema.
An opening call therefore remains subject to its original bounded Flight
deadline; a late reader is cancelled and released by the opening thread, not
by concurrently tearing down its native FlightClient. This is transport
ownership, not a general guarantee of concurrent session/Query mutation or
server-side query drain. A failed stream is closed; neither the query nor its ticket
is transparently retried. The caller may submit an explicitly new query or
use a saved receipt to observe its original outcome.

## Session defaults, health and execution

A Client can carry request-scoped defaults, like the CLI catalog/schema and
JDBC connection settings. Individual submissions can override them:

```python
with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"],
            catalog="lake", schema="analytics",
            session_properties={"timezone": "UTC", "locale": "en"}) as client:
    assert client.ping()                  # readiness, not SQL
    print(client.liveness())              # process liveness
    affected = client.execute_update("DELETE FROM events WHERE id = ?", [42])
    # None when the connector commit cannot prove how many rows the statement changed.
    print(affected)
```

Only server-supported session properties have an effect. Stateless `SET` is
unsupported; use request defaults or an explicitly selected durable SQL session
when the Coordinator has all required session prerequisites. The engine uses
auto-commit semantics; the SDK does not simulate transactions, savepoints,
rollback or batch transactionality.

A successfully observed terminal `USE BRANCH` applies the exact
`branch_selection` returned by the server to subsequent statements on that
Client. MAIN clears its table route; separate Clients have independent
defaults. Do not concurrently mutate branch selection in a single Client.
Observe the selection before submitting a dependent query; merely submitting
it does not change routing.

```python
with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    with client.submit("USE BRANCH research ON lake.analytics.events") as selection:
        assert selection.wait().state == "FINISHED"
    # Following requests on this same open Client use the confirmed route.
    with client.submit("SELECT id FROM lake.analytics.events").batches() as batches:
        for batch in batches:
            print(batch)
```

A managed `with client.submit(...) as query` closes its opened result and
requests cancellation on abandonment of a nonterminal query. Cancellation
remains intent, not physical drain; use `query.wait("DRAINED")` explicitly.
Ordinary detached `submit()` and `resume_query()` remain available for
durable receipt workflows; closing the Client alone closes open transport
streams without automatically cancelling detached queries.

Use `client.query_status(query_id)`, `client.cancel_query(query_id)`,
`client.query_history(query_id)`, `client.query_profile(query_id)` and
`client.query_profile_svg(query_id)` to access your own query from the
configured ingress. Historical state has no result ticket or drain proof.
Use the original signed receipt with `resume_query()` for owner-aware
routing/recovery. SVG is bounded raw bytes from the live endpoint, not
rendered HTML or retained historical telemetry. A successful HTTP response
with an empty SVG body is a protocol error.

The default is one Coordinator origin. For an HA deployment, configure
explicit approved alternate origins of the same HTTP(S) scheme:

```python
client = Client(
    "https://coordinator-1.example.com:8080",
    token=os.environ["PANGROVA_TOKEN"],
    failover_urls=["https://coordinator-2.example.com:8080"],
)
```

Only signed owner-bound status and receipt-recovery GETs can fail over after
a known transport failure. Every alternate uses the same configured TLS
verification and authentication, and a matching owner receipt is required.
Certificate or protocol errors, unsigned query handles, and arbitrary
receipt-supplied hosts do not trigger alternate access. Submission and
mutation requests are never automatically replayed. After a validated
alternate status, explicit query cancel/profile operations use that selected
ingress once. Owner-unavailable receipt recovery polling is bounded to the
remaining query deadline and at most 60 seconds per wait.

### Explicit durable SQL sessions

On a Coordinator with the [durable session prerequisites](../../sql-reference/session.md),
open a session with `open_sql_session`, submit with an exact `SqlSessionRevision.selection`,
and retain explicit idempotency keys for each logical operation. For example,
using an authorized Client and application-persisted keys:

```python
opened = client.open_sql_session(
    {"catalog": "lake", "schema": "analytics"}, 300_000,
    idempotency_key=os.environ["PANGROVA_SESSION_OPEN_KEY"],
)
with client.submit(
    "SET schema = ?", ["sales"], sql_session=opened.selection,
    idempotency_key=os.environ["PANGROVA_SESSION_SET_KEY"],
) as change:
    with change.batches() as batches:
        for batch in batches:
            print(batch)
        assert batches.terminal_status.state == "FINISHED"
    assigned = client.get_sql_session_receipt(opened.session_id, change.query_id)
    print(assigned.revision, assigned.properties)
# When the application intends to end the durable session:
client.close_sql_session(opened.session_id)
```

The selected query uses the persisted revision and explicit request overrides,
not the legacy Client defaults or branch routes. `get_sql_session` reads the
active head; `get_sql_session_receipt` reads the exact accepted assignment.
An uncertain assignment is reconciled with its original receipt/key, not a
new SET or a speculative latest revision. Closing a Client does not close
the durable session. The current local session/SET evidence is separate from
selected Native data-execution and independent-host recovery qualification;
see [Session](../../sql-reference/session.md).

## Execute a SQL file

The runnable `examples/python/execute_sql.py` mirrors the CLI's single SQL
file workflow with a bounded Arrow IPC stream sink rather than terminal UI:

```bash
python examples/python/execute_sql.py --catalog lake --schema analytics \
  --file /approved/query.sql --output /approved/new-result.arrow \
  --execution-receipt /approved/new-receipt.json
```

The output and non-sensitive success receipt use new paths. A resultless
statement creates an empty output when requested. On failure, partial output
is not presented as a successful execution; the receipt is written only after
actual stream EOF, FINISHED status and successful output close. This is not a
signed recovery receipt and contains no result ticket.

## Resume a bounded FILE read

For a named Stage or Volume object, save a `FileRangeCheckpoint` with the
original `FileVersion` and the explicitly confirmed byte offset. This lets an
external loader restart without resolving a new current version or buffering
the full file. It is separate from a Dataset's ordered row checkpoint.

```python
from pangrova.files import FileRangeCheckpoint

# files is a FileClient with the original deployment and explicit Worker origins.
checkpoint = FileRangeCheckpoint.begin(files.stat(location), start=0)
# Store checkpoint.to_dict() in the application's private durable state.
# After a restart, use FileRangeCheckpoint.from_dict(saved_checkpoint).

while not checkpoint.complete:
    start, stop = checkpoint.next_window()
    offset = start
    with files.open_checkpoint(checkpoint) as chunks:
        for block in chunks:
            consume(block)  # the application's own bounded-byte processing
            offset += len(block)
    assert offset == stop
    commit_consumed_bytes()  # application durability, not SDK acknowledgement
    candidate = checkpoint.advance(start, offset)
    save_checkpoint(candidate.to_dict())  # application-owned persistence
    checkpoint = candidate
```

The window defaults to 64 MiB and may be reduced through the matching
`max_bytes` parameter of `open_checkpoint` and `next_window`. Transfer
chunks remain bounded by the configured FileClient chunk size. Each nonempty
window obtains a fresh signed Worker grant and uses the original provider
version and strong ETag, where available, through the ordinary conditional
range API. Completion is local: an exhausted checkpoint opens no new request.
A failed, expired, or changed-version read is reported; the SDK never retries,
replaces the version, or advances progress automatically.

The serialized checkpoint contains logical file metadata, not credentials,
URLs, grants, or an upload token. Restore it only from trusted private
application state in the same deployment and file-space identity. It is not
a historical-version grant, a proof against catalog remapping/recreation, or
a storage-side retention lease. The provider's existing current-version
precondition still determines the qualified read guarantee. Receipt and
consumption durability must be coordinated by the application (for example,
with its own atomic commit or idempotent sink); they are not an SDK
exactly-once transaction. The range fixture exercises restart across independent
Python processes through real TLS and a sparse logical file over 100 GiB,
reading only a bounded high-offset portion, not a full 100 GiB transfer or a
cloud deployment.

## Catalog discovery

Catalog discovery executes the public SQL metadata commands over the
authenticated query path: `SHOW CATALOGS`, `SHOW SCHEMAS IN`,
`SHOW TABLES IN`, and `DESCRIBE TABLE`. Names supplied to metadata helpers are
quoted as identifiers, not interpolated as SQL values.

For DESCRIBE, a quoted final table name containing a dollar character is a
physical identifier; unquoted `table$suffix` explicitly selects a supported
metadata relation. Physical DESCRIBE requires SHOW_COLUMNS on the exact
catalog/schema/table; decorated metadata DESCRIBE requires the base table's
unfiltered metadata authority. The engine never falls back between the two.
Literal-dollar Paimon DESCRIBE is qualified on the direct filesystem catalog
with `cache-enabled=false`; unqualified SDK wrappers fail closed. Controlled
metadata relations require a captured base ownership proof, and unsupported
cases remain closed. SELECT metadata leaves retain their typed physical base
through compilation, statistics and split selection. The local Paimon and
Iceberg metadata routes prove the captured physical identity for controlled
tables; a same-name replacement cannot inherit it. Numeric version selection
remains explicit for supported metadata kinds (for example Paimon `$files`);
metadata BRANCH/TAG selectors require a separate exact typed base-ref proof.
This does not enable quoted dollar names in SELECT or write statements, or
qualify additional cloud or Native execution paths.

```python
with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    print(client.list_catalogs())
    print(client.list_schemas("lakehouse"))
    print(client.list_tables(("lakehouse", "analytics")))
    print(client.describe_table(("lakehouse", "analytics"), "events"))
    print(client.describe_table_extended(("lakehouse", "analytics"), "events"))
```

Catalog-only `list_tables(("lakehouse",))` enumerates visible schemas first.
Optional `pattern`, `schema_pattern` and `table_pattern` use JDBC-style
case-sensitive `%`, `_` and backslash escape, applied to actual returned
names. `list_columns(namespace, table, pattern=...)` filters DESCRIBE columns;
it does not invent JDBC nullability or field identifiers not returned by SQL.
`describe_table_extended` explicitly requests the four-column extended schema. It returns
`file_storage` as `MANAGED`, `EXTERNAL` or `None` for ordinary columns; incomplete
FILE declaration evidence is a query error, not a fabricated ownership mode.
The `write_default` field is textual metadata for the selected scalar write default,
or `None` when no non-null default is declared. Empty default text remains `""`.
This value is not the historical read default or an expression to execute.

Additional governed metadata methods: `describe_catalog`, `list_views`,
`list_stages`, `describe_stage`, `list_volumes`, `describe_volume`,
`list_table_controls`, `list_snapshots`, `list_data_files`, `list_manifests`,
`list_partitions`, `list_indexes`, `list_indexes_with_status`, `list_branches`, `list_tags`,
`list_materializations`, `list_semantic_views`, `list_embedding_models`, `list_streams`
and `describe_stream`. Each stream description includes
`target_kind` and `event_worker_capacity`. See the
[capacity states](../../sql-reference/streaming.md#describe-stream)
before interpreting a running stream's current placement limits.
Table-scoped methods take the three
identifier components; namespace-scoped methods take catalog and schema.
Connector-specific unsupported metadata raises the actual server error.

To inspect index publication and coverage, use
`iter_indexes_with_status(table)` or its bounded `list_indexes_with_status`
counterpart. They submit `SHOW INDEXES FROM ... WITH STATUS` and validate the
23-column typed result, including integer generation and file counts, floating
coverage ratio, and SQL nulls for unknown or restricted measurements.
`iter_materializations()` and `list_materializations()` submit
`SHOW MATERIALIZATIONS` and validate its 33-column typed result, including
unpublished objects, exact integer revisions and boolean publication status.
A null is returned as `None`, never a fabricated zero or false. Both methods
report the original query failure rather than substituting a different relation.

Use `iter_semantic_views()` or `list_semantic_views()` to submit
`SHOW SEMANTIC VIEWS`, or pass a one-component schema or two-component
catalog/schema sequence to scope the existing listing. The ten columns
retain exact BIGINT versions and publication epochs, BOOLEAN activity, and
`None` for an unpublished active version. `iter_embedding_models()` or
`list_embedding_models()` submit `SHOW EMBEDDING MODELS` with its eight
public columns, including INTEGER dimension, batch size and version.
Both methods validate the ordered SQL result types even when the result is
empty; they do not modify models or view definitions.

```python
import os

from pangrova import CatalogCollectionLimits, Client

with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    with client.iter_indexes_with_status(("lakehouse", "raw", "samples"), timeout=30) as indexes:
        for index in indexes:
            print(index["index_name"], index["freshness_status"], index["coverage_ratio"])

    for materialization in client.list_materializations(
        limits=CatalogCollectionLimits(max_rows=1000), timeout=30
    ):
        print(materialization["name"], materialization["object_revision"], materialization["published_readable"])
```

Use the context-managed `iter_*` methods for large metadata results. They
detach one row at a time from bounded Arrow batches and preserve server result
order. A catalog-wide `iter_tables` first completely consumes and drains its
schema manifest (at most 4,096 distinct schemas and 16 MiB of UTF-8 names),
then queries one schema at a time. Select an exact schema if the manifest
exceeds that limit. One monotonic timeout covers the entire traversal.

```python
import os

from pangrova import CatalogCollectionLimits, Client

with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    with client.iter_tables(("lakehouse",), schema_pattern="raw%", timeout=60) as tables:
        for namespace, table in tables:
            print(namespace, table)

    with client.iter_data_files(("lakehouse", "raw", "samples")) as files:
        for file in files:
            print(file)

    # Intentionally collect a small listing; a limit error returns no partial list.
    tables = client.list_tables(
        ("lakehouse", "raw"),
        limits=CatalogCollectionLimits(max_rows=1000, max_bytes=8 * 1024 * 1024),
    )
```

Every `list_*` and `describe_*` convenience call is bounded: the defaults
allow 4,096 rows and 16 MiB of estimated retained Python object bytes, with
explicit limits up to 100,000 rows and 64 MiB. These estimates are not a process
RSS guarantee; Arrow transport limits apply independently. The iterator
counterpart uses `iter_*` for listings, `iter_columns` /
`iter_extended_columns` for table descriptions and
`iter_catalog_description`, `iter_stage_description`,
`iter_volume_description` or `iter_stream_description` for other descriptions.
Close a cursor before closing its Client. Early cursor closure releases its
Flight stream and requests cancellation of the current managed query;
cancellation intent is not a physical drain receipt. A complete traversal
requires actual terminal success, and does not open another schema until
physical drain is confirmed.

## Streaming SQL results into Arrow IPC

For a result that must be persisted or handed to another Arrow-aware
application, use a caller-owned draft rather than collecting all rows:

```python
with client.submit("SELECT id, embedding FROM lake.training.samples") as query:
    with open("samples.arrow.draft", "xb") as output:
        rows = query.export_arrow_ipc(output)
        output.flush()
    print(rows)
    # Publish the completed draft according to the application's own policy.
```

The same streaming IPC writer is used for SQL and Dataset exports. It borrows a
native Arrow sink or a direct synchronous binary sink, finishes a short write,
and never closes the caller's destination. Success requires actual Flight EOF
and the Coordinator's terminal FINISHED confirmation, not just local bytes
written. A failed export leaves a possibly partial draft to discard. A valid
empty result still writes its exact Arrow schema; a resultless statement writes
no Arrow stream and returns zero (use `update_count` for affected rows). The
export does not replay a query or advance an application checkpoint.

## Query lineage

The Coordinator's durable logical lineage can be read without reopening a query
or issuing another SQL statement. For example, an application can inspect the
source and output columns of an earlier training-data preparation query:

```python
fact = client.lineage_by_query(query_id)
for source in fact.inputs:
    print(source.namespace, source.name)
for output in fact.outputs:
    for column in output.columns:
        print(output.name, column.name, column.derivation)

recent = client.lineage_by_target("lake.training.samples", limit=20)
consumers = client.lineage_by_source("lake.raw.observations", limit=20)
```

These methods use the existing authorized query/source/target lineage REST
lookups. Source and target searches match the exact logical dataset name; the
Coordinator restricts the returned facts to the caller's own query history in
the active tenant. Each search returns at most the requested 1–100 facts
(default 20), bounded by the Client's response byte limit. An empty list is
not proof that a dataset has no lineage. A missing exact-query terminal fact
is reported by the server; it is not interpreted as an empty successful query.

The returned immutable facts carry the original query ID, terminal phase,
timestamp, nullable SQL, and logical dataset/column names with derivation
kind. They do not certify physical revisions, snapshot holds, read admission
or complete dependency graphs. Obtain version-pinned training lineage from
the Dataset version's `source_versions` and its published read contract.

## Supported capability parity

| JDBC / REST / CLI capability | Python equivalent | Actual boundary |
| --- | --- | --- |
| Authenticated SQL, DDL, DML, value parameters | `submit`, `execute_update` | One server-parsed statement; parameters encoded as typed SQL literals, not server prepared state |
| Forward-only results and resultless completion | Arrow `batches`, `update_count` | Actual terminal success; an affected count only when the commit proves one, else `None` |
| Default context, USE BRANCH, explicit durable sessions | Constructor/per-request properties, confirmed branch routes, session lifecycle and exact revision selection | Stateless SET and explicit transactions unsupported; selected Native execution requires qualification |
| Query control, timeout, cancel, receipt | Query managed context, bounded version observation, wait/status/cancel/recover | No retries of uncertain submission or consumed tickets; owner-aware signed receipt |
| Query diagnostics, health | Own query profile JSON/SVG, history, health/liveness | No global unscoped query/task management |
| Durable logical query lineage | `lineage_by_query`, `lineage_by_source`, `lineage_by_target` | Own terminal lineage, not physical version authority |
| JDBC catalog/schema/table/column discovery and patterns | Authorized SQL metadata helpers | No fabricated fields from incomplete legacy REST catalog adapter |
| SQL / CLI Arrow IPC output, success receipt | `Query.export_arrow_ipc`, executable SQL file example | No terminal UI, Java-specific formatter, or multi-statement script parser |
| Stage/Volume FILE data plane | `FileClient` metadata, bounded listing, conditional range, explicit byte checkpoint and seekable reads, single/content-bound multipart write, exact-version delete, URL grants | Signed Worker data-plane only, explicit TLS and allowed origins; bounded binary loader, no internal Worker RPC or historical provider access |
| Stage imports / versioned Dataset | `StageClient`, Dataset snapshot / materialized range interfaces | Enabled same-revision cohorts and actual server connector limits |
| Java driver-only interfaces | Not applicable | No JDBC ResultSet scrolling, callable statements, generated keys, batch execution or Java trust-store formats |
| Unsupported server features | Not emulated | Explicit transactions, stateless SET, incomplete catalog REST CRUD, unqualified OAuth token issuance and unscoped diagnostics are not promoted into SDK APIs |

## Client/server compatibility

| Client surface | Required server contract | Python dependencies |
| --- | --- | --- |
| Submission, status, cancellation, profile and query lineage | Public HTTP query API (see the [REST reference](rest-api.md)) | Standard library |
| Batch streams and SQL metadata | Public HTTP query API and Arrow Flight result endpoints | `pyarrow>=20,<21` (`arrow` extra) |
| FILE conditional ranges and Stage jobs | Signed Worker FILE data plane; enabled public Stage import lifecycle | Standard library |

Check `client.server_info()` before starting long-running work. The current
Flight dependency is constrained to the tested PyArrow 20 series. A matching
Java Arrow artifact version is not by itself production-interoperability
evidence; qualify the supported server and PyArrow build through actual
distributed smoke and integration runs.

### Select exact Stage import sources

Use a single `StageImportRequest` with a typed source selection: either
`StageImportRequest.discover_current(..., paths)` or
`StageImportRequest.expected_exact(..., sources)`. For the exact mode, a
`StageSource.from_entry(files.metadata(location))` must contain the actual
immutable provider version, not only an ETag or conditional current version.
The importer verifies the current authorized source before any physical copy.
A definite version/size mismatch fails the job without creating its managed
manifest. Missing or unknown observations remain unresolved. The original
request and UUID must remain unchanged on reconciliation.

### Observe Stage import outcomes per file

An enabled Stage import job can expose its durable per-source checkpoints without
opening media, assigning another Worker or minting a FILE reference:

```python
from pangrova.stage import StageClient

stage = StageClient(client)
page = stage.source_page(import_id, offset=0, limit=64)
print(page.status.state, page.next_offset)
for source in stage.iter_sources(import_id, page_size=64):
    print(source.relative_path, source.phase, source.size_bytes, source.content_sha256)
    if source.discovery_failure_code is not None:
        print("Observed source rejection:", source.discovery_failure_code.value)
```

Each page and its job status use one consistent metadata snapshot. The explicit
requested names and zero-based ordinals are immutable, but progress can advance
between pages. Only `VERIFIED`, `JOINED` and `PUBLISHED` carry content SHA-256 and
MIME metadata; `PREPARED` is not proof of verified bytes. `PUBLISHED` requires the
accepted child snapshot and terminal job reconciliation. An aborted job preserves
the source checkpoints reached before cancellation, without implying individual
failure, physical drain or deletion. Only a positively observed exact-source
version/size mismatch exposes a typed `StageDiscoveryFailureCode` on its one
rejected logical source; other unattempted paths remain pending with null
failure metadata. If the job becomes terminal during a live traversal, the
rejected path may have been on a page already consumed. Start a new terminal
observation to locate it; the iterator does not silently re-read earlier pages.
The operation rechecks the original
submitting principal's current tenant, Stage/profile and destination authority;
it never returns a physical object URI, provider version, or bearer grant.

For authenticated versioned data reads, see
[Python Dataset reader](python-training.md). For model-free FILE management and
a deployed Stage import example, see [Multimodal storage](multimodal-pilot.md).

## Local validation

From the repository root:

```bash
python -m pip install './pangrova-client/pangrova-client-python[arrow]'
python -m unittest discover -s pangrova-client/pangrova-client-python/tests -v
```

The tests use real loopback HTTP and PyArrow Flight transports with a minimal
Coordinator contract fixture. They verify client behavior, not a live
Pangrova Coordinator/Worker deployment. Distributed qualification requires an
authenticated independent Coordinator and Worker using the same source
candidate and the actual SQL entry points above.

For same-revision deployment qualification, see [Live Python SDK acceptance](python-acceptance.md).
