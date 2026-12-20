---
title: "JDBC"
description: "JDBC driver, connection strings, and pooling"
---

# JDBC

Connect to Pangrova from Java applications through the JDBC driver.


## JDBC Client

### Maven Dependency

```xml
<dependency>
  <groupId>org.pangrova</groupId>
  <artifactId>pangrova-client-jdbc</artifactId>
  <version>${pangrova.version}</version>
</dependency>
```

### Driver Class

```
org.pangrova.client.jdbc.PangrovaDriver
```

### Connection String

```
jdbc:pangrova://<host>:<port>[/<catalog>][?key=value&key2=value2]
```

Examples:

```
jdbc:pangrova://localhost:8080/iceberg_catalog
jdbc:pangrova://localhost:8080/iceberg_catalog?connectTimeoutMs=5000
jdbc:pangrova://coordinator.prod:8080/prod_iceberg?ssl=true
```

The URL parser validates the whole address before it opens a socket. The host is required and the
port must be `1-65535`. The path is at most one catalog name: `catalog/schema` is rejected instead
of being sent as a catalog called `catalog/schema`. Userinfo (`jdbc:pangrova://user@host:8080`) is
rejected because credentials reach this driver as the `user`/`password` properties or `token`, and
an embedded userinfo would advertise authentication the connection never performs. Catalog is optional —
if omitted, queries must use fully-qualified table names (`catalog.schema.table`). Every query pair
must be a named `key=value`, and one property may not appear twice — a URL that states `ssl` twice is
an unresolved conflict, not a setting that silently takes its last value.

### Java Example

```java
String url = "jdbc:pangrova://localhost:8080/iceberg_catalog";
Properties props = new Properties();
// props.put("token", "<bearer-token>");

try (Connection conn = DriverManager.getConnection(url, props);
     Statement stmt = conn.createStatement();
     ResultSet rs = stmt.executeQuery("SELECT * FROM my_table LIMIT 10")) {
    while (rs.next()) {
        System.out.println(rs.getString(1));
    }
}
```

### Server and driver versions

`connection.getMetaData().getDatabaseProductVersion()` reads the serving
Coordinator's build version. The numeric major and minor methods read the
corresponding build components. A missing build version or unavailable
numeric component raises `SQLFeatureNotSupportedException`. Driver metadata
describes the installed JDBC driver.

Use `connection.unwrap(PangrovaConnection.class).serverInfo()` to check
the current and minimum REST API versions. This call and the database
product methods require an open connection and a reachable Coordinator.

### Dataset, Stage and FILE access

Use the driver extension on an open JDBC connection to access the same
[Java SDK operations](./rest-api.md#versioned-dataset-reads) with the
connection's Coordinator identity. These methods use explicit object IDs
and paths. SQL session defaults do not select a Dataset version or a Stage.

```java
var nativeConnection = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
var datasets = nativeConnection.trainingDatasets();
var status = datasets.versionStatus(datasetId);
var batch = datasets.retainedHistoryProgress("orders_stream");
var imports = nativeConnection.stageImports();
var progress = imports.status(importId);
try (var files = nativeConnection.files(workerConfig)) {
    var current = files.stat(location);
}
```

A [confirmed CLI page](cli.md#resume-one-materialized-page-at-a-time) can
also be resumed on a new JDBC connection. Load the exact version status
again and reconstruct the original range before decoding the trusted file.
Read the remaining rows while the connection stays open.

```java
var original = new org.pangrova.common.client.dataset.DatasetRangeRequest(
        status, 100, 1000, java.util.List.of("id", "payload"));
var checkpoint = org.pangrova.client.http.DatasetRangeCheckpointCodec.decode(
        java.nio.file.Files.readString(java.nio.file.Path.of("/private/one.json")), original);
var remaining = checkpoint.remainingRequest(original);
if (remaining.isPresent()) {
    try (var cursor = datasets.openLogicalRange(remaining.get(), java.time.Duration.ofMinutes(5))) {
        while (cursor.next()) {
            System.out.println(cursor.ordinal());
        }
    }
}
```

The [event progress](./rest-api.md#inspect-retained-event-progress) read uses the
connection's existing authorization. Use `batch.source().originalCommitExecutionId()`
to select that commit for enrollment even if another batch arrives.

To [submit one background event merge](../../sql-reference/streaming.md#submit-one-background-merge),
call `datasets.submitRetainedHistoryBaseMerge(history, key, timeout)` once.
Keep the returned owner receipt private. On an open connection to the same
deployment with the original credentials, observe that receipt without
submitting another write.

```java
var observation = new org.pangrova.client.http.QueryObservation(java.time.Duration.ofMinutes(2));
var result = observation.await(nativeConnection.resumeQuery(receipt),
        org.pangrova.common.enums.QueryWaitTarget.DRAINED);
```

Require `FINISHED` and a drained query, then verify publication against
the original commit. A timeout leaves the outcome unconfirmed. Reopen
the same receipt for observation.

Supply a [FILE transport configuration](./rest-api.md#java-sdk-streaming-file-reads)
with the approved Worker origins. The Worker receives a scoped grant.
Keep the connection open through the end of every operation, including
release of each Dataset read. Close FILE readers and scopes after use.
Closing the connection also closes remaining FILE scopes and prevents new
requests on borrowed clients. The returned clients use the Java SDK's
exceptions and streaming interfaces. JDBC methods for opening these clients
report a closed connection as `SQLException`.

### Seeking inside a published Blob

Use the driver extension on an open JDBC connection. Specify the catalog,
schema, table, Blob column, published version and stable row ID. Resolving a
reference reads only the descriptor. SQL NULL returns an empty optional.
A zero-byte value returns a reference with size zero.

```java
var client = conn.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
var value = client.mediaRef("lake_lance", "sales", "assets", "payload", 1, 0);
if (value.isPresent() && value.get().size() >= 3) {
    var ref = value.get();
    byte[] bytes = ref.readAt(1, 2);
    try (var channel = ref.open()) {
        channel.position(ref.size() - 2);
        var tail = java.nio.ByteBuffer.allocate(2);
        channel.read(tail);
    }
}
```

Offsets start at zero. Each read accesses up to 65,536 bytes and verifies
the size and manifest identity. The driver captures session properties at
resolution and shares the [HTTP window reader](./rest-api.md#java-sdk-versioned-blob-reads)
with a 30-minute observation budget per query. Use independent read-only channels for
separate positions. Keep the connection open until all reads finish.
See [managed Blob storage](../connectors/lance.md#managed-blob-v2-on-s3)
for the required table properties and permissions.

### Forward-only results

JDBC uses the accepting Coordinator for live status and cancellation. If that
Coordinator becomes unavailable, an authenticated query with a signed receipt can
recover its terminal outcome through another configured ingress or the same
ingress after restart. JDBC throws a `SQLException` when the query succeeded but
the original Flight stream is unavailable and the client has yet to consume it.
A recovered resultless statement retains its success outcome.
`executeQuery()` returns after the result schema and first data batch are
available, or Flight reaches EOF. `ResultSet.next()` reads subsequent batches
as needed. JDBC validates the Coordinator's terminal outcome before returning
`false`; a query may fail after delivering rows. Close result sets with
try-with-resources. Closing a partial result closes Flight and requests
cancellation if its query is still active. `isBeforeFirst()` and `isLast()`
can read ahead by one row without changing the cursor position. `isLast()`
detaches the current row before the next Flight batch can replace it.
A probe at the end waits for terminal success and can report a late query
failure. All four position predicates return false on an empty result.
The cursor remains forward-only.

### Transaction semantics

Pangrova has no explicit transactions: every statement is its own stateless
submission, so a connection is always in auto-commit mode. `getAutoCommit()`
returns `true` and `setAutoCommit(true)` is accepted; `setAutoCommit(false)`
throws `SQLFeatureNotSupportedException`. Auto-commit mode can never be
disabled, so `commit()` also throws `SQLFeatureNotSupportedException` rather
than reporting a commit that never happened — the JDBC contract requires
`commit()` to fail while the connection is in auto-commit mode. `rollback()`,
`setSavepoint()`, `releaseSavepoint()`, `rollback(Savepoint)` and
`setTransactionIsolation()` throw `SQLFeatureNotSupportedException` as well,
and `getTransactionIsolation()` returns `TRANSACTION_NONE`.
`DatabaseMetaData` reports the same facts: `supportsTransactions()`,
`supportsMultipleTransactions()` and `supportsSavepoints()` are `false`, and
`getDefaultTransactionIsolation()` is `TRANSACTION_NONE`.

Durable multi-statement sessions are a separate, explicitly authorized
lifecycle; see [SQL Session](../../sql-reference/session.md). Opening,
replaying and closing such a session does not make `commit()` or `rollback()`
available on this connection.

### Scalar result values

The forward-only SQL result and detached JDBC metadata result use the same
scalar conversion rules. Index and label getters support integral types,
floating-point values, exact decimal values, booleans, binary cells and typed
`getObject(..., Class<T>)` for their standard Java wrapper classes, `BigDecimal`,
`byte[]`, `String`, `UUID` (when declared by the wire) and `Object`.
SQL NULL returns zero/false from primitive getters, null from object getters,
and updates `wasNull()`. Binary `getBytes` returns detached bytes of that SQL
cell; it never dereferences a FILE. Binary `getString` uses hexadecimal text.

Integral conversion rejects overflow and fractional truncation with a numeric
range SQLException (SQLState `22003`). Floating-point conversion follows IEEE
precision and rejects overflow/underflow to infinity/zero for finite nonzero
values. Decimal precision is preserved; deprecated scale overloads use the supported DECIMAL(38) range and reject an
inexact reduction. Invalid scalar conversion fails with SQLState `22018`.
Signed Arrow integer widths map to the matching JDBC TINYINT, SMALLINT,
INTEGER and BIGINT codes and their actual Java value classes. Decimal precision
and scale and fixed-binary byte width come from the Arrow schema; variable
binary width remains unspecified rather than inferred from one batch.
UUID-annotated fixed binary remains UUID, not a generic BINARY cell.
ResultSetMetaData nullability is the actual Arrow field declaration, including
empty results and UUID, and a null in a required field is a transport error.
Temporal getters preserve the Arrow field's declared semantics and actual
fractional scale (0, 3, 6 or 9 digits); an unspecified display width is not
inferred. `getObject(..., LocalDate.class)`, `LocalTime.class` and
`LocalDateTime.class` preserve DATE, TIME and timezone-less TIMESTAMP exactly.
Timezone-aware TIMESTAMP is an `OffsetDateTime` in the declared zone's actual
offset at that instant; `getObject(..., Instant.class)` retains that instant.
A timezone-less timestamp is never interpreted as UTC by the decoder.

Legacy `getDate`, `getTime` and `getTimestamp` use the JVM zone only when
the caller requests a legacy conversion of a wall-clock value; Calendar
overloads use its explicit zone without modifying the Calendar. A timezone-
aware timestamp retains its instant irrespective of Calendar. Ambiguous or
nonexistent wall-clock instants at DST transitions fail with SQLState
`22008`; request the exact java.time value instead. Legacy Time cannot
represent sub-millisecond fractions; `LocalTime` preserves them. LOB streaming
remains separate and is not silently approximated by scalar getters.

### Arrow IPC query export

Use an open writable channel to receive one Arrow IPC stream. The JDBC driver
uses the statement’s existing parameter bindings, query timeout, cancellation
and Flight TLS settings. Use a private draft destination. Only publish its
contents after the method returns successfully and your own writes are
durable. An exception can follow a complete IPC stream if the query fails
after the last batch. Discard the draft on any failure.

```java
try (var prepared = connection.prepareStatement("SELECT score FROM scores WHERE id = ?")) {
    prepared.setLong(1, 42L);
    prepared.setQueryTimeout(60);
    var statement = prepared.unwrap(org.pangrova.client.jdbc.PangrovaPreparedStatement.class);
    long rows = statement.exportArrowIpc(draftChannel);
    var receipt = statement.lastAcceptedSubmission().orElseThrow();
}
```

For plain SQL, unwrap `PangrovaStatement` and call
`exportArrowIpc(sql, draftChannel)`. Both statement types also support
`exportSessionArrowIpc` with the corresponding session selection, overrides,
idempotency key and final channel argument. Use a query that produces a result
set. The driver returns the observed row count after EOF, terminal success and
physical drain. The caller owns and closes the channel. A blocking output
write needs its own timeout or interruption policy.

### Native catalog metadata

For connector-specific metadata, unwrap the open connection and use its
authenticated catalog client. Supply a fully qualified identifier. The cursor
uses the connection’s Flight TLS settings. Close each cursor before closing
the connection.

```java
var catalog = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class).catalogMetadata();
var table = new org.pangrova.common.client.metadata.MetadataTableIdentifier(
        java.util.List.of("lake", "training"), "frames");
try (var tags = catalog.listTags(table, java.time.Duration.ofSeconds(60))) {
    while (tags.next()) {
        System.out.println(tags.row().value("snapshot_id"));
    }
    tags.awaitDrained();
}
```

The same client exposes `listBranches`, `listSnapshots`, `listDataFiles`,
`listManifests`, `listPartitions` and `listIndexes`. Check `columns()` for the
connector’s actual schema. Each call uses its own supplied timeout. These
streaming cursors are separate from the JDBC metadata result sets below.

The JDBC driver's `getCatalogs`, `getSchemas`, `getTables` and `getColumns`
use the same authenticated native SQL metadata authority as the Java and Python
SDKs, not the open-catalog REST interoperability adapter. Explicit JDBC catalog
arguments do not inherit connection-local catalog/schema defaults. Name patterns
use case-sensitive JDBC percent, underscore and backslash-escape semantics.

Metadata is returned as a bounded detached forward-only ResultSet. Each call
has one monotonic budget derived from the configured request timeout. Native
rows are consumed and the actual query is physically drained before another
metadata query starts. Column discovery first drains the complete selected table
manifest, then describes those tables in order; it never requires two slots.
Each retained manifest and result is bounded to 4,096 rows and 16 MiB of logical
metadata payload. An exceeded bound fails with SQLException and no partial result;
narrow the catalog, schema, table or column selection.

`getTables` exposes the supported TABLE relation type. The native DESCRIBE
contract supplies column names and types, not nullability, defaults or all
precision information. JDBC reports unknown fields as specified (including
`columnNullableUnknown` and empty `IS_NULLABLE`) rather than inventing facts.
`getColumns` reports a column through the same canonical type declaration the result
schema uses, so `TYPE_NAME` carries the declared parameters (`DECIMAL(16,4)`,
`TIMESTAMP WITH TIME ZONE`, `VECTOR(384)`) and `COLUMN_SIZE` and `DECIMAL_DIGITS`
are read from that declaration instead of a second name table; a declaration the
engine does not author is reported as `Types.OTHER` with its text rather than mapped
onto a similar-looking type. `getTypeInfo` enumerates that published vocabulary, and
every type it lists agrees with the `DATA_TYPE` `getColumns` reports for a column of
that name. A 32-bit float is reported as `Types.REAL` under the name `FLOAT`.
The original column ordinal is preserved before applying the JDBC column pattern.

### Inspect task attempts for an accepted query

After the query finishes, read the submission from the statement before
reusing it. Both `PangrovaStatement` and `PangrovaPreparedStatement` expose
`lastAcceptedSubmission()`. The following example uses a prepared statement.

```java
var id = statement.unwrap(org.pangrova.client.jdbc.PangrovaPreparedStatement.class)
        .lastAcceptedSubmission().orElseThrow().queryId();
var diagnostics = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class)
        .queryDiagnostics();
var profile = diagnostics.profile(id,
        org.pangrova.client.http.enums.QueryProfileSource.CURRENT_COORDINATOR);
var attempts = profile.taskAttempts();
```

The connection owns the diagnostic client and supplies its credentials.
Use `DURABLE_HISTORY` explicitly to request the retained audit record.
Worker telemetry has a separate retention period. When
`telemetryAvailable()` is false, the empty list gives no measured task count.
The profile can include SQL and bound values. Keep it out of shared logs.

### Prepared Parameter Admission

Metadata and execution count the same positional markers. Single-quoted
strings, double-quoted and backtick identifiers, doubled delimiters and SQL
comments preserve literal question marks. A line comment ends at CR or LF.
A negative parameter in `score-?` remains a subtraction when rendered.


Supported prepared-statement setters accept only the actual one-based parameter
markers in the SQL text. Question marks in quoted strings, quoted identifiers,
and comments are not markers. An invalid index fails immediately with SQLState
`07009` without changing existing bindings. Setters and `clearParameters()` reject
a closed statement, as required by the
[JDK 17 PreparedStatement contract](https://docs.oracle.com/en/java/javase/17/docs/api/java.sql/java/sql/PreparedStatement.html).
Prepared `executeQuery()`, `executeUpdate()`, and `execute()` use the same
typed literal renderer, query receipt, cancellation, timeout, and result-kind
handling as plain statements. Missing parameters fail before a new query is
submitted. `executeUpdate()` waits for terminal success of resultless
operations. The driver returns the affected-row count the connector commit
proves, when the terminal status carries one: an append-shaped write publishes
exactly the rows the statement supplied, so its count is reported. A
copy-on-write delete, update, merge, or overwrite publishes survivors together
with rebuilt rows, so the files it adds cannot prove how many rows left the
table; that statement's count is absent, and the driver returns `0` with a
`SQLWarning` (SQLState `01000`) because JDBC's `executeUpdate()` has no way to
express an unknown integer. Inspect `Statement.getWarnings()` before the next
execution, which clears the warning. A warning therefore means "this engine
cannot prove the count", never "no rows changed".
`execute()` returns whether a result stream is available. The vendor prepared
statement's explicit selected session query,
update, and generic execution methods use the chosen durable revision and
caller-retained key, not connection-local defaults.

Zone-aware temporals are rendered as the documented
[`TIMESTAMP WITH TIME ZONE` literal](../../data-types/date-time/literal-only-types.md) in UTC, so
`setObject(1, OffsetDateTime.now())`, a `ZonedDateTime` and an `Instant` all bind the same instant
rather than a quoted string. Nanoseconds finer than a microsecond fail with SQLState `22003` instead
of being rounded, and an `OffsetTime` fails with `07006` because zoned time has no SQL literal form.
A plain `LocalDateTime` or `java.sql.Timestamp` keeps every fractional digit the value carries, up to
the precision-9 `TIMESTAMP_NS` spelling; the target column decides the final scale.

`Types.REAL` is this engine's 32-bit `FLOAT` and `Types.FLOAT` is double precision, following the JDBC
definition of those two constants; the driver does not treat them as aliases, because one code that meant two
widths would make a declared type unreportable.

`setObject(index, value, targetSqlType)` and its `scaleOrLength` overload admit the declared type
against the bound value: `0`, `Types.OTHER` and `Types.JAVA_OBJECT` let the driver derive the SQL type
from the value's class, `NULL` is valid for every type, and a value that cannot render as the declared
type fails with `07006` rather than reaching the engine as a different type. Types this driver has no
literal form for, such as `Types.STRUCT` and `Types.SQLXML`, throw
`SQLFeatureNotSupportedException`. `scaleOrLength` is advisory: column precision and length limits are
enforced by the Coordinator, which sees the exact literal.

This is client-side parameterization. It does not add server-side prepared
statements, expand supported connector DML, implement batching or unsupported
typed conversions, or qualify new connector write paths.

Both plain and prepared statements support forward-only, read-only results with
`CLOSE_CURSORS_AT_COMMIT` holdability. Generated-key requests, additional open
results, nonzero JDBC row/field-size limits, and automatic statement close on
completion are unsupported and throw `SQLFeatureNotSupportedException` rather
than silently accepting an option. Use explicit SQL `LIMIT` for row limits and
try-with-resources to close statements and results. Query timeout and fetch-size
values must be non-negative; fetch size is a hint, not an Arrow batch-size or
memory bound.

### Parameter Metadata

`getParameterMetaData()` reports the declaration the driver will actually render, because this driver decides a
parameter's SQL type from the bound Java class: a `long` is `BIGINT`, a `float` is `FLOAT` (`Types.REAL`),
a `BigDecimal("12.34")` is `DECIMAL(4,2)` with precision 4 and scale 2, a `LocalDateTime` of
`2026-12-11T01:02:03.1` is `TIMESTAMP(6)`, the same clock reading with nanosecond digits is `TIMESTAMP(9)`, an
`Instant` is `TIMESTAMP_TZ(6)`, and a bound array is `ARRAY(<declared element>)`. A timestamp's width comes from
the digits the value itself carries, exactly as a decimal's does, and the literal is written out to that width
rather than to the shortest form Java's `toString()` would pick — so the digits sent are the digits declared. For a SQL null the caller's declared target type answers, so
`setNull(1, Types.DATE)` reports `DATE`; temporal domains report the six fractional digits the literal carries.
Widths the caller never declared are reported as unknown (`precision` and `scale` 0) rather than invented, and a
parameter with neither a bound value nor a declared type reports `Types.OTHER` / `UNKNOWN` instead of assuming
`VARCHAR`. Nullability is `parameterNullableUnknown` because the driver neither sees the target column nor asks
the server. `getParameterClassName()` shares its table with result-set metadata, so the class a caller reads a
column back as is the class it may bind.

A bound value whose class has no SQL literal form is refused with SQLState `07006` both by parameter metadata and
by substitution; the driver never renders `toString()` as a quoted string, which would send a value the caller
had not chosen a type for.

### Typed ARRAY Parameters

`Connection.createArrayOf` reads its element type through the same declaration grammar that turns a result
schema and a `DESCRIBE` row into a column type, so it accepts exactly the engine's own spellings: `BOOLEAN`,
`TINYINT`, `SMALLINT`, `INTEGER`, `BIGINT`, `FLOAT`, `DOUBLE`, `DECIMAL(p,s)`, `VARCHAR`, `VARBINARY`, `DATE`,
`TIME`, `TIMESTAMP`, `UUID`, and the nested form `ARRAY(<element>)`. Vendor aliases the engine never authors
(`INT`, `STRING`, `DOUBLE PRECISION`, `NUMERIC`) are refused with SQLState `07006` rather than mapped onto a
similar-looking type, and a bare `DECIMAL` is refused because this engine only publishes a decimal with its
declared precision and scale. An element type the array path cannot carry — a zoned timestamp, `CHAR` or
`BINARY` width, `ROW`, `MAP`, `VECTOR` — is refused with SQLState `0A000` at declaration time, before the
caller has built any values. `PreparedStatement.setArray` binds through the same typed literal renderer as scalar
parameters and casts each element to its declared type, so null elements keep their declared type and an
empty array renders as `CAST(ARRAY[] AS ARRAY(<element>))`.

Validation happens before submission. An `Array` whose reported base type disagrees with its declared
element type, a missing element type name, a `null` array, and a Java value of the wrong class each fail
with SQLState `07006`. A value that cannot be represented in the declared element type — an out-of-range
integral, a DECIMAL exceeding its declared precision or scale, a non-finite float, or a `TIME` finer
than microseconds — fails with SQLState `22003` instead of being truncated. `TIMESTAMP` elements keep
their nanoseconds like scalar `TIMESTAMP` parameters. An unrecognized element
type name raises `SQLFeatureNotSupportedException`. A nullable array column needs an explicit SQL `NULL`
literal in the statement text because `setArray` requires a non-null `Array`.

### UUID Result Values

Results declared with the canonical Arrow `arrow.uuid` extension are exposed by
`getObject()` as `java.util.UUID`, and by `getString()` as the canonical UUID
string. JDBC metadata reports `Types.OTHER`, type name `UUID`, display width 36,
and precision and scale 0. Untagged 16-byte binary values remain binary values.
This describes client result decoding; SQL and connector UUID support requires
separate end-to-end validation.

### Error Reporting

A failed statement raises a `PangrovaSQLException`, which is the ordinary `SQLException` plus the
Coordinator's domain code as data:

| Accessor | Content |
|----------|---------|
| `errorCode()` | Pangrova error code, either a Coordinator domain code such as `AI-0001` or a client-originated code such as `TRANSPORT_UNAVAILABLE` |
| `errorType()` | Server-side failure type, when the Coordinator reported one |
| `getSQLState()` | Failure family chosen by the driver, listed below |
| `getCause()` | The original `PangrovaClientException` subclass, for transport failures |

Every code a driver can originate on its own behalf is one constant of
`org.pangrova.common.client.enums.ClientFailureCode`, and the driver maps each constant to exactly one
SQLSTATE family. A code that reaches the client from the Coordinator resolves to the family declared by
`org.pangrova.common.enums.PangrovaErrorCode`, the same catalog the Coordinator throws, so a rejected
statement no longer reaches a caller as `HY000`.

A rejected or undecodable response keeps the code of the exchange that rejected it, such as
`INVALID_QUERY_STATUS_RESPONSE` for the owner projection or `INVALID_FILE_RESPONSE` for the FILE service,
while the HTTP status stays on the exception's own status field. The status is never folded into the code,
because a value built from runtime data resolves to no catalog entry and would erase the distinction
between a broken contract, an expired authority and a cluster fault. A response that arrived intact but was
larger than the bound the client itself admitted is `CONTROL_RESPONSE_LIMIT_EXCEEDED`, not one of the
exchange codes: the first is a caller budget to raise, the second is a peer fault to report, and conflating
them would send both to the same handling. `ClientFailureCodeCoveragePropertyTest`
fails the build if any client source emits a code that resolves against neither catalog.

| `getSQLState()` | Family | Representative codes |
|-----------------|--------|----------------------|
| `08001` | No usable connection | `CONNECTION_REFUSED`, `CONNECTION_TIMEOUT`, `DNS_RESOLUTION_FAILED`, `TRANSPORT_UNAVAILABLE`, `TRANSPORT_TLS_REQUIRED`, `HEALTH_CHECK_FAILED` |
| `08006` | Connection broke mid-exchange | `CONNECTION_INTERRUPTED`, `TRANSPORT_IDLE_TIMEOUT`, `TRANSPORT_ERROR` |
| `08P01` | The peer contradicted the result contract | `DECODE_FAILED`, `TRANSPORT_RESULT_SCHEMA_MISMATCH`, `TRANSPORT_RESULT_SCHEMA_MISSING`, `TRANSPORT_RESULT_DETACH_MISSING`, `TRANSPORT_RESULT_CARDINALITY_MISMATCH`, `DATASET_READ_CARDINALITY_MISMATCH`, `INVALID_QUERY_RESULT_DISPOSITION`, `RESULT_ENDPOINT_MISSING`, `INVALID_QUERY_STATUS_RESPONSE`, `INVALID_QUERY_RECOVERY_RESPONSE`, `INVALID_CANCEL_RESPONSE`, `INVALID_FILE_RESPONSE`, `INVALID_DATASET_METADATA_RESPONSE`, `INVALID_DATASET_READ_RESPONSE`, `INVALID_QUERY_DIAGNOSTICS_RESPONSE`, `INVALID_SQL_SESSION_RESPONSE`, `INVALID_CATALOG_METADATA_RESPONSE`, `INVALID_LINEAGE_RESPONSE`, `INVALID_STAGE_IMPORT_RESPONSE`, `UNEXPECTED_HTTP_STATUS`, `UNEXPECTED_FILE_STATUS`, `SERIALIZATION_FAILED`, `DESERIALIZATION_FAILED` |
| `HY008` | The operation was cancelled | `QUERY_CANCELLED`, `INTERRUPTED`, `TRANSPORT_CANCELLED`, `METADATA_CANCEL_UNCONFIRMED` |
| `28000` | Authority for the call was refused | `TRANSPORT_UNAUTHORIZED`, `TRANSPORT_UNAUTHENTICATED` |
| `HYT00` | A budget expired, raised as `java.sql.SQLTimeoutException` | `REQUEST_TIMEOUT`, `QUERY_STATUS_DEADLINE_EXCEEDED`, `TRANSPORT_TIMED_OUT`, `TRANSPORT_QUERY_DEADLINE_EXCEEDED`, `STAGE_IMPORT_WAIT_TIMEOUT` |
| `HY000` | A driver condition with no standard class | `RESULT_UNAVAILABLE`, `RESULT_ROW_LIMIT_EXCEEDED`, `DATASET_RETENTION_EXPIRED`, `TRANSPORT_RESOURCE_EXHAUSTED`, `CONTROL_RESPONSE_LIMIT_EXCEEDED`, `SERVER_ERROR_UNPARSEABLE` |

The `errorCode()` still carries the Coordinator's own value, and `getSQLState()` reports its family:

| `getSQLState()` | Coordinator condition | Representative domain codes |
|-----------------|-----------------------|-----------------------------|
| `42601` | The statement was rejected | `PARSER-0001`, `PLANNER-0001`, `DML-0001` |
| `0A000` | The feature is not supported | `PARSER-0002`, `SUBSTRAIT-0001` |
| `42501` | Privilege over an object was denied | `SECURITY-0002`, `TENANT-*`, `GOVERNANCE-*` |
| `28000` | The supplied identity was not accepted | `SECURITY-0001`, `SECURITY-0006` |
| `53000` | The cluster has no capacity right now | `THROTTLE-0001`..`THROTTLE-0003`, `RESOURCE-*` |
| `58P01` | A backing service or definition is unavailable | `CONNECTOR-*`, `MATERIALIZATION-*`, `DYNATBL-*`, `AI-*` |
| `58030` | Data could not be read or written | `FILE-*`, `NATIVE-*`, `COORDINATOR-*`, `WORKER-*` |
| `08006`, `08P01` | The peer or its protocol failed | `TRANSPORT-*`, `PROTOCOL-*` |

Each error category states its family deliberately in that catalog, and a repository test fails when a new
category falls through to `HY000` without being declared, so the mapping cannot quietly regress.

A driver-enforced `Statement.setQueryTimeout` and a Coordinator-confirmed cancellation are therefore
distinguishable both by exception type (`SQLTimeoutException`) and by `errorCode()`, without reading the
message.

`SQLException.getErrorCode()` remains `0` because Pangrova codes are strings rather than vendor
integers, so a retry or error-mapping policy reads `errorCode()`. The code is still prefixed to the
message as `[CODE] message` for log readers.

Branch on the code rather than the message, and only retry what can actually converge: a `08001`
topology condition or an expired budget can succeed on a later attempt once the cluster or the caller's
deadline changes, while `08P01`, `HY008`, `28000` and a domain code such as `AI-0001` describe a
decision the server already made and repeat identically on every attempt. A statement timeout cancels
the query it was guarding, so re-issuing it re-executes the work rather than resuming it. See
[Model Resolution and Failure Semantics](../../sql-reference/functions/ai-functions.md#model-resolution-and-failure-semantics).

### Client Dependency Boundary

The driver and its result transport expose no Coordinator wire types: no Protobuf-generated
`pangrova-protocol` class and no Substrait type appears in a public signature, so an application needs
only the driver and the Arrow runtime it already pulls in. A declared vector column reaches the client
as `Types.ARRAY` whose `ResultSetMetaData` type name is the canonical form `VECTOR(<dimension>)` or
`VECTOR(<dimension>,DOUBLE)`, and `getObject` returns `float[]` or `double[]` according to the declared
coordinate precision. The Coordinator can therefore evolve its internal logical-type schema without
forcing a driver upgrade.

### Connection Properties

| Property | Default | Description |
|----------|---------|-------------|
| `token` | — | Bearer token for authentication |
| `user` / `password` | — | UTF-8 Basic authentication; both required and mutually exclusive with `token` |
| `ssl` | `false` | Use REST HTTPS and require the actual result endpoint to advertise TLS |
| `sslTrustStore` | — | REST HTTPS JKS/PKCS12 trust store |
| `sslTrustStorePassword` | — | REST trust store password |
| `resultTlsRootCa` | — | PEM result-channel trust roots; requires TLS on that channel |
| `resultTlsCertificateChain` / `resultTlsPrivateKey` | — | Paired PEM result client certificate and key; explicit `resultTlsRootCa` is also required |
| `connectTimeoutMs` | `5000` | TCP connect timeout in milliseconds |
| `requestTimeoutMs` | `30000` | HTTP request timeout in milliseconds |
| `retries` | — | Request retry count |
| `failover` | — | Failover coordinator endpoints |
| `poolSize` | `4` | Positive HTTP executor thread count, independent of failover endpoints |

Both HTTP timeout properties must be positive and at most `Long.MAX_VALUE / 2`
milliseconds (`4611686018427387903`). The REST configuration validates this
supported JDK timer window before allocating its HTTP owner. The bound leaves
signed-long millisecond arithmetic headroom; it does not guarantee correctness
under arbitrary wall-clock jumps. Java REST timeout durations need not fit
signed-long nanoseconds. Retry delay durations must fit signed-long milliseconds,
the actual jitter/sleep unit, and a retry count of `Integer.MAX_VALUE` still sends
the initial request without overflowing the attempt count.

Failover retries retain the endpoint selection captured when their HTTP request
was built and visit the configured endpoints in order. Concurrent failures only
advance the matching current selection; revisiting an endpoint cannot let an old
failure rewind routing. SQL submissions remain non-idempotent single-send requests,
including when an endpoint returns HTTP 503 and healthy alternatives are configured.

Standard `DriverManager.getConnection(url, user, password)` now uses the same Basic
authentication contract. Use TLS for credentials. Prefer `Properties` to embedding
secrets in a URL; URL property components use UTF-8 form decoding, so encode reserved
characters such as `&`, `=`, `+`, and `:` when they occur in property values.

`Driver.getPropertyInfo` advertises every property name above, but it never echoes a
credential: `token`, `password`, `sslTrustStorePassword` and `resultTlsPrivateKey`
report a `null` value even when they are configured through `Properties` or the URL
query, because tooling that inspects `DriverPropertyInfo` routinely logs or displays
the reported values. Non-secret properties still report their current value.

Result PEM credentials are separate from the REST Java trust store. They retain
certificate and endpoint hostname verification and never rewrite the advertised
endpoint. `Connection.close()` seals new statement admission, cancels active
queries, closes its statements and their fetched results, and then closes the
transport. If cancellation fails or an execution is still running, the connection
keeps its HTTP owner available to retry cancellation. Retry close after the
statement exits. A closed-for-admission connection is not itself a physical drain receipt.

### SSL Configuration

An explicit `sslTrustStore` requires `ssl=true`, and the driver enforces it: a trust store or trust
store password supplied without `ssl=true` fails the connection instead of building a plaintext client
that ignores the store. `sslTrustStorePassword` additionally requires `sslTrustStore`. Property names
are matched against the documented spelling exactly, and a name that differs only in case (`SSL`,
`Password`) is rejected rather than dropped, so a mistyped security setting cannot leave the connection
on TLS or on no credentials. An unrecognized name that begins with a security prefix is rejected too,
while unrecognized non-security properties are tolerated for tool compatibility. A missing store or
incorrect password fails connection construction; it never falls back to the driver's shared
system-trust client. Connections without an explicit store retain the shared system-trust client. REST
stores are not result channel PEM credentials.

Explicit trust-store connections own an executor of exactly `poolSize` threads
(including the default of 4). System-trust connections share the driver's first
executor: a later explicit conflicting `poolSize` is rejected; omitting it reuses
the established size. Invalid sizes fail before client allocation instead of
falling back. This is executor ownership, not a TCP connection-limit or socket
drain guarantee: JDK 17 `HttpClient` has no public close/termination API.
Shared-executor shutdown first seals admission and waits outside its ownership
monitor. Timeout or interruption reports failure while retaining the original
client and executor for retry; interruption is preserved. New shared connections
remain rejected until that actual executor terminates successfully.
Driver deregistration is not yet wired to connection-aware shared-owner retirement.
It must not blindly close the global executor: already opened connections and
other registered driver instances can still borrow that same owner. Automatic
deregistration/shutdown needs connection leases; the explicit termination barrier
does not establish that separate lifecycle contract.

When `Statement.cancel()` races with a pending submission, it waits for that
invocation's submit response and addresses the returned query ID. A failed
submission with no confirmed query ID raises `SQLException` to the waiting
caller. A cancellation on an idle statement returns immediately.

`Statement.cancel()` retains the currently active query identity if its HTTP request
fails or its acknowledgement is malformed, so an explicit retry still addresses
the same query. A validated, matching `CANCEL_ACCEPTED` or `ALREADY_TERMINAL`
response retires that identity. A confirmed `CANCELLED` status from the accepting
Coordinator also retires it and prevents a duplicate cancellation request.
Retirement applies to the exact query identity, including when a newer query
starts before a delayed response arrives.
`NOT_FOUND` raises `SQLException` and leaves an active identity available for retry.
It proves only that the contacted coordinator did not find the query, not that an
older coordinator in an HA deployment cancelled it. These logical acknowledgements
are not evidence of Worker resource drain, result-channel exit, or socket closure.

The client's catalog discovery consumes the REST namespace endpoints. Schemas are listed
directly, including empty schemas; tables and columns retain their full catalog/schema
identity. JDBC search patterns use `%`, `_`, and the reported `\` escape, not regular
expressions. Filtered columns keep their original one-based ordinal and declared
type parameters. HTTP authorization, missing-table, transport, and malformed metadata
responses raise `SQLException` with the original cause; only valid empty payloads
produce empty metadata. Unknown type information is not guessed as VARCHAR.
These are client protocol semantics, not a production-readiness claim for the catalog
server. The current Coordinator discovery implementation still requires real table
enumeration, complete connector schema declarations, and authenticated tenant/RBAC
session wiring; HTTP fixture tests do not establish that server-side chain.

`DatabaseMetaData.getIndexInfo` is not implemented. It throws
`SQLFeatureNotSupportedException` instead of returning an empty result that could be
misread as “no indexes.” Use `SHOW INDEXES` for the stable index descriptor contract
documented in [Index DDL](../../indexing/index-ddl.md#show-indexes).

```java
Properties props = new Properties();
props.put("ssl", "true");
props.put("sslTrustStore", "/path/to/truststore.jks");
props.put("sslTrustStorePassword", "changeit");

Connection conn = DriverManager.getConnection(
    "jdbc:pangrova://host:8080/catalog", props);
```

Close refuses to release a configured HTTP executor while a real request remains
active; new HTTP admission is sealed and close can be retried after the request exits.
Successful executor termination is not proof that all JDK 17 HTTP sockets have
physically closed: JDK 17 `HttpClient` has no public close/drain API.

---

## Connection Pooling (JDBC)

The Pangrova JDBC driver shares a single system-trust `HttpClient` across connections
without an explicit trust store. Configured trust-store connections own their HTTPS context.
Sharing the system-trust client avoids per-connection thread pool overhead:

```java
// Both connections share the driver-level HTTP client internally
try (Connection c1 = DriverManager.getConnection("jdbc:pangrova://coordinator:8080/prod");
     Connection c2 = DriverManager.getConnection("jdbc:pangrova://coordinator:8080/prod")) {
    // c1 and c2 share the same underlying HTTP thread pool
}
```

### Connection Lifecycle

`Connection.isValid(timeout)` checks the actual `/v1/health` response and accepts
only HTTP 200. Unready 503, authorization errors, missing endpoints, redirects,
and other success codes are not a valid connection. The probe sends configured
Basic/Bearer credentials through the same header builder as other REST requests.
The Coordinator itself exempts health from authentication; this preserves client
credential consistency for authenticating proxies, not a backend-login guarantee.
This health check is not proof of query drain or physical socket closure.

![DriverManager.getConnection(url, props)](../../../website/static/img/diagrams/generated/jdbc-08-934736fcd1.svg)

The connection is lightweight and holds a connection-local catalog and schema
context. The catalog in the JDBC URL sets the initial default. Standard JDBC
`getCatalog()`, `setCatalog()`, `getSchema()`, and `setSchema()` read or change
these defaults. Passing `null` clears an explicit default. Each stateless SQL
submission captures one immutable context; later changes affect only subsequent
submissions from this connection, not another connection or an in-flight query.

These setters do not execute SQL `SET`, open a durable SQL session, or alter
the explicit properties of a selected durable revision. See
[SQL Session](../../sql-reference/session.md) for the separately authorized
durable lifecycle. Metadata discovery continues using its explicit catalog and
schema arguments.

### Best Practices

| Practice | Recommendation |
|----------|---------------|
| Connection pooling | Use HikariCP or similar; Pangrova connections are lightweight |
| Timeout configuration | Tune `connectTimeoutMs`/`requestTimeoutMs` for production |
| Catalog selection | Use the URL catalog, or JDBC catalog/schema setters for subsequent stateless queries |
| Error handling | Catch `SQLException`, cast to `PangrovaSQLException`, and branch on `errorCode()`; retry only a connection or `HYT00` condition |
| SSL in production | Always enable `ssl=true` when security is enabled |
