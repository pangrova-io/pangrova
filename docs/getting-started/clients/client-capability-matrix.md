---
title: "Client Capability Matrix"
description: "Compare Java REST, JDBC, CLI, Python and Arrow Flight by operation, including credentials, types and resumable Dataset reads"
---

# Client Capability Matrix

Pangrova ships four clients. They use the Coordinator REST API for control
and Arrow Flight for result transport. The Flight column describes what a
reader can do with an issued result endpoint and its ticket.

| Client | Module | Entry point | Transport |
| --- | --- | --- | --- |
| Java HTTP SDK | `pangrova-client/pangrova-client-http` | `PangrovaRestClient.builder()` | REST + Arrow Flight |
| JDBC driver | `pangrova-client/pangrova-client-jdbc` | `PangrovaDriver` | REST + Arrow Flight through the HTTP SDK |
| CLI | `pangrova-client/pangrova-client-cli` | `PangrovaCli.main` | REST + Arrow Flight through the HTTP SDK |
| Python SDK | `pangrova-client/pangrova-client-python` | `pangrova.Client` | REST + `pyarrow.flight` |

Use the `org.pangrova:pangrova-client-http` or [JDBC](./jdbc.md#maven-dependency)
artifact for Java, the [packaged CLI](./cli.md) for shell access or the
[Python SDK](./python.md) wheel with its `arrow` extra for Flight reads.
The Java clients include the Flight transport through the HTTP SDK.

The REST Catalog API serves external catalog tools. The catalog entries below
refer to metadata available through the query clients.

## Matrix

`yes` means the client implements the capability; `partial` means it implements
a narrowed form, described in the evidence table; `unsupported` means no code
path exists.

| Capability | Java HTTP SDK | JDBC | CLI | Python SDK | Arrow Flight |
| --- | --- | --- | --- | --- | --- |
| Bearer token authentication | yes | yes | yes | yes | unsupported |
| Basic user/password authentication | yes | yes | yes | yes | unsupported |
| Secret supplied through an environment variable | unsupported | unsupported | yes | unsupported | unsupported |
| Arbitrary session properties per query | yes | yes | yes | yes | unsupported |
| Durable SQL session | yes | yes | yes | yes | unsupported |
| Query submission | yes | yes | yes | yes | unsupported |
| Arrow result stream | yes | yes | partial | yes | DoGet |
| Result mutual TLS | yes | yes | yes | yes | client certificate |
| Typed result values | Arrow | JDBC getters | IPC or rendered text | PyArrow | Arrow schema |
| CSV or JSON result encoding | unsupported | unsupported | unsupported | unsupported | unsupported |
| Streaming cursor or pagination | yes | yes | partial | yes | record batches |
| Retained task attempts for a query | yes | yes | yes | yes | unsupported |
| Query cancellation | yes | yes | yes | yes | stream cancellation only |
| Client-side positional values | yes | yes | JSON scalars | yes | unsupported |
| Server-side prepared statements | unsupported | unsupported | unsupported | unsupported | unsupported |
| Table branches, tags and snapshots | yes | yes | yes | yes | unsupported |
| Catalog metadata listing | yes | yes | yes | yes | unsupported |
| Training-dataset API | yes | yes | partial | yes | issued reads only |
| Materialized page and checkpoint | yes | yes | yes | yes | issued reads only |
| Physical member enumeration | yes | yes | yes | yes | unsupported |
| Physical page and checkpoint | yes | yes | yes | yes | issued reads only |
| Dataset native Arrow IPC export | yes | yes | yes | yes | batch source |
| Retained event history stages | yes | yes | yes | yes | issued reads only |
| Stage import API | yes | yes | yes | yes | unsupported |
| Versioned Blob range reads | yes | yes | yes | yes | REST for media references |
| Governed FILE API | yes | yes | yes | yes | unsupported |
| Server info and API-version discovery | yes | yes | yes | yes | unsupported |
| Configurable timeouts | yes | yes | yes | yes | read deadline |
| Retry and endpoint failover | partial | partial | partial | partial | unsupported |
| Structured error-code extraction | yes | yes | yes | yes | Flight status |


### Result transport and type mapping

The Coordinator authenticates SQL, sessions, metadata, FILE operations and
task controls over REST. Its response identifies the Flight endpoint and
ticket. Keep that ticket private. The Native `FlightResultServer::DoGet`
authenticates the ticket and the Java `FlightResultFetcher` or Python
`_flight.FlightBatchStream` reads the stream. A cancelled stream alone does
not establish query cancellation or physical drain. Use the owner receipt
to check both. A Dataset checkpoint identifies the next read position.
Each resumed read needs a fresh authorized endpoint.

| Operation | Java HTTP SDK | JDBC | CLI | Python SDK |
| --- | --- | --- | --- | --- |
| Result TLS identity | `resultTransportSecurity` | `resultTlsRootCa`, `resultTlsCertificateChain`, `resultTlsPrivateKey` | `--result-tls-root-ca`, `--result-tls-certificate-chain`, `--result-tls-private-key` | `flight_ca_file`, `flight_certificate_file`, `flight_key_file` |
| Preserve the Arrow schema | `exportArrowIpc` | [statement IPC export](./jdbc.md#arrow-ipc-query-export) | `--query-job-action consume` | `Query.export_arrow_ipc` |
| Materialized page | `exportNextPageArrowIpc` and `DatasetRangeCheckpointCodec` | `trainingDatasets()` | `--dataset-action page` | `next_dataset_page` and `DatasetRangeCheckpoint` |
| Physical members | `physicalMembers` | `trainingDatasets()` | `--dataset-action physical-members` | `iter_physical_dataset_members` |
| Physical page | `exportPhysicalPageArrowIpc` | `trainingDatasets()` | `--dataset-action physical-page` | `read_physical_dataset_page` |

Use [JDBC scalar getters](./jdbc.md#scalar-result-values) for conversions
such as decimal and timestamp values. Use IPC for typed transfer across
processes. Compare field order, validity and values after reading the
stream. Formatted shell text can lose type and null information.

## Evidence

Paths are repository-relative. Flight data flows through
`FlightResultFetcher` for Java, JDBC and CLI, and through
`pangrova/_flight.py` for Python.

| Capability | Java HTTP SDK | JDBC | CLI | Python SDK |
| --- | --- | --- | --- | --- |
| Bearer token | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/authentication/ClientAuthentication.java:25` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaDriver.java:148` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/PangrovaCli.java:373` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:125` |
| Basic credentials | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/authentication/ClientAuthentication.java:40` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaDriver.java:145` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/PangrovaCli.java:371` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:126` |
| Secret from environment | — | — | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/PangrovaCli.java:35` | — |
| Arbitrary session properties | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/PangrovaRestClient.java:120` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaConnection.java:417` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/PangrovaCli.java:338` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:318` |
| Durable SQL session | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/PangrovaRestClient.java:192` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaConnection.java:80` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/SqlSessionCommand.java:25` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:318` |
| Query submission | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/PangrovaRestClient.java:120` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaStatement.java:59` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/QueryJobCommand.java:38` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:351` |
| Arrow result stream | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/PangrovaRestClient.java:385` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaStatement.java:86` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/QueryJobCommand.java:29` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:409` |
| CSV or JSON result encoding | — | — | — | — |
| Streaming cursor | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/PangrovaRestClient.java:380` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaResultSet.java:401` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/SqlShell.java:353` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:409` |
| Retained task attempts | `queryDiagnostics().profile` | `PangrovaConnection.queryDiagnostics().profile` | `--query-diagnostics-action profile` | `Client.query_profile` |
| Cancellation | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/PangrovaRestClient.java:274` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaStatement.java:476` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/QueryJobCommand.java:59` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:287` |
| Client-side positional values | `SqlParameters.bind` | `PreparedStatement` | `--parameters-file` | `Client.submit(sql, parameters)` |
| Server-side prepared statements | — | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaStatement.java:66` | — | — |
| Table branches, tags and snapshots | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/CatalogMetadataClient.java:280` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaConnection.java:92` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/NativeCatalogCommand.java:22` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:768` |
| Catalog metadata | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/PangrovaRestClient.java:152` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaDatabaseMetaData.java:21` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/CatalogMetadataCommand.java:22` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:485` |
| Training datasets | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/DatasetClient.java` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaConnection.java:97` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/DatasetMetadataCommand.java` and `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/DatasetExportCommand.java` | `pangrova-client/pangrova-client-python/src/pangrova/dataset_client.py` |
| Dataset native Arrow IPC export | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/DatasetClient.java:135` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaConnection.java:97` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/DatasetExportCommand.java:50` | `pangrova-client/pangrova-client-python/src/pangrova/dataset_client.py:530` |
| Retained event history stages | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/DatasetClient.java:95` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaConnection.java:97` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/DatasetHistoryCommand.java` | `pangrova-client/pangrova-client-python/src/pangrova/dataset_history.py:70` |
| Stage import | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/PangrovaRestClient.java:175` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaConnection.java:103` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/StageImportCommand.java` | `pangrova-client/pangrova-client-python/src/pangrova/stage.py` |
| Versioned Blob range reads | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/PangrovaRestClient.java:168` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaConnection.java:85` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/MediaCommand.java:79` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:395` |
| Governed FILE | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/FileClient.java:45` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaConnection.java:109` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/FileOperationCommand.java` | `pangrova-client/pangrova-client-python/src/pangrova/files.py` |
| Server info | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/PangrovaRestClient.java:346` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaConnection.java:87` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/PangrovaCli.java:154` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:239` |
| Timeouts | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/PangrovaRestClientConfig.java:21` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/PangrovaDriver.java:168` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/PangrovaCli.java:220` | `pangrova-client/pangrova-client-python/src/pangrova/client.py:127` |
| Retry and failover | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/RetryableHttpExecutor.java:55` | inherited from the HTTP SDK | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/PangrovaCli.java:220` | `pangrova-client/pangrova-client-python/src/pangrova/_http.py:143` |
| Error-code extraction | `pangrova-client/pangrova-client-http/src/main/java/org/pangrova/client/http/RestResponseHandler.java:98` | `pangrova-client/pangrova-client-jdbc/src/main/java/org/pangrova/client/jdbc/JdbcExceptions.java:14` | `pangrova-client/pangrova-client-cli/src/main/java/org/pangrova/client/cli/SqlShell.java:164` | `pangrova-client/pangrova-client-python/src/pangrova/_http.py:154` |

Cancellation identifies an accepted submission. A cancellation acknowledgement
can precede the final Worker report and resource release. For detached CLI
jobs use `--query-job-action await --query-job-target drained` with the
original receipt. Python query handles expose `wait("DRAINED")`. Keep private
receipt files accessible only to the submitting principal.

Narrowed forms:

- **CLI Arrow result stream** is available through `--query-job-output` and
  explicit `--dataset-action export`; the interactive shell renders an ASCII table.
- **JDBC Arrow result stream** uses [statement IPC export](./jdbc.md#arrow-ipc-query-export)
  to a caller-owned channel.
- **JDBC streaming cursor** supports forward-only position checks with at
  most one row of lookahead. A last-row check can surface terminal errors.
- **CLI streaming** renders bounded pages of the same result cursor.
- **CLI training-dataset API** exposes `status`, `export`, `history-source`, `history-progress`,
  `history-range`, `history-materialize`, `history-head`, `history-enroll` and
  `history-export`. For a materialized range, `page` writes a new IPC file and
  candidate checkpoint. For a physical snapshot, use `physical-members` to
  discover starts and `physical-page` to export one member page.
  Confirm the output before reusing the candidate. The CLI keeps no
  interactive Dataset cursor. Java and Python SDKs also provide logical
  range and full snapshot streaming. JDBC exposes the same Java client via
  `PangrovaConnection.trainingDatasets()`. Java, JDBC, CLI and Python can materialize a
  [committed event range](../../sql-reference/streaming.md#read-a-range-of-committed-event-batches)
  as one Arrow IPC stream.
- **One background event merge** uses the original signed query receipt.
  Java and JDBC expose `resumeQuery`, Python exposes `resume_query`, and
  the [CLI](./cli.md#submit-one-background-event-merge) accepts
  `submit-history-merge` followed by `status` or `await`. All four require
  the original authentication for observation.
- **JDBC prepared statements** substitute literals on the client side; no
  statement is prepared on the server.
- **Python retry** applies to GET requests for health, liveness and server information.

## Behaviour that differs between clients

These differences are real and observable. They are the targets a cross-client
consistency harness must pin down.

1. **Error shape.** The HTTP SDK requires `errorCode` plus `message`, or a
   nested `error.type`, and otherwise raises a protocol exception carrying the
   HTTP status. The Python SDK falls back through `type`, `error_code` and
   `code`, and keeps `code=None` for an unparseable body. JDBC re-wraps the
   failure with a SQLState and a `[code] message` prefix. The CLI prints
   `Error [CODE]: …`.
2. **Default timeouts.** The HTTP SDK defaults to a 5 s connect and 30 s
   request timeout; JDBC overrides both from driver properties; the CLI supports
   connect, request and query timeout options with a 30-minute query default;
   the Python SDK uses a
   single 30 s HTTP timeout plus an 1800 s query budget.
3. **Session properties.** The HTTP SDK and Python SDK accept an arbitrary
   property map. JDBC forwards arbitrary `setClientInfo` values as session
   properties. Repeat `--session-property name=value` for CLI SQL submissions.
   The `--catalog` and `--schema` shortcuts share the same keys.
   To resume a durable SQL session in another client, pass both the session
   ID and its current revision. A successful `SET` advances the revision.
   Read the mutation receipt before sharing the new revision. The CLI takes
   `--sql-session-id`, `--sql-session-revision` and `--idempotency-key`.
4. **Secret handling.** Only the CLI can read a secret from an environment
   variable. The other three require the secret to be passed in process.
5. **Retries.** Java clients share the HTTP SDK retry policy for eligible
   requests. Python limits transport retries to `/v1/health`, `/v1/health/live`
   and `/v1/server/info`, with backoff for transient failures and unaccepted
   429 or 503 responses. Owner observation through approved alternatives
   requires signed authority. A detached CLI result claim is never replayed.
6. **Cancellation of an unknown query.** JDBC converts `NOT_FOUND` into a
   `SQLException`. The Python SDK returns `NOT_FOUND` and then attempts
   recovery.
7. **Result rendering.** The CLI renders an ASCII table by default and exposes
   Arrow IPC through `--query-job-output` or `--dataset-action export`. JDBC
   maps Arrow values to JDBC types. The HTTP SDK and Python SDK expose Arrow directly. The CLI also streams
   [table metadata](./cli.md#table-metadata) as JSON Lines.

## Verification scope

This matrix identifies the implemented client code paths. Local Java/Python
Arrow IPC and CLI Dataset-export fixtures exercise the actual SDK against
loopback REST and Flight, including exact page close, snapshot schema, caller
checkpoint ownership and local output publication. They do not prove deployed
Native Worker execution, object-store throughput or production-scale acceptance.
The packaged CLI test
`IndependentLocalProcessesE2ETest.packagedCliConsumesItsOriginalBoundQueryThroughMutualTls`
checks a detached bound query against the seeded score, the IPC digest and
the original query’s drained state. The suite `IndependentCatalogReferencesE2ETest` checks
Iceberg tags, branches and snapshot IDs through all four clients against the
catalog’s committed Iceberg metadata file. Other connectors require their
own verification.
