---
title: "CLI"
description: "Interactive SQL shell and script mode"
---

# CLI

Use the Pangrova CLI for interactive queries and scripted SQL execution.
Watch the [CLI Demo](./cli-demo.mdx) for a complete catalog, table, write,
and query example.


## CLI

The Pangrova CLI provides an interactive SQL shell. It waits for query status
changes on the accepting Coordinator endpoint. It displays large results
in groups of up to 128 rows. It prints the final row count and writes an
execution receipt only after confirming query success. If a query fails after
a group has been printed, treat the displayed rows as partial results.

### Launch

The executable CLI JAR includes the Arrow Flight client and IPC decoder
used to fetch query results.

Start a [configured local standalone instance](../quickstart.md) first. For a
trusted, isolated development instance using the NOOP authenticator:

```bash
bin/pangrova-cli.sh --host localhost --port 8080
```

`--help` (or `-h`) prints the accepted connection options and exits without connecting.

Basic authentication accepts `--user` with either `--password` or `--password-env <NAME>`; the environment form keeps the secret out of the process argument list, which other local processes can read. The two password sources are mutually exclusive.

Exit status: `0` on success or `--help`, `2` for an invalid invocation, and `1` for any other failure. Failures print a single `error: <reason>` line on standard error instead of a stack trace.

For a credential-bearing connection, use the service's real authentication
method and TLS options below. Do not disable authentication or endpoint
verification to connect a client.

### Command-Line Options

| Option | Default | Description |
|--------|---------|-------------|
| `--host <host>` | `localhost` | Coordinator host |
| `--port <port>` | `8080` | Coordinator port |
| `--catalog <name>` | — | Default catalog |
| `--schema <name>` | — | Default schema |
| `--session-property <name=value>` | — | Repeat for each SQL submission property. Values may contain additional equals signs. |
| `--server-action info` | — | Check API compatibility and print server identity as JSON. Accepts only connection options. |
| `--catalog-action <list/schemas/tables>` | — | List visible catalogs, schemas or tables via REST |
| `--catalog-action <branches/tags/snapshots/files/manifests/partitions/indexes>` | — | Stream table metadata in JSON Lines over the configured SQL and Flight connection |
| `--catalog-name <name>` | — | Required for every catalog action except `list` |
| `--schema-name <name>` | — | Required for `tables` and table metadata |
| `--table-name <name>` | — | Required for table metadata |
| `--file <path>` | — | Execute one complete statement from a regular UTF-8 SQL file up to 8 MiB. |
| `--parameters-file <path>` | — | Bind an ordered JSON array of scalar values to `?` in the SQL file. |
| `--output <path>` | stdout | Write batch results to a new file; requires `--file` |
| `--execution-receipt <path>` | — | Write a new JSON execution receipt after consuming results and confirming FINISHED; requires `--file` |
| `--sql-session-action <open/head/receipt/close>` | — | Execute one standalone durable session lifecycle operation; incompatible with SQL batch options |
| `--sql-session-id <uuid>` | — | Exact session identity for head/receipt/close or selected SQL batch |
| `--sql-session-revision <revision>` | — | Exact durable revision for selected SQL batch; requires `--file`, session ID and key |
| `--idempotency-key <key>` | — | Retained caller key for session open or selected SQL batch |
| `--sql-session-lifetime-ms <integer>` | — | Open-only lifetime, 1,000 through 86,400,000 milliseconds |
| `--query-id <id>` | — | Exact query identity for an accepted SET receipt (UUID) or query diagnostics |
| `--timezone <zone>` / `--locale <tag>` | — | Optional timezone ID and BCP 47 locale, session open only |
| `--query-timeout <duration>` | `30m` | Query deadline for status and result reads (for example `30s`, `5m`, `1h`) |
| `--token <token>` | — | Bearer authentication; mutually exclusive with user/password |
| `--token-env <name>` | — | Read a Bearer token from an existing environment variable; mutually exclusive with other credential sources |
| `--user <user>` / `--password <password>` | — | UTF-8 Basic authentication; both must be supplied |
| `--ssl <true/false>` | `false` | Use TLS for REST and require the actual result endpoint to advertise TLS |
| `--ssl-trust-store <path>` / `--ssl-trust-store-password <password>` | — | JKS/PKCS12 trust-store settings for REST HTTPS only |
| `--result-tls-root-ca <path>` | — | PEM result-channel trust roots; requires the actual endpoint to advertise TLS |
| `--result-tls-certificate-chain <path>` / `--result-tls-private-key <path>` | — | PEM client certificate and key for result-channel mutual TLS; both and explicit result trust roots are required |
| `--query-diagnostics-action <history/profile>` | — | Observe one exact query without recovering its receipt |
| `--query-profile-source <current/history>` | — | Required for profile only; select actual current Coordinator or durable history |
| `--media-action describe` / `--media-action read` | — | Resolve a versioned Blob or read a pinned byte range |
| `--media-catalog`, `--media-schema`, `--media-table`, `--media-column` | — | Exact published cell coordinates |
| `--media-version`, `--media-row-id` | — | Positive version and nonnegative stable row ID |
| `--media-manifest`, `--media-offset`, `--media-length`, `--media-output` | — | Required for reads. Use the descriptor digest, zero-based byte offset, positive byte count and a new output path. |
| `--dataset-action history-source` / `--dataset-stream <name>` | — | Discover the original commit execution ID of a retained stream |
| `--dataset-action history-progress` / `--dataset-stream <name>` | — | Inspect the latest committed data batch and its Lance base |
| `--dataset-action history-range` / `--dataset-stream <name>` | — | List a closed interval of committed batches using `--dataset-history-request` |
| `--dataset-action history-materialize` / `--dataset-stream <name>` | — | Export all stages of a committed interval to a single new IPC file |
| `--dataset-action history-head` / `--dataset-stream <name>` | — | Pin the latest committed batch to a separate read version |
| `--dataset-action history-enroll` / `--dataset-history-request <path>` | — | Enroll or reopen one exact retained Dataset version |
| `--dataset-action history-export` / `--dataset-checkpoint <token>` | — | Export one complete retained stage. Supply the same request file and a new `--dataset-output`. Omit the checkpoint for the first stage. |
| `--dataset-action status` | — | Observe one exact logical Dataset version without opening a read |
| `--dataset-catalog <name>` / `--dataset-schema <name>` / `--dataset-name <name>` | — | Explicit Dataset identity; all three required |
| `--dataset-version <integer>` | — | Exact positive signed 64-bit version; no implicit latest selection |
| `--dataset-action export` / `--dataset-output <path>` | — | Export one published immutable Dataset to a new local Arrow IPC stream |
| `--dataset-action physical-members` / `--dataset-member-limit <n>` | — | Discover 1–256 member starts, with optional `--dataset-member-after` |
| `--dataset-action physical-page` / `--dataset-member <token>` | — | Export one physical snapshot page for an original member start |
| `--dataset-action page` / `--dataset-output <path>` | — | Export one bounded materialized page as an independent Arrow IPC stream |
| `--dataset-checkpoint-out <path>` / `--dataset-checkpoint-in <path>` | — | Page and physical-page require a new candidate file. To resume, supply the last confirmed checkpoint for the same mode |
| `--dataset-page-rows <integer>` | Server page bound | Optional positive signed 64-bit cap on page. Required for physical-page within the advertised bound |
| `--dataset-start <integer>` / `--dataset-stop <integer>` | — | Materialized export requires an explicit nonempty half-open ordinal range |
| `--dataset-columns <JSON array>` | Published columns | Materialized export's exact ordered projection; snapshot exports the full defined projection |
| `--stage-import-action <submit/status/sources/cancel/await>` | — | Execute one standalone authorized Stage lifecycle action |
| `--stage-import-request <path>` | — | Submit-only canonical bounded JSON request file |
| `--stage-import-id <uuid>` | — | Exact Stage job identity for status, sources, cancellation or await |
| `--stage-source-offset <integer>` | 0 | Sources-only page offset |
| `--stage-source-limit <integer>` | 64 | Sources-only page size, 1 through 128 |
| `--stage-import-timeout <duration>` | — | Await-only explicit deadline, without implicit cancellation |

Result-channel PEM settings are independent of REST trust stores and do not
change the REST URL scheme. Certificate and hostname verification remain enabled;
the client never upgrades or rewrites an advertised plaintext result endpoint.
Closing a client with a live result consumer or reader fails visibly, seals new
fetches, and retains its owners; retry close after the actual stream exits.

Use TLS for credential-bearing connections. Command-line credentials can be
visible in process listings; do not include real secrets in saved commands or logs.
The shell consumes a readable RUNNING result stream through EOF before waiting
for FINISHED. The same query deadline also bounds result reads; failed, cancelled,
or undecodable output is never displayed as a successful result.

The `PANGROVA_COORDINATOR_URL` environment variable (for example
`http://host:8080`) is parsed into `--host`/`--port` when those options are not
given explicitly.

### Observe query diagnostics

```bash
bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --query-diagnostics-action history --query-id "$QUERY_ID"

bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --query-diagnostics-action profile --query-id "$QUERY_ID" \
  --query-profile-source history
```

History returns only the exact query ID and recorded state. Profile requires an
explicit source: `current` observes the selected Coordinator's retained profile;
`history` reads durable audit history. The bounded JSON output preserves the
audit totals, complete available task attempts, Native counters and execution
graph, **omitting the original SQL text** from the profile document. The Java
and Python APIs provide the complete authorized profile when needed.

These are diagnostic observations, not assertions of physical drain or result
access. A recorded failure remains a successful observation and exits zero.
Missing or invalid responses exit nonzero without a success object. The CLI
does not submit SQL, cancel a query, recover a receipt, or retry the diagnostic
request. Use the detached query job status operation for a live owner-bound
receipt instead. Other actions and batch options cannot be combined with
these diagnostics.

### Observe a Dataset version

```bash
bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --dataset-action status \
  --dataset-catalog lake --dataset-schema training --dataset-name samples --dataset-version 42
```

This performs one bounded, authenticated metadata observation through the same
Java REST client as other CLI operations. It writes one JSON object to stdout
with the exact identifier in `id` (`catalog`, `schema`, `name`, `version`),
lifecycle state, read strategy and capability, schema and manifest digests,
retention time, columns, source versions, and any available materialized row
count and generation metadata. Absent metadata remains JSON null.

The command exits zero when the selected version was observed successfully,
even when its state is not `PUBLISHED`. It exits nonzero without a success
object on a failed request or invalid response. An observation is not a read
lease, proof of current availability, or authorization to read retained files.
It neither submits a query nor starts a Dataset read, and cannot be combined
with other standalone actions or SQL batch options.

### Export a published Dataset to Arrow IPC

Export a retained logical snapshot without inventing global row ordinals:

```bash
bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --dataset-action export \
  --dataset-catalog lake --dataset-schema training --dataset-name samples --dataset-version 42 \
  --dataset-output /private/snapshot.arrow --query-timeout 30m
```

For an ordered materialization, select the exact nonempty logical range and
optionally its ordered columns as a JSON string array:

```bash
bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --dataset-action export \
  --dataset-catalog lake --dataset-schema training --dataset-name samples --dataset-version 43 \
  --dataset-start 0 --dataset-stop 100000 --dataset-columns '["id","payload"]' \
  --dataset-output /private/range.arrow --query-timeout 30m
```

The CLI uses the existing exact Java Dataset/Flight path. A materialized
export plans bounded pages and closes each admitted page before the next,
while a snapshot exports its complete defined projection and reports only
observed rows. The native Arrow IPC stream is written to a private local
draft, forced and published atomically as a new file only after terminal
query success and accepted read-close intent. Existing output is not
replaced. One JSON receipt includes the exact version/source lineage,
manifest/schema digests, projection, optional ordinal range, observed row
count, file byte length and SHA-256. This receipt is local file integrity,
not server read authority, a stable snapshot row count or an application
checkpoint. The operation never combines with other standalone actions or SQL.

### Resume one materialized page at a time

Use `page` for an independently readable Arrow IPC stream per invocation.
Keep the **original** version, range and ordered projection unchanged.
For example, to consume ordinals 100 through 999 from version 43, start with
two new paths in an owner-only directory.

```bash
read_page=(bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --dataset-action page \
  --dataset-catalog lake --dataset-schema training --dataset-name samples --dataset-version 43 \
  --dataset-start 100 --dataset-stop 1000 --dataset-columns '["id","payload"]' \
  --dataset-page-rows 200 --query-timeout 5m)
"${read_page[@]}" --dataset-output /private/one.arrow --dataset-checkpoint-out /private/one.json
```

The server can choose fewer rows than the optional positive row limit.
The receipt reports the actual half-open page in `start` and `stop`, plus
`observedRows`, `nextPosition`, `complete`, immutable object accounting,
the IPC length and digest (`bytes`, `sha256`) and `checkpointSha256`.
Read and verify the file and durably confirm that interval in your application.
If `complete` is false, pass the confirmed JSON file to the next invocation.

```bash
"${read_page[@]}" --dataset-checkpoint-in /private/one.json \
  --dataset-output /private/two.arrow --dataset-checkpoint-out /private/two.json
```

Each call authenticates again and reopens the exact published version.
The [Java and Python range checkpoint](python-training.md) uses version 2
JSON. Supply an owner-readable, owner-only regular file up to 16 MiB.
The CLI checks the original selection, manifest, schema, sources, retention,
order and next ordinal. A different selection or a complete checkpoint fails
before planning a page. Checkpoints contain no grant or proof of consumption.
Use only your own trusted, confirmed checkpoint. The CLI never infers
progress from a directory, retries an ambiguous read or changes an old cursor.

After the read finishes and close is accepted, the CLI publishes the complete
Arrow file first and the candidate checkpoint second. Both are private new
files. The two publications and your application state are separate operations.
An interruption can leave a complete Arrow file without a checkpoint or both
files without a success receipt. Reconcile the files with your last confirmed
application state before choosing a restart point. Only materialized nonempty
ranges support ordinal resume.

### Discover and resume physical snapshot members

For a published snapshot whose status advertises `physicalRead`, discover
one metadata page of immutable member starts. Use the explicit Dataset ID
and version on every command.

```bash
snapshot=(bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --dataset-catalog lake --dataset-schema training \
  --dataset-name samples --dataset-version 42)
"${snapshot[@]}" --dataset-action physical-members --dataset-member-limit 64
```

The JSON result identifies the manifest and plan. Each element of `starts`
is the start token of one member. When `nextAfter` is non-null, pass it as
`--dataset-member-after` for the next metadata page. Discovery opens no
Flight read and confirms no rows. A member token identifies a location
within the plan. It grants no data access.

Set `MEMBER` to one returned start. Use a positive page size up to the
advertised `maxPageRows` and the same ordered columns on every page.

```bash
physical=("${snapshot[@]}" --dataset-action physical-page --dataset-member "$MEMBER" \
  --dataset-page-rows 2 --dataset-columns '["id"]')
"${physical[@]}" --dataset-output /private/part1.arrow --dataset-checkpoint-out /private/part1.json
```

After confirming the first file with your consumer, continue only if the
receipt reports `exhausted: false`. Keep the original member start.

```bash
"${physical[@]}" --dataset-checkpoint-in /private/part1.json \
  --dataset-output /private/part2.arrow --dataset-checkpoint-out /private/part2.json
```

The CLI checks the physical plan, member, snapshot digests, and projection
on resume. The same private file and publication rules as for
[materialized pages](#resume-one-materialized-page-at-a-time) apply.
A physical checkpoint holds a member-local position that may skip numbers.
A full page requires another call to determine exhaustion. The last call
can produce a valid schema-only Arrow stream and an exhausted checkpoint
with the same confirmed position. Only the requested columns enter the
output. No global ordinal or snapshot row count is inferred. Start each
new member without the previous member's checkpoint.

### Pin the latest committed event batch

For [a committed head read](../../sql-reference/streaming.md#read-the-latest-committed-event-batch),
save a request with only `definition` in `head.json`. Omit
`source_snapshots` from that definition. Use a fresh read version.

```bash
bin/pangrova-cli.sh --dataset-action history-head --dataset-stream orders_stream \
  --dataset-catalog events_catalog --dataset-schema default \
  --dataset-name orders_head --dataset-version 1 --dataset-history-request head.json
```

The receipt contains `source` and `history`. For `history-export`, keep
the same version and definition, add `source.originalCommitExecutionId`
as the top-level `originalCommitExecutionId` and restore
`definition.source_snapshots` using the returned qualified table name
and decimal `source.baseSnapshotId` as a string. This keeps the export
bound to the recorded commit as ingestion continues.

### Inspect the latest committed event batch

```bash
bin/pangrova-cli.sh --dataset-action history-progress --dataset-stream orders_stream
```

The [progress response](./rest-api.md#inspect-retained-event-progress) reports
the rows, stages and bytes in the latest nonempty batch. Control events alone
leave this selection unchanged. Check `source.baseSnapshotId` for the original
base and `baseVersion` for the current base. The command leaves the stream
running and does not pin a read. To freeze that batch, save
`source.originalCommitExecutionId` and use it with `history-enroll`.

### List committed batches

Save the required `lastExecutionId` and optional `firstExecutionId` in
`range.json`. Use execution IDs returned by `history-source`. Both endpoints
are included. Omitting the first starts at the current generation's first
commit. The [range API](../../sql-reference/streaming.md#read-a-range-of-committed-event-batches)
rejects requests over 64 batches.

```bash
bin/pangrova-cli.sh --dataset-action history-range --dataset-stream orders_stream \
  --dataset-history-request range.json
```

The JSON array contains authorized sources in commit order.

To export the entire interval into one Arrow IPC file, add a `definition`
object to the range request. Use the same projection and retention as for
`history-head`. Omit source selectors. Save it as `materialize.json`.
Reserve consecutive Dataset versions starting at `--dataset-version`, one
per batch, and supply a new output path.

```bash
bin/pangrova-cli.sh --dataset-action history-materialize --dataset-stream orders_stream \
  --dataset-catalog events_catalog --dataset-schema default --dataset-name orders_range \
  --dataset-version 1 --dataset-history-request materialize.json --dataset-output orders.arrow
```

The CLI publishes the file after every stage has finished and closed.
The receipt includes `batches` in commit order, the file length in `bytes`
and its `sha256`. Each batch identifies its source, immutable read version,
stage and row counts, and final checkpoint. Repeating an identical export
to a new path reuses the original versions until retention expires.

### Read a frozen event history

Use [retained event history](../../sql-reference/streaming.md) when the
stream may advance during training. Select the original commit explicitly.
Save a JSON request file containing exactly `originalCommitExecutionId`
and `definition`. Use the commit returned by `history-source` and the
Dataset definition for that source. The CLI reads a single JSON object
up to 16 MiB. Duplicate keys and trailing documents are rejected.

```bash
bin/pangrova-cli.sh --dataset-action history-source --dataset-stream orders_stream

version=(--dataset-catalog events_catalog --dataset-schema default \
  --dataset-name orders_frozen --dataset-version 1 \
  --dataset-history-request frozen.json)
bin/pangrova-cli.sh --dataset-action history-enroll "${version[@]}"
bin/pangrova-cli.sh --dataset-action history-export "${version[@]}" \
  --dataset-output first.arrow
```

Include the usual connection and Flight TLS options for your deployment.
Export reopens the original version, streams one stage and checks the next
stage before publishing the Arrow file. Verify `bytes` and `sha256` and
save the receipt with that file. If `complete` is false, supply the returned
`nextCheckpoint` as `--dataset-checkpoint` with the same request file and
a fresh output path. The `completedCheckpoint` records the stage just
exported. It cannot start a new export. If the receipt is lost, use the
same input checkpoint with another new output path.

The `indexProgress` object accompanies the completed stage. Compare
`shardVersion` only for matching `shardScopeSha256` values. The
`indexedSstables` count describes the frozen primary-key and Bloom files
held for that shard version. See the [retained history fields](../../sql-reference/streaming.md)
for the full receipt and its scope.

### Bind values to SQL

For a file containing `SELECT score-? FROM orders WHERE id=?`, save
`[-3, 42]` in a separate private JSON file. Supply both files together.

```sh
bin/pangrova-cli.sh --file query.sql --parameters-file values.json
```

Batch execution, a selected SQL session and detached job submission all
bind before creating a receipt. The SQL digest covers the submitted text
including rendered values. Protect SQL logs and parameter files accordingly.
Markers inside comments, strings or quoted identifiers are ignored.
Use null, booleans, strings and numbers within the SQL numeric range.
The values file accepts one array of up to 65,536 scalars. Each input and
the resulting UTF-8 SQL must fit in 8 MiB. Missing or excess values fail
locally. Keep inputs separate from result files, receipts and locks.

### Submit one background event merge

Use the [frozen history request](#read-a-frozen-event-history) and `version`
array above. The merge requires an unexpired enrollment on the empty version 2
base, an authorized owner and the [single-stage merge prerequisites](../../sql-reference/streaming.md#submit-one-background-merge).
Use a private directory, the same Coordinator and the same authentication
for every command. Set `MERGE_KEY` to one unique idempotency key for this operation.

```bash
umask 077
bin/pangrova-cli.sh --dataset-action history-enroll "${version[@]}" > /private/enrollment.json
bin/pangrova-cli.sh --query-job-action submit-history-merge \
  --dataset-history-request /private/enrollment.json --idempotency-key "$MERGE_KEY" \
  --query-job-receipt /private/merge.json
bin/pangrova-cli.sh --query-job-action await --query-job-target drained \
  --query-job-timeout 10m --query-job-receipt /private/merge.json
bin/pangrova-cli.sh --dataset-action history-progress --dataset-stream orders_stream
```

Submission reads the **output** of `history-enroll` (up to 1 MiB).
Use a new, private POSIX receipt path. The CLI records the key and a digest
of the operation, Dataset identity and manifest before sending a single
request. Keep the accepted receipt private. The CLI refuses to overwrite
it or an unconfirmed marker. An accepted query can be observed with
`status` or `await` and cancelled with `cancel` as described below.
A merge has no result to consume.

Check `FINISHED` and `drained: true`. For the same original commit, verify
`mergedIntoVersion` and `baseVersion` are both 3 and `baseRowCount` equals
the batch's `committedRows`. If the head moved, ask the operator to verify
the original publication by query ID. If acceptance is unknown, preserve
the original key and marker for reconciliation. Never substitute a new key
or a new receipt path to repeat the write.

### Detached query job lifecycle

Submit one existing SQL file and retain the returned owner authority for
later control, without running the synchronous result-consumption shell.

```bash
bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --query-job-action submit \
  --file /private/query.sql --query-job-receipt /private/query-job.json
```

The local SQL text is limited to 8 MiB of valid UTF-8; the deployment's
configured HTTP request limit still applies. Submit may use the
same `--catalog`, `--schema`, `--session-property` or explicit selected durable session
`--sql-session-id`, `--sql-session-revision`, and `--idempotency-key` as
ordinary batch SQL. It creates a new permission-protected receipt on a
POSIX-capable filesystem; use a private caller-owned directory. Before
sending SQL, it durably records an unconfirmed marker with the exact
idempotency key and SQL SHA-256 (not the SQL text). The same key is sent in
the existing acceptance request and retained with the actual receipt. Only
an actual accepted owner receipt is durably published as accepted. An
existing receipt, including an unconfirmed marker, is never silently
replaced by a new submission. Keep it and reconcile an unknown outcome
explicitly; the CLI does not retry unknown non-idempotent SQL.

Use the same deployment and authentication for subsequent commands:

- `--query-job-action status --query-job-receipt /private/query-job.json`
  obtains one current owner-bound observation (optional
  `--query-job-timeout`, default 30 seconds).
- `--query-job-action cancel --query-job-receipt /private/query-job.json`
  requests cancellation once, returning the actual outcome. Accepted
  cancellation is a request, not terminal or drain evidence.
- `--query-job-action await --query-job-receipt /private/query-job.json
  --query-job-target terminal --query-job-timeout 10m` observes until the
  selected milestone. Choose `drained` to require actual drain evidence.
  The exit status proves the requested observation, not SQL success:
  inspect the returned state. A timeout does not cancel the query.

The receipt contains private owner and result route authority; never log or
share that file. Stdout contains query identity, state, disposition and
observed outcomes, not route or result tickets. Status, cancel and await
do not consume query results or establish that a result was fetched.

For explicit one-time detached result consumption, use a new dedicated file:

```bash
bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --query-job-action consume \
  --query-job-receipt /private/query-job.json \
  --query-job-output /private/result.arrow --query-job-timeout 10m
```

For a private Flight CA, add `--result-tls-root-ca /private/root.pem` to
`consume`. For mutual TLS, also supply `--result-tls-certificate-chain
/private/client.pem` and `--result-tls-private-key /private/client-key.pem`.
The CLI requires a TLS result endpoint when these options are set.
The REST trust store and the query receipt do not supply Flight credentials.
Check the PEM files before consumption because a claimed read cannot be retried.

The CLI observes the existing query owner without submitting SQL again. The
native Flight stream is written batch by batch as Arrow IPC, retaining
actual schema, dictionaries, nulls and data types without formatting or
materializing the entire result. A private claim is forced before DoGet.
Only actual EOF, successful terminal state, actual drain and a forced
complete file permit no-replace publication. The JSON receipt reports
observed rows, bytes and SHA-256, not stream tickets. A failed or uncertain
claim is never automatically replayed or implicitly cancelled. A process
failure may leave a private unpublished draft (or a published complete
file with an unconfirmed receipt); reconcile the original query rather
than requesting its result again. An observed successful operation with
no result set reports NO_RESULT and creates no output. Empty tabular
results still produce a valid Arrow schema.

### Read a versioned media range

Use a stable row ID from a [managed Blob table](../connectors/lance.md#managed-blob-v2-on-s3).
The descriptor request returns `absent`, `sizeBytes` and `manifestSha256`. An absent
value means SQL NULL. An empty value has size zero. Only a present value with
enough bytes can satisfy a read.

```bash
cell=(--media-catalog lake_lance --media-schema sales --media-table assets
      --media-column payload --media-version 5 --media-row-id 4)
bin/pangrova-cli.sh "${cell[@]}" --media-action describe
```

Set `MANIFEST` to the returned SHA-256 digest. For a value of at least 70,017
bytes, read 70,000 bytes starting at offset 17. Supply the same connection,
authentication and Flight options for both commands.

```bash
bin/pangrova-cli.sh "${cell[@]}" --media-action read --media-manifest "$MANIFEST" \
  --media-offset 17 --media-length 70000 --media-output clip.bin
```

The CLI verifies the manifest before fetching data and checks each window
of up to 65,536 bytes against the same descriptor. Each query has its own
`--query-timeout`. The CLI publishes a private file only after the whole range
has been written. It refuses an existing output path. The JSON receipt includes
the range length in `bytes` and the output digest in `sha256`.

### Authorized FILE observations

The CLI reuses the Java FILE SDK for named Stage and Volume objects. Choose one
standalone `--file-action`, not SQL or a Stage import action. Supply the exact
FILE space identity and the reachable Worker origins explicitly; Worker trust
roots are separate from Coordinator REST trust.

```bash
bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --file-worker-origins https://worker.example.test:8443 \
  --file-worker-ca /approved/worker-ca.pem --file-action stat \
  --file-kind stages --file-catalog lake --file-schema raw --file-space media \
  --file-path images/example.jpg
```

- `metadata` prints actual provider metadata, including nullable version or
  digest fields. `stat` requires a real current version and prints the exact
  observed FILE version receipt, in the same canonical JSON shape as the
  `file` member of a download checkpoint and the Python `FileVersion.to_dict()`.
  Save this metadata in a private application-owned file when needed for a
  later exact conditional operation.
- `list` prints exactly one live bounded page. Use `--file-prefix` (default root),
  `--file-page-size` (1–1000, default 1000), and the returned `nextPageToken`
  as `--file-page-token` for the next page. There is no implicit full listing
  or snapshot promise. `--file-page-token=<opaque>` also preserves values that
  start with a dash. Continue until `nextPageToken` is null before inferring
  that a listing is exhausted.
- All actions require `--file-kind stages|volumes`, `--file-catalog`,
  `--file-schema`, `--file-space`, and `--file-worker-origins` (comma-separated
  explicit origins). `metadata` and `stat` additionally require `--file-path`.
  Worker transport defaults to HTTPS, system trust, a 30-second deadline, and
  1 MiB chunks. `--file-worker-ca`, `--file-timeout`, and `--file-chunk-bytes`
  configure the existing SDK. Plain HTTP needs explicit
  `--file-allow-plain-http true` for local development; it is forbidden with
  a TLS Coordinator.

Each successful operation writes one typed JSON receipt to stdout; bad
arguments and service failures exit nonzero without a successful receipt. No
SQL, provider credentials, raw signed grant or independent transport is added.

### Bounded FILE download and resume

Use a dedicated local destination and checkpoint path. The download command
creates a new file by default and never overwrites existing data. It observes
one current FILE version, streams at most one configured window at a time,
forces the local bytes, and atomically persists the corresponding canonical
`FileRangeCheckpoint` before proceeding. At most 64 MiB per window (default
64 MiB) and at most the configured SDK chunk size are held/read at a time.

```bash
bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --file-worker-origins https://worker.example.test:8443 \
  --file-worker-ca /approved/worker-ca.pem --file-action download \
  --file-kind stages --file-catalog lake --file-schema raw --file-space media \
  --file-path images/example.jpg --file-destination /private/example.part \
  --file-checkpoint /private/example-checkpoint.json --file-window-bytes 16777216
```

After an interruption, run the same command with `--file-resume true`.
The resumed version comes exclusively from the existing checkpoint, not a
fresh HEAD. A changed current version fails instead of combining object
versions. The CLI verifies the local extent against confirmed progress and
truncates at most one explicitly selected window of unconfirmed tail before
reading that window again. Preserve the same dedicated local destination and
its confirmed bytes; this receipt tracks confirmed offsets, not a digest of
all previously stored bytes. An already complete checkpoint verifies the
expected local size and performs no Coordinator or Worker request.

The local output may be partial until the successful completion receipt;
this is a caller-owned file, not an atomic final publication promise. Use a
private directory, do not modify or share its destination/checkpoint between
owners, and reserve the checkpoint's `.lock` sidecar for the CLI: it uses
exclusive file locks and durable same-directory atomic receipt updates.
Unsupported local atomic/durability semantics fail rather than weakening the
checkpoint. Successful stdout is the canonical complete checkpoint JSON;
failures exit nonzero without a success receipt. A zero-byte object completes
without a range request.

### Bounded FILE upload and multipart recovery

Select the protocol explicitly. `--file-upload-mode single` sends exactly one
binary object request (including zero bytes, up to 5 GiB), with no resume or
hidden retry. Multipart supports a known positive length and an explicit
content type through the existing SDK; the Worker advertises 64 MiB parts
and at most 10,000 parts. Both modes stream in configured bounded chunks.

```bash
bin/pangrova-cli.sh --host coordinator.example.test --port 8443 --ssl true \
  --token-env PANGROVA_TOKEN --file-worker-origins https://worker.example.test:8443 \
  --file-worker-ca /approved/worker-ca.pem --file-action upload \
  --file-kind stages --file-catalog lake --file-schema raw --file-space media \
  --file-path audio/sample.wav --file-source /private/sample.wav \
  --file-upload-mode multipart --file-content-type audio/wav \
  --file-upload-receipt /private/upload.json --file-result-receipt /private/result.json
```

Multipart stores the sensitive session token and the full source/part
SHA-256 commitment in the canonical SDK upload receipt before any part is
sent. Each part and completion attempt is durably recorded before sending;
validated part acknowledgements are forced before moving to the next part.
The CLI acquires a shared file lock on each actual source-read channel and
an exclusive receipt-sidecar lock for the session. Keep the source unchanged
between operations and preserve the private receipt. The optional result
receipt is a separate new file containing the actual completed `FileVersion`,
forced before a success receipt is printed to stdout.

Restore a clean acknowledged multipart state with the same command and
`--file-resume true`. The logical location, source length and content type
must match the retained receipt. The SDK verifies the actual streamed bytes
against the source part digest. An uncertain part or completion does not
resume or replay automatically. Explicit abort uses
`--file-action abort-upload --file-upload-receipt /private/upload.json`
with the same logical FILE identity, before completion was attempted.
Do not abort an uncertain completion: reconcile actual provider/object
proof first. A failed begin without a returned/persisted token or a failed
final result publication may leave an unknown outcome; the CLI never
fabricates a completion receipt or automatically creates another upload.

The upload receipt contains an opaque token, so keep it in a private
application-owned directory and do not log/share it. The CLI does not print
that token on success or failure. A successful single or multipart upload
prints the actual `FileVersion`; an explicit successful abort prints an
acknowledgement, not a claim that every historical object was deleted.

### Exact FILE deletion and explicit delivery links

`delete` requires the observed canonical `FileVersion` receipt from `stat`
or a successful upload. With the same logical FILE identity and deployment,
supply `--file-path` and `--file-version-receipt /private/result.json`.
The CLI verifies the receipt matches the requested location before sending
the existing exact-version delete request. It does not acquire a fresh
version, retry an uncertain outcome, or imply that historical versions
and physical storage have been reclaimed. Only the actual successful
acknowledgement produces a JSON receipt containing `deleted: true` and
the original canonical `file` identity.

`presign` requires `--file-path` and `--file-url-mode read|write`; optionally
specify `--file-url-ttl` (seconds, 1–604800; default 120). It prints the actual
provider URL receipt only when the configured provider supports that request.
The returned bearer URL is sensitive: capture stdout privately and do not log
or share it unintentionally. The CLI never visits this URL.

`stage-url` requires a Stage, not a Volume, and an explicit `--file-path`.
It returns the existing authenticated stable Stage link to the source object.
It is not a bearer grant or a historical-version receipt. The CLI does not
visit the link. As with other FILE actions, supply the exact logical identity,
Coordinator authentication and explicit Worker configuration; incompatible
arguments or a failed service request produce nonzero exit status.

### Interactive Mode

```
$ bin/pangrova-cli.sh --host localhost --port 8080
██████╗   █████╗  ███╗   ██╗  ██████╗  ██████╗   ██████╗  ██╗   ██╗  █████╗
██╔══██╗ ██╔══██╗ ████╗  ██║ ██╔════╝  ██╔══██╗ ██╔═══██╗ ██║   ██║ ██╔══██╗
██████╔╝ ███████║ ██╔██╗ ██║ ██║  ███╗ ██████╔╝ ██║   ██║ ██║   ██║ ███████║
██╔═══╝  ██╔══██║ ██║╚██╗██║ ██║   ██║ ██╔══██╗ ██║   ██║ ╚██╗ ██╔╝ ██╔══██║
██║      ██║  ██║ ██║ ╚████║ ╚██████╔╝ ██║  ██║ ╚██████╔╝  ╚████╔╝  ██║  ██║
╚═╝      ╚═╝  ╚═╝ ╚═╝  ╚═══╝  ╚═════╝  ╚═╝  ╚═╝  ╚═════╝    ╚═══╝   ╚═╝  ╚═╝
Distributed SQL for open lakehouses
Open-source lakehouse analytics and AI retrieval.
Calcite planning · Velox execution · Arrow Flight · Iceberg · Paimon · Lance

Pangrova SQL Shell. Type \q or exit to quit.
End statements with ';'. Results are paged in groups of up to 128 rows.

pangrova> SELECT 1 + 1 AS result;
+--------+
| result |
+--------+
|      2 |
+--------+
1 row

pangrova> SHOW CATALOGS;
```

Type `\q` or `exit` to quit. Statements that produce no result set print
`OK (no result set)`.

### Terminal Presentation

Interactive terminals render the Pangrova wordmark, colored prompt, styled table
headers, muted metadata, and colored success or error messages. The launcher
detects terminal width, with `COLUMNS` as an optional override. Below 80 columns,
the CLI switches to a compact wordmark. Color is disabled automatically for
piped or redirected output and whenever `NO_COLOR` is set; `TERM=dumb` also
disables it.

### Server version

Run `bin/pangrova-cli.sh --server-action info` with the usual connection
options. The command exits unsuccessfully if the advertised API range
excludes this client. The JSON includes `server_name`, `api_version`,
`min_api_version` and, when available, `server_version`.

### SQL defaults and catalog discovery

List visible tables, then resolve unqualified names in a SQL file using the
same catalog and schema.

```bash
bin/pangrova-cli.sh --catalog-action tables --catalog-name lake --schema-name training
bin/pangrova-cli.sh --file query.sql --session-property catalog=lake --session-property schema=training
```

Session properties apply to every SQL submission in the interactive shell,
to batch execution and to `--query-job-action submit`. Duplicate names,
including collisions with `--catalog` or `--schema`, are rejected. Use
nonempty values and names without whitespace. Keep credentials out of
command-line properties. Standalone metadata and lifecycle actions reject
`--session-property`.

### Table metadata

To inspect a versioned Iceberg table, supply all three identifier components
separately. Add your usual authentication and Flight TLS options.

```bash
bin/pangrova-cli.sh --catalog-action tags --catalog-name lake --schema-name training --table-name frames
```

Choose `branches`, `tags`, `snapshots`, `files`, `manifests`, `partitions` or
`indexes` according to connector support. The CLI submits a native metadata
query and streams one JSON object per line. The first event is `schema` with
ordered `columns`. Each `row` carries a `values` array in that order. Use a
parser that preserves signed 64-bit integers for snapshot IDs. A successful
empty result has a schema and a `complete` event with `rows` equal to zero.
Require both a zero exit code and the final `complete` event with its
`query_id` and row count. Earlier rows alone cannot confirm success. The
`--query-timeout` budget includes waiting for the query to drain.

### Durable SQL session lifecycle

A Coordinator with the [durable Session prerequisites](../../sql-reference/session.md)
supports four standalone lifecycle actions. Supply the existing REST connection,
TLS and authentication options. For example, with a configured token environment
variable:

```bash
bin/pangrova-cli.sh --host coordinator.example --port 443 --ssl true \
  --token-env PANGROVA_TOKEN --sql-session-action open \
  --catalog warehouse --schema sales --timezone UTC --locale zh-CN \
  --sql-session-lifetime-ms 300000 --idempotency-key open-sales-job
```

Open emits the server's revision-zero JSON receipt to stdout. Retain the exact key
and request after an uncertain response. Use the actual returned session UUID, and
the accepted SET query UUID for a specific assignment receipt:

```bash
bin/pangrova-cli.sh --host coordinator.example --port 443 --ssl true \
  --token-env PANGROVA_TOKEN --sql-session-action head --sql-session-id "$SESSION_ID"

bin/pangrova-cli.sh --host coordinator.example --port 443 --ssl true \
  --token-env PANGROVA_TOKEN --sql-session-action receipt \
  --sql-session-id "$SESSION_ID" --query-id "$SET_QUERY_ID"

bin/pangrova-cli.sh --host coordinator.example --port 443 --ssl true \
  --token-env PANGROVA_TOKEN --sql-session-action close --sql-session-id "$SESSION_ID"
```

Head and receipt emit the corresponding server JSON revision. Close emits a
client acknowledgement with `session_id` and `closed: true` only after the
server confirms HTTP 204. Invalid options, HTTP or protocol errors, and output
failures exit nonzero. Lifecycle actions do not open a shell, submit SQL, select
a revision, or automatically advance it. They cannot be combined with SQL batch
or result-channel options; selected batch remains a separate explicit operation.

### Durable Stage import lifecycle

The CLI borrows the same authorized Stage job API as the Java and Python SDKs.
Submit an explicit JSON file with caller-retained UUIDs and one canonical
source selection. Current discovery uses `DISCOVER_CURRENT` with null
expectations; `EXPECTED_EXACT` requires each actual immutable version ID and
size. The CLI does not infer, upload, or substitute source objects.

```json
{
  "importId": "11111111-1111-1111-1111-111111111111",
  "stageId": "22222222-2222-2222-2222-222222222222",
  "destinationTableId": "33333333-3333-3333-3333-333333333333",
  "selection": {
    "mode": "DISCOVER_CURRENT",
    "sources": [
      {"relativePath": "images/example.jpg", "immutableVersionId": null, "sizeBytes": null}
    ]
  }
}
```

Replace the illustrative IDs with the actual authorized identifiers and save
the exact request as `stage-request.json`. A bounded regular UTF-8 JSON control
file is decoded with the same shared request model, never as media payload.

```bash
bin/pangrova-cli.sh --host coordinator.example --port 443 --ssl true \
  --token-env PANGROVA_TOKEN --stage-import-action submit \
  --stage-import-request stage-request.json

bin/pangrova-cli.sh --host coordinator.example --port 443 --ssl true \
  --token-env PANGROVA_TOKEN --stage-import-action status --stage-import-id "$IMPORT_ID"

bin/pangrova-cli.sh --host coordinator.example --port 443 --ssl true \
  --token-env PANGROVA_TOKEN --stage-import-action sources --stage-import-id "$IMPORT_ID" \
  --stage-source-offset 0 --stage-source-limit 64

bin/pangrova-cli.sh --host coordinator.example --port 443 --ssl true \
  --token-env PANGROVA_TOKEN --stage-import-action cancel --stage-import-id "$IMPORT_ID"

bin/pangrova-cli.sh --host coordinator.example --port 443 --ssl true \
  --token-env PANGROVA_TOKEN --stage-import-action await --stage-import-id "$IMPORT_ID" \
  --stage-import-timeout 10m
```

Each action outputs the exact typed server receipt as JSON, without opening
a SQL shell. Source observations return one bounded page (maximum 128),
including its next offset and observed discovery rejection code when present;
follow the returned continuation explicitly. Cancellation records intent,
not physical drain. Status and source actions report actual observed state,
even when a job failed. Await exits zero only for `PUBLISHED`; `FAILED` or
`ABORTED` emits its terminal receipt and exits nonzero. A timeout does not
cancel or retry the import. Invalid/incompatible options and transport/output
failures exit nonzero. Keep the original request and UUID for explicit recovery
after an uncertain submission.

### Script Mode

For automation and benchmarks, execute one SQL file in batch mode:

```bash
bin/pangrova-cli.sh --host localhost --port 8080 --catalog lake --schema tpch \
  --file q01.sql --output q01-results.txt --execution-receipt q01-execution.json
```

The complete statement is parsed by the server. Batch mode propagates submission,
query, cancellation, timeout, result decoding and output errors as a nonzero exit.
If Flight rejects an already advertised result while the query is active, the
CLI checks the Coordinator for a terminal query error. A confirmed failure is
reported with its SQL error code and message. An unresolved result rejection
retains the Flight error.
The receipt contains `queryId`, `state`, `sqlSha256` and `resultConsumed`; its digest
covers the original UTF-8 SQL file, including whitespace. It is written only after
result consumption, FINISHED and successful client close. Output and receipt files
must not already exist. Unknown, repeated and incomplete options are rejected.

Pipe SQL from a file:

```bash
bin/pangrova-cli.sh --host localhost --port 8080 < queries.sql
```

Or use shell redirection:

```bash
echo "SELECT count(*) FROM my_table;" | bin/pangrova-cli.sh --host localhost --port 8080
```

Piped input runs the interactive shell, which reports query errors and continues.
Use `--file` when an automation must fail on a query error.
