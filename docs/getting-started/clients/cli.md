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

Start a [configured local standalone instance](../quickstart.md) first. For a
trusted, isolated development instance using the NOOP authenticator:

```bash
bin/pangrova-cli.sh --host localhost --port 8080
```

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
| `--file <path>` | — | Execute one complete SQL statement from a UTF-8 file; failures exit nonzero |
| `--output <path>` | stdout | Write batch results to a new file; requires `--file` |
| `--execution-receipt <path>` | — | Write a new JSON execution receipt after consuming results and confirming FINISHED; requires `--file` |
| `--query-timeout <duration>` | `30m` | Query deadline for status and result reads (for example `30s`, `5m`, `1h`) |
| `--token <token>` | — | Bearer authentication; mutually exclusive with user/password |
| `--token-env <name>` | — | Read a Bearer token from an existing environment variable; mutually exclusive with other credential sources |
| `--user <user>` / `--password <password>` | — | UTF-8 Basic authentication; both must be supplied |
| `--ssl <true/false>` | `false` | Use TLS for REST and require the actual result endpoint to advertise TLS |
| `--ssl-trust-store <path>` / `--ssl-trust-store-password <password>` | — | JKS/PKCS12 trust-store settings for REST HTTPS only |
| `--result-tls-root-ca <path>` | — | PEM result-channel trust roots; requires the actual endpoint to advertise TLS |
| `--result-tls-certificate-chain <path>` / `--result-tls-private-key <path>` | — | PEM client certificate and key for result-channel mutual TLS; both and explicit result trust roots are required |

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
