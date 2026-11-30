---
title: "Python SDK"
description: "Install the Python SDK for authenticated SQL, Arrow streaming and catalog discovery"
---

# Python SDK

The SDK uses the same public REST v2 query submission, owner receipts and Arrow
Flight result stream used by the Java client. It does not invoke internal Worker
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
`str`, `bytes`, `date`, timezone-naive `datetime`, and `UUID`. Unsupported
types, missing or excess values, and unterminated quotes/comments fail locally.
Do not use a value parameter for an identifier, SQL operator, or fragment.
Session properties are explicit text-to-text mappings.

### Query and result lifecycle

- `query.status()`: current logical state, result disposition, version and
  physical drain flag.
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

For streaming queries, `batches()` waits for a readable result or terminal
outcome, **not** terminal completion before opening the reader. It yields one
Arrow batch at a time and then confirms terminal success after actual EOF;
a late `FAILED` or `CANCELLED` outcome raises `QueryError`. Resultless queries
yield no batches. Closing early cancels the Flight read without reporting
query success; explicitly cancel the query if required. A recovered
`UNAVAILABLE` result cannot be reopened. A consumed or opened ticket is not
retried.

The stream does not buffer an entire result and does not impose a guaranteed
PyArrow allocator cap. Configure `query_timeout` (seconds) for a bounded
status-and-Flight observation horizon, and `timeout` (seconds) for each
Coordinator request. Do not accumulate batches when a bounded consumer is
required. The SDK retains no global pool of Flight readers.

## Catalog discovery

Catalog discovery executes the public SQL metadata commands over the
authenticated query path: `SHOW CATALOGS`, `SHOW SCHEMAS IN`,
`SHOW TABLES IN`, and `DESCRIBE TABLE`. Names supplied to metadata helpers are
quoted as identifiers, not interpolated as SQL values.

```python
with Client(os.environ["PANGROVA_URL"], token=os.environ["PANGROVA_TOKEN"]) as client:
    print(client.list_catalogs())
    print(client.list_schemas("lakehouse"))
    print(client.list_tables(("lakehouse", "analytics")))
    print(client.describe_table(("lakehouse", "analytics"), "events"))
```

Catalog-only `list_tables(("lakehouse",))` enumerates visible schemas first.
The returned names and column rows reflect the server's SQL metadata contracts,
not reconstructed local schema guesses.

## Client/server compatibility

| Client surface | Required server contract | Python dependencies |
| --- | --- | --- |
| Submission, status, cancellation and profile | REST API v2 | Standard library |
| Batch streams and SQL metadata | REST API v2 and Arrow Flight result endpoints | `pyarrow>=20,<21` (`arrow` extra) |

Check `client.server_info()` before starting long-running work. The current
Flight dependency is constrained to the tested PyArrow 20 series. A matching
Java Arrow artifact version is not by itself production-interoperability
evidence; qualify the supported server and PyArrow build through actual
distributed smoke and integration runs.

For published training data and the optional PyTorch adapter, see
[Python training datasets](python-training.md).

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
