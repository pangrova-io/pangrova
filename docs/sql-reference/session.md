---
title: "Session"
description: "Explicit durable SQL session revisions and request-scoped context"
---

# Session

Query planning and connector access consume the session context supplied by the client.
The context can include `catalog`, `schema`, `timezone`, and `locale`.

## Current SET Behavior

A durable client SQL session is available in query-serving Coordinators with
PostgreSQL metadata, authenticated tenant membership, signed query peers, and
persistent Coordinator admission ownership. See [Coordinator configuration](../configuration/coordinator.md).
A selected query can execute `SET 'schema' = 'sales'` and stream one
control-plane result row containing the session UUID and new revision.
The four durable defaults require SQL string literals. A doubled apostrophe
is decoded once as ordinary SQL text; for example, `SET schema = 'team''s_sales'`
stores `team's_sales`. Non-string literals (including SQL `NULL`) do not
commit a revision; `'NULL'` is instead literal text subject to the property
validation rules.
Stateless SET still returns `PARSER-0002` (`PARSER_UNSUPPORTED_FEATURE`); supply supported
settings in the query request or connection configuration instead.
`USE BRANCH` has a separate connection-scoped selection protocol.
See [versioning](versioning.md).

Open a client session with explicit defaults, lifetime and a caller-retained
key. In Meta mode the Rust MetaServer records the session identity, revisions
and assignment receipts. For each lifecycle request it resolves the
authenticated principal's active tenant from the signed roster. A session
does not require catalog grants. A signed query concurrency limit of zero
allows session management while preventing new execution grants.
The service also records an accepted query and its
terminal event under the selected tenant's execution grant. A terminal
status can precede physical cleanup. The grant continues to count against
concurrency until cleanup and retirement succeed. MetaServer owns session revisions
and receipts even when other services still use a metadata database.
Query admission selects an exact active revision and freezes those defaults
for that query. A SET atomically advances the active head and records its
assignment receipt under the accepted query UUID. A later SET does not alter
previously admitted effective properties.

Java REST, JDBC, CLI batch, and Python SDK contracts accept an exact session UUID
and revision in the optional `sql_session` query field. Opening and selected
submission require a caller-retained `Idempotency-Key`. Selected submissions
merge only explicit request overrides with the persisted revision; they do not
silently apply legacy connection defaults or route to another branch. The
immutable assignment receipt can be read by the accepted SET query ID even
after closing the session. Legacy stateless submissions omit `sql_session`
and retain their original behavior.

The lifecycle endpoints are documented in the [REST API](../getting-started/clients/rest-api.md).
A Coordinator without all durable session prerequisites retains stateless
behavior and does not install the SQL session lifecycle endpoint.

The session authority serializes admission for each tenant. It allows up to
eight active sessions per principal and 128 per tenant. Closing or
expiration releases a slot. A new open above either limit returns
`SESSION_ACTIVE_QUOTA` (HTTP 429). Replaying a retained open with the
same owner, key, properties and lifetime returns the original receipt
without consuming a slot. If Meta lacks space for durable records or
receipts, the Coordinator returns HTTP 503. Check the original receipt
before submitting another operation.
The original accepted expiry fixes a seven-day receipt replay horizon.
In Meta mode OPEN, SET and close use the same exclusive deadline, 168 hours
after the original session expiry. A second close can succeed within that
window if Meta confirms the closed head for the same tenant, user and session.
Closing a session never extends the receipt window. A SET replay must match
the original property and value even if both were already present in the
defaults. Revision 4,096 is the last writable revision. Open a new session
to make further changes.
The policy does not physically delete historical identities or receipts, and an
elapsed horizon returns `SESSION_RECEIPT_EXPIRED` (HTTP 410) without
reissuing an open key or session ID. After the deadline, the session store
checks expiry before comparing an accepted open key or SET operation with
its original parameters. Before the deadline, changed parameters still
return a conflict. This does not change the separate [query submission
idempotency contract](../getting-started/clients/rest-api.md).
The receipt horizon is a logical service
deadline, not a claim of physical storage reclamation.

Local qualification starts two actual Coordinators with signed OIDC,
PostgreSQL, independent process ownership directories, HTTP lifecycle and
SET admission, and the Coordinator Arrow Flight result service. Concurrent
identical admission and frozen-query defaults are also covered by the
durable query fixture. After the original SET result stream is drained and
the owner stops, the surviving Coordinator resolves its signed terminal
receipt and exact session assignment, including after session closure.
Recovery does not recreate a retired result stream.

Physical receipt compaction under an exact terminal fence, independent-host
and crash recovery, and Native data execution with selected sessions still
require release qualification.

## Selected client session examples

The JDBC and CLI adapters use the same Java REST query admission, result
consumption, deadline, and cancellation path. They do not automatically select
the latest revision after a SET or retry a possibly accepted submission. The
caller retains the chosen revision and key. Closing a JDBC connection does not
implicitly close a durable SQL session that may be recovered from another
connection.

JDBC provides explicit vendor methods through standard `unwrap`. The following
example assumes an authorized Coordinator with durable Session support and a
configured catalog for the read. Native data execution with selected sessions
requires separate release qualification:

```java
var vendor = connection.unwrap(PangrovaConnection.class);
var opened = vendor.openSqlSession(
    new SqlSessionOpenRequest(Map.of("catalog", "warehouse", "schema", "sales"), 300_000),
    "open-sales-job");
try (var statement = connection.createStatement()) {
    var selected = statement.unwrap(PangrovaStatement.class);
    try (var rows = selected.executeSessionQuery(
            "SELECT * FROM orders", opened.selection(), Map.of(), "read-sales-1")) {
        while (rows.next()) {
            // Consume rows normally.
        }
    }
    var accepted = selected.lastAcceptedSubmission().orElseThrow();
}
vendor.closeSqlSession(opened.sessionId());
```

The selected `PangrovaPreparedStatement.executeSessionQuery`,
`executeSession`, and `executeSessionUpdate` use the same typed parameter
renderer and ordinary JDBC result-kind semantics as plain statements. The JDBC connection also exposes `getSqlSession` and
`getSqlSessionReceipt`; the latter retrieves an accepted SET assignment by
its query UUID without executing SQL again.

The CLI also exposes the existing lifecycle independently of query execution:
`--sql-session-action open` with a retained key and lifetime,
`--sql-session-action head` with a session ID, `receipt` with both the session
and accepted SET query IDs, and `close` with a session ID. Each returns JSON
on success, and none selects or submits a query implicitly. See
[CLI durable session lifecycle](../getting-started/clients/cli.md#durable-sql-session-lifecycle).

For one batch statement, the CLI requires all three selection flags and an
explicit SQL input file:

```bash
bin/pangrova-cli.sh --host localhost --port 8080 \
  --file query.sql --sql-session-id 12345678-1234-1234-1234-123456789abc \
  --sql-session-revision 7 --idempotency-key sales-read-7 \
  --output result.txt --execution-receipt receipt.json
```

The session identity and revision must come from an authorized session
receipt, not the example values. When supplied, `--catalog` and `--schema`
are explicit request overrides. Success receipts retain the selected UUID
and revision. An uncertain submission does not create a success receipt;
retain the same key and select a new output path when explicitly recovering.
Interactive selection is not implemented; the existing interactive shell
continues using request-scoped properties.

## Supplying Context

See the [REST API](../getting-started/clients/rest-api.md) for query request properties
the [JDBC driver](../getting-started/clients/jdbc.md) for connection configuration, and [CLI](../getting-started/clients/cli.md#command-line-options) for catalog and schema options.
Only properties consumed by the relevant planner or connector have an effect; a
property being passed through is not evidence that it is implemented.
