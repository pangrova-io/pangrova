---
title: "Versioning"
description: "Time travel, branches, tags, snapshot metadata, and incremental reads"
---

# Versioning

Data versioning statements: time travel queries, branch and tag management, snapshot inspection, and incremental reads.


**Example tables used throughout this guide:**

| Table | Columns |
|-------|---------|
| `prod.analytics.events` | `event_id BIGINT`, `event_type VARCHAR`, `user_id VARCHAR`, `event_time TIMESTAMP`, `amount DECIMAL(10,2)`, `payload VARCHAR` |
| `prod.analytics.users` | `user_id VARCHAR`, `name VARCHAR`, `email VARCHAR`, `region VARCHAR`, `created_at TIMESTAMP` |
| `prod.analytics.orders` | `order_id BIGINT`, `user_id VARCHAR`, `product_id VARCHAR`, `amount DECIMAL(10,2)`, `order_date DATE`, `status VARCHAR` |
| `prod.analytics.products` | `product_id VARCHAR`, `name VARCHAR`, `category VARCHAR`, `price DECIMAL(10,2)`, `description VARCHAR` |


## Time Travel

**FOR SYSTEM_TIME AS OF (currently a numeric snapshot identifier):**

Despite the clause name, the current resolver does not perform wall-clock timestamp
lookup. Supply an actual snapshot identifier from the table's snapshot metadata;
the numeric IDs below are illustrative.

```sql
SELECT event_id, event_type, amount
FROM prod.analytics.events
FOR SYSTEM_TIME AS OF 123456789
WHERE event_type = 'purchase';
```

**FOR SYSTEM_VERSION AS OF (snapshot ID):**

```sql
SELECT order_id, amount, status
FROM prod.analytics.orders
FOR SYSTEM_VERSION AS OF 4827391056;
```

**FOR VERSION AS OF (alternative syntax):**

```sql
SELECT *
FROM prod.analytics.products
FOR VERSION AS OF 7293810245;
```

A historical source can also supply the rows for `CREATE TABLE ... AS SELECT`
and `INSERT INTO ... SELECT`. Each source uses its selected snapshot for schema
binding and the Worker scan. Use a single version for all occurrences of the
same source in one statement.

```sql
CREATE TABLE prod.analytics.release_orders AS
SELECT order_id, amount FROM prod.analytics.orders FOR VERSION AS OF 4827391056;

INSERT INTO prod.analytics.release_orders (order_id, amount)
SELECT order_id, amount FROM prod.analytics.orders VERSION AS OF TAG 'release_v1';
```

---

## Branch & Tag (Data Versioning)

Pangrova supports Iceberg-style branch and tag management for data versioning and isolation.

### CREATE BRANCH

```sql
CREATE BRANCH branch_name ON table_name
    [FROM TAG tag_name]
    [FROM SNAPSHOT snapshot_id];
```

**Example:**

```sql
-- Create branch from current state
CREATE BRANCH feature_v2 ON prod.analytics.events;

-- Create branch from a specific tag
CREATE BRANCH hotfix ON prod.analytics.events FROM TAG release_v1;

-- Create branch from a specific snapshot
CREATE BRANCH rollback ON prod.analytics.events FROM SNAPSHOT 1234567890;
```

### DROP BRANCH

```sql
DROP BRANCH branch_name ON table_name;
```

### CREATE TAG

```sql
CREATE TAG tag_name ON table_name;
```

**Example:**

```sql
CREATE TAG release_v1 ON prod.analytics.events;
```

### DROP TAG

```sql
DROP TAG tag_name ON table_name;
```

### USE BRANCH

<!-- behaviour: versioning.branch-session-isolation -->

```sql
USE BRANCH branch_name ON table_name;
USE BRANCH MAIN ON table_name;  -- Switch back to main
```

The Coordinator checks the authenticated user's table SELECT privilege, tenant visibility and the selected branch head. Each subsequent query resolves that branch to an exact snapshot. An explicit time-travel clause overrides the session selection on that table. Iceberg supports named branch reads. Paimon rejects branch selection because its snapshots are scoped to a branch.

The JDBC connection and CLI client retain `branch_selection` from the successful terminal state of `USE BRANCH`. REST clients poll for the terminal state, then send the returned branch name in `session_properties` under `branch.routing.<table>` for subsequent requests. MAIN returns a null branch and removes that entry. Independent connections retain their own selections. The route applies to reads, including query sources within writes.


### SHOW BRANCHES / SHOW TAGS

```sql
SHOW BRANCHES ON prod.analytics.events;
SHOW TAGS ON prod.analytics.events;
```

### Time Travel with Branch/Tag

```sql
-- Query a specific branch
SELECT * FROM prod.analytics.events VERSION AS OF BRANCH 'feature_v2';

-- Query a specific tag
SELECT * FROM prod.analytics.events VERSION AS OF TAG 'release_v1';

-- Query at a specific snapshot version
SELECT * FROM prod.analytics.events FOR SYSTEM_VERSION AS OF 1234567890;

-- SYSTEM_TIME currently resolves a numeric snapshot identifier, not a timestamp.
SELECT * FROM prod.analytics.events FOR SYSTEM_TIME AS OF 123456789;
```

For Paimon tables, `VERSION AS OF TAG` resolves an existing Paimon tag to its
fixed snapshot before planning the scan. An unknown tag fails the query; it
does not read the current table state. Paimon branch references are not
supported by this connector.

---

## Metadata Queries

Metadata relations are read-only, connector-specific SQL surfaces. A recognized
suffix or an upstream SDK system table is not evidence that all columns or
storage providers are supported.

| Connector | Public metadata read routes | Current limits |
|---|---|---|
| [Iceberg](../getting-started/connectors/iceberg.md) | `$snapshots`, `$history`, `$refs`, `$manifests`, `$partitions`, `$files`, `$entries` | Files/entries support selected projections; `SHOW BRANCHES` and `SHOW TAGS` are filtered `$refs` listings. The `$history.made_current_at` and `$snapshots.committed_at` columns expose timestamps with time zone. The six `$refs` columns retain their Iceberg 1.12.0 field IDs. |
| [Paimon](../getting-started/connectors/paimon.md) | `$files`, `$partitions`, `$branches`, `$snapshots`, `$tags`, `$options`, `$schemas` | Local branches only; the 2.1.1 snapshot schema includes nullable `operation` and `writer_version`. Partition statistics use a selected filesystem snapshot; external catalog attributes and deletion-vector index statistics remain open. |
| [Lance](../getting-started/connectors/lance.md) | Use its documented managed-dataset and version access routes | The shared Iceberg/Paimon metadata-table listings are not advertised for Lance. |

The routes still require a configured and authorized connector and supported
provider, schema and Native execution path. Full SDK-schema, provider, and
distributed qualification is not implied.

### SHOW SNAPSHOTS

```sql
SHOW SNAPSHOTS FROM table_name;
```

Returns retained snapshot metadata in the connector's schema. Iceberg exposes
`snapshot_id`, `committed_at`, `operation` and `summary`; Paimon exposes
`snapshot_id`, `commit_time`, `commit_kind`, manifest locations and record counts.

Iceberg v2/v3 manifest-backed metadata tables accept a retained numeric snapshot
ID with `FOR VERSION AS OF`. This selects the manifest list, live files, manifest
entries or partition aggregates from that snapshot. An unavailable snapshot
raises an error. Receipt-backed S3 Iceberg tables currently support historical
data queries only. Their historical manifest metadata queries require original
manifest versions and are rejected.

```sql
SELECT path, length
FROM prod.analytics.orders$manifests FOR VERSION AS OF 123456789;
```

For Iceberg `$partitions`, the planner binds the `$entries` and `$snapshots`
inputs declared by the connector to the same physical table as the selected
metadata relation. Each scan retains its selected connector handle and metadata
kind through authorization and split planning.

### SHOW FILES

```sql
SHOW FILES FROM table_name;
```

Returns the connector's file metadata for the selected snapshot. Column names,
formats and supported projections differ; these rows do not by themselves
prove that a file is safe to reclaim.

### SHOW MANIFESTS

```sql
SHOW MANIFESTS FROM table_name;
```

Returns the current Iceberg snapshot's manifest list. Paimon accepted-catalog
manifest inspection is private and does not establish a public
`SHOW MANIFESTS` route.

### SHOW PARTITIONS

```sql
SHOW PARTITIONS FROM table_name;
```

Returns supported Iceberg or Paimon partition statistics for the selected table version.

`SHOW PARTITIONS` is rewritten to the authorized `$partitions` system-table scan.
`SHOW SNAPSHOTS`, `SHOW FILES`, and `SHOW MANIFESTS` use the authorized
system-table scan path for supported connectors.

**Example:**

```sql
-- View table history
SHOW SNAPSHOTS FROM prod.analytics.events;

-- Inspect data files
SHOW FILES FROM prod.analytics.orders;
```

---

## Incremental Read

Read appended rows over an eligible retained snapshot interval, not a complete change log of arbitrary updates and deletes.

### Syntax

```sql
SELECT columns FROM table_name
CHANGES BETWEEN SNAPSHOT from_snapshot AND to_snapshot
[WHERE condition]
[ORDER BY columns]
[LIMIT n];
```

**Example:**

```sql
-- Read appended rows between retained snapshots
SELECT event_id, event_type, amount
FROM prod.analytics.events
CHANGES BETWEEN SNAPSHOT 100 AND 200
WHERE event_type = 'purchase';
```

**Notes:**
- Reads appended rows after the lower snapshot through the upper snapshot, using the upper snapshot's schema.
- Iceberg requires a retained append-only ancestry path. Direct Paimon queries require append commits on a table without a primary key.
- Equal endpoints return an empty result for the selected schema. Unsupported sources and unavailable endpoints fail.
- `SELECT *` includes `_change_type` with value `INSERT`. Explicit projections can select or filter on this column.
- The source must be a physical table without a user column named `_change_type` or an active session branch route.


---

## Dataset versions

A Dataset version defines a retained, reproducible SQL selection. It is not a
training job. The legacy SQL name `TRAINING DATASET` is preserved for
compatibility. Select each source snapshot explicitly using its actual ID from
`SHOW SNAPSHOTS`. The example uses an illustrative ID and retention deadline.

```sql
CREATE TRAINING DATASET prod.analytics.event_dataset VERSION 1 AS
'{"source_snapshots":{"prod.analytics.events":"42"},
  "source_query":"SELECT event_id, event_type FROM prod.analytics.events",
  "schema":{"event_id":"BIGINT","event_type":"VARCHAR"},
  "lineage":["prod.analytics.events"],"retention_until_epoch_ms":1893456000000,
  "read_strategy":"SNAPSHOT"}';

ALTER TRAINING DATASET prod.analytics.event_dataset PUBLISH VERSION 1;
DESCRIBE TRAINING DATASET prod.analytics.event_dataset VERSION 1;
ALTER TRAINING DATASET prod.analytics.event_dataset RETIRE VERSION 1;
```

Every definition requires an explicit `read_strategy`: `SNAPSHOT` or
`MATERIALIZED`, together with source query, exact source snapshots, declared
output schema, lineage and retention deadline. Training labels, split
configuration and feature overlays belong to external consumers rather than
this immutable storage definition. Missing strategy and unsupported fields
are rejected; the service does not infer a materialized export. The compiler validates the actual source and
projected schema. Client-supplied execution plans or physical object locations
are not admitted.

- `SNAPSHOT`: publishes the logical retained reference and uses ordinary SQL/
  Native/Flight execution. One retained source supports deterministic scan,
  filter and projection. A multi-source definition may declare two to sixteen
  supported retained sources. List every source in both `source_snapshots`
  and `lineage`, supply [producer consistency evidence](../architecture/training-dataset-read-adr.md)
  for the exact vector, and give joined outputs distinct names. For example,
  `{"prod.analytics.events":"42","prod.analytics.customers":"71"}` selects
  those two snapshots independently, not as one distributed transaction.
  Publishing and reopening check every
  source's current SELECT permission and exact retained owner. A later commit
  to either table leaves both published selections intact. Snapshot reads
  provide no global row count, order or resume cursor.
- `MATERIALIZED`: explicitly creates a reusable checksummed tabular output
  through the shared Native export path. PUBLISH may return before export
  completion; wait for durable PUBLISHED state. This strategy requires one source.

The `DESCRIBE TRAINING DATASET` result appends `source_versions_json`, a
VARCHAR containing the canonical nonempty JSON array of authorized logical
source IDs, formats and exact snapshots, matching the Dataset status REST
projection. This is metadata only; it contains no physical locations or
read grants and does not imply that a version is readable.

Read via the [Dataset REST routes](../getting-started/clients/rest-api.md#versioned-dataset-reads)
or [Python Dataset reader](../getting-started/clients/python-training.md).
A version is immutable; publish a new version to change its selection,
schema or retained source. Retirement rejects new reads but preserves the
retention promise and all issued execution ownership. Closing a reader does
not establish physical drain or authorize object deletion.

These are development candidate contracts; the independent-process Native
and configured-provider qualification is separate. Consult the
[roadmap](../getting-started/roadmap.md) for acceptance gates.
