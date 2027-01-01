---
title: "DDL"
description: "CREATE / ALTER / DROP statements for catalogs, schemas, tables, views, and storage profiles"
---

# DDL

Data definition statements for managing catalogs, schemas, tables, views, and storage profiles.

The SQL parser applies the same identifier rules to column declarations, nested STRUCT fields, and INSERT target columns as it does to SELECT expressions. ANSI folds unquoted names to uppercase and Trino folds them to lowercase. Both preserve names in double quotes. Spark preserves case and accepts backtick-quoted names. The default Pangrova dialect preserves case and accepts either quoting style. Double the delimiter inside a quoted name to include it in the name.

## Catalog DDL

### CREATE CATALOG

**Using connector with properties:**

```sql
CREATE CATALOG lakehouse
USING iceberg
WITH (
  'warehouse' = 's3://data-lake-prod/warehouse',
  'catalog-impl' = 'org.apache.iceberg.rest.RESTCatalog',
  'uri' = 'https://catalog.example.com/api'
);
```

**With PROPERTIES:**

```sql
CREATE CATALOG staging WITH PROPERTIES (
  'warehouse' = 's3://data-lake-staging/warehouse',
  'type' = 'rest',
  'uri' = 'https://catalog-staging.example.com/api'
);
```

### DROP CATALOG

```sql
DROP CATALOG staging;
```

### ALTER CATALOG

```sql
ALTER CATALOG lakehouse SET PROPERTIES (
  'uri' = 'https://catalog-v2.example.com/api'
);
```

Requires `ALTER_CATALOG` on the named catalog and a tenant admitted by that deployment. Audit, lineage and journal SQL text omit the contents of CREATE/ALTER CATALOG statements. The supplied properties are merged with the current configuration. The connector provider is fixed for the catalog incarnation. Publication advances the revision and keeps its exact predecessor available to pinned tasks.
After the last borrower exits, local provider retirement is retried on failure.
An acknowledged ALTER or DROP remains committed during cleanup.

### SHOW CATALOGS

```sql
SHOW CATALOGS;
```

### DESCRIBE CATALOG

```sql
DESCRIBE CATALOG lakehouse;
```

With catalog access and an admitted tenant, this returns `catalog_name`, `catalog_type`, `provider`, `catalog_state`, and `revision`. Connector configuration values and secret references stay private.

---

## Schema DDL

### CREATE SCHEMA

```sql
CREATE SCHEMA IF NOT EXISTS prod.analytics;

CREATE SCHEMA lakehouse.reporting;
```

An existing schema is a conflict: without `IF NOT EXISTS` the statement fails with the
connector's typed "schema already exists" error, and with `IF NOT EXISTS` it is a no-op.
Only that typed conflict is absorbed — a connector failure whose outcome could not be
established still fails the statement even with `IF NOT EXISTS`.

Schema creation is delegated to the catalog's connector, so the format decides what a
schema means. A connector that cannot persist schema properties rejects a non-empty
declaration instead of dropping it silently.

### SHOW SCHEMAS

```sql
SHOW SCHEMAS;

SHOW SCHEMAS IN prod;
```

The dedicated Meta QUERY endpoint lists schemas in active Meta-managed
Iceberg, Lance and Paimon catalogs. A newly created Lance schema appears
before its first table. A dropped schema stays hidden until a new creation
is committed. Use `IN` or `FROM` to select the catalog. An unqualified
request uses `default`. The result has one column, `schema_name`, in ascending
UTF-8 byte order.

The caller needs `SHOW_SCHEMAS` on the catalog. Each returned schema must
also be allowed for the tenant and covered by a `SELECT` grant for the
schema or a broader scope. A grant on a single table does not qualify.
A permitted request can return zero names. Missing authorization or an
unavailable metadata service fails the request.

---

## Table DDL

### CREATE TABLE

```sql
CREATE TABLE IF NOT EXISTS prod.analytics.events (
  event_id BIGINT NOT NULL,
  event_type VARCHAR,
  user_id VARCHAR,
  event_time TIMESTAMP,
  amount DECIMAL(10, 2),
  payload VARCHAR,
  embedding VECTOR(768, FLOAT),
  PRIMARY KEY (event_id) NOT ENFORCED
)
PARTITIONED BY (event_type)
COMMENT 'Raw analytics events from all sources'
TBLPROPERTIES (
  'write.format.default' = 'parquet',
  'write.parquet.compression-codec' = 'zstd'
);
```

`PRIMARY KEY (...)` is a connector declaration rather than an enforced runtime
constraint. For Iceberg it declares required identifier fields on the created
table; keyed incremental Dynamic Tables require such declared identifier
fields.

### DROP TABLE

```sql
DROP TABLE IF EXISTS prod.analytics.events_staging;
```

### ALTER TABLE

**ADD COLUMN (with DEFAULT):**

```sql
ALTER TABLE prod.analytics.orders ADD COLUMN discount DECIMAL(10, 2) DEFAULT 0.00;
```

The default literal must be castable to the declared column type. An
incompatible literal is rejected before the schema change is committed.
Iceberg stores the default in schema metadata; automatic read-time and
write-time default injection is not yet implemented. Reads of older Iceberg
files project an absent column as NULL when no partition value supplies it.

**DROP COLUMN:**

```sql
ALTER TABLE prod.analytics.orders DROP COLUMN discount;
```

**RENAME COLUMN:**

```sql
ALTER TABLE prod.analytics.users RENAME COLUMN name TO full_name;
```

**ALTER COLUMN TYPE:**

```sql
ALTER TABLE prod.analytics.orders ALTER COLUMN amount TYPE DECIMAL(12, 4);
```

**SET PARTITION SPEC (with function transforms):**

```sql
ALTER TABLE prod.analytics.events SET PARTITION SPEC (
  year(event_time),
  month(event_time),
  bucket(user_id, 16),
  truncate(event_type, 10)
);
```

**ADOPT (take ownership of an external table):**

```sql
ALTER TABLE prod.analytics.external_orders ADOPT;
```

ADOPT records the table as `LINKED`: it becomes governable and eligible for
restricted maintenance while remaining read-only for DML. The connector must
report a stable format identity (for example an Iceberg table UUID); ADOPT by
name only is rejected, as is a table that is already `MANAGED` or whose format
identity changed after a drop/recreate. Re-adopting an unchanged table is
idempotent. ADOPT does not modify or move the physical table.

Control records also bind the catalog incarnation and revision. Recreating a catalog
under the same name or changing its deployment revision invalidates the old control
authority, even when it points to the same physical table UUID. Reads using a
controlled cache entry, DML/DDL admission, governance and maintenance must resolve
the confirmed deployment before proceeding. ADOPT rejects an existing record from
another deployment; explicitly UNLINK a LINKED record before adopting it under the
new deployment. A new CREATE registration receives a new table ID.

Older records missing both catalog-binding fields stay blocked unless an operator
explicitly legacy-write-allowlists the table and the observer confirms its previously
recorded physical UUID and location. Existing deployment bindings are never silently
updated through this migration path.

When `pangrova.table-control.external-readonly` is enabled, destructive
`DROP TABLE` and `ALTER TABLE` operations check the current physical identity
against the MANAGED control record. A changed identity quarantines the record;
missing identity evidence rejects the operation without treating the table as
replaced. If identity lookup fails after physical CREATE, the statement fails
and records `ORPHANED_MANAGED` for reconciliation. STALE and ORPHANED_MANAGED
records need physical identity evidence matching their original registered UUID
before returning to ACTIVE. If the original identity is absent, neither a write
nor the background observer may infer ownership from the current name. Only an
explicit legacy write allowlist authorizes initial identity binding. Delayed
observations cannot overwrite a newer control revision or mark a replacement
table stale. DROP completion retires only the captured table ID and revision.
During RENAME, the durable `RENAMING` state blocks reads, writes and maintenance and
prevents periodic observations from interpreting the intermediate catalog state.
A confirmed completion refreshes the physical identity and version while keeping
the same table ID. Iceberg completion must retain the original table UUID; a
different UUID leaves the rename blocked for reconciliation. A failed RENAME rolls ownership back only while that same registration is current
and the source still has its original physical identity. An ambiguous outcome
or a same-name replacement requires reconciliation instead of assigning ownership
by name.

A LINKED table starts with **no** maintenance operations enabled. Authorize
restricted maintenance at adoption time:

```sql
ALTER TABLE prod.analytics.external_orders ADOPT WITH (
  maintenance_operations = 'COMPACT,REMOVE_ORPHAN_FILES',
  retain_last = '10',
  orphan_file_age_hours = '72',
  snapshot_retention_hours = '168'
);
```

Supported properties are `maintenance_operations`, `retain_last`,
`orphan_file_age_hours`, `snapshot_retention_hours`, and
`active_writer_guard`. Unknown properties or operation names are rejected
before any control record is written. The active-writer guard cannot be
disabled for LINKED tables: maintenance aborts if an external writer commits
between the two version observations. ADOPT, UNLINK, every maintenance run,
and every external commit observed on a controlled table are written to the
durable audit trail with the table's stable `table_id`.

**UNLINK (release an adopted table):**

```sql
ALTER TABLE prod.analytics.external_orders UNLINK;
```

UNLINK removes the `LINKED` control record and its governance bindings; the
physical table and its data are untouched, and the table returns to `OBSERVED`
(read-only for Pangrova). `MANAGED` tables must be removed with `DROP TABLE`
instead. Both statements require `pangrova.table-control.enabled`.

**SET / UNSET COLUMN TAG:**

```sql
ALTER TABLE prod.analytics.customers ALTER COLUMN email SET TAG pii_type = 'PII_EMAIL';
ALTER TABLE prod.analytics.customers ALTER COLUMN email UNSET TAG pii_type;
```

Tags have one durable authority: `COLUMN_TAG` governance bindings keyed by stable
`table_id`, column and tag key. Query and deferred-publication policy readers derive
PII masks directly from those bindings; asynchronous events are cache/audit hints.
A missing or failed event projection cannot turn a committed classification into a raw read.

The table must be ACTIVE and `LINKED` or `MANAGED`; tagging an `OBSERVED` table
requires `ADOPT` first. The column must exist. SET and UNSET resolve its canonical
stored spelling: an exact match wins; a case-insensitive match must be unique.
The Metadata API applies the same checks as SQL, including fresh table ownership and
stable schema evidence during resolution. `pii_type` requires a declared VARCHAR
column and accepts exactly `PII_EMAIL`, `PII_PHONE`, `PII_SSN`, or `PII_NAME`.
NULL stays NULL. Email becomes `***@***`, names become `***`, and phone/SSN values
longer than four characters become `***` plus their final four characters; shorter
values are fully redacted. Classification masks apply to all roles and take precedence
above authored mask exemptions. Change the tag through `SET/UNSET TAG`.

Rename retains the stable binding. Both names are reserved and inaccessible while
physical rename has an uncertain outcome; an exception does not prove rollback.
Drop/recreate receives a new table identity, and delayed cleanup/events from the old
table cannot remove the replacement's policy. `UNLINK`/`DROP TABLE` clear the captured
table's bindings. Table-level `SET TAG` and `CREATE TAG` are not implemented.

Upgrade migrations accept historical tags only when each legacy value has a unique,
matching live stable binding. Unproven or ambiguous ownership blocks migration and
preserves the original rows. Authored masks without proven table identity fail closed
until explicitly rebound. Pending legacy renames require reconciliation before upgrade.

### SHOW TABLES

```sql
SHOW TABLES;

SHOW TABLES IN prod.analytics;
```

On the dedicated Meta QUERY endpoint, use `SHOW TABLES FROM lake.sales`
or `SHOW TABLES IN lake.sales` for a Meta-managed Iceberg, Lance or Paimon namespace.
The result has one column, `table_name`, sorted by UTF-8 bytes. The
caller needs `SHOW_TABLES` for the namespace. Only names covered by
tenant access and a `SELECT` policy for all tables in that namespace
are visible. An old grant tied only to a table name cannot establish
access to a newly created table with that name.

An existing namespace can return zero visible rows. A missing namespace,
a changed authorization revision or a failed read stops the query.
The listing grants no access to table data.

### DESCRIBE TABLE

```sql
DESCRIBE TABLE prod.analytics.events;

DESCRIBE prod.analytics.orders;

DESCRIBE TABLE prod.analytics.events EXTENDED;
```

The Meta QUERY endpoint supports ordinary `DESCRIBE` on managed Iceberg,
Lance and Paimon tables. It checks the live SQL owner, tenant, schema access
and `SHOW_COLUMNS` privilege before resolving the declaration. Lance returns
only its typed columns. Iceberg uses the exact authorized metadata object,
and Paimon uses the selected SDK schema. The endpoint rejects `EXTENDED`
and metadata relations when it cannot prove their additional fields.

The original `DESCRIBE` returns the same two columns, `column_name` and
`data_type`. `data_type` is the declared SQL type of the column including the
parameters the table declares: `DECIMAL(16,4)`, `CHAR(8)`, `VARCHAR(64)`,
`TIMESTAMP WITH TIME ZONE`, `UUID`, `VECTOR(384)`, `REAL` for a 32-bit float, and
nested forms such as `ARRAY(VARCHAR)` or `ROW(amount DECIMAL(10,2))`. A `FILE`
column shows the row shape that domain declares. A connector that supplies only a
type family reports the bare family name (`VARCHAR`, `TIME`, `STRUCT`), and a client
reads either form with the same grammar it uses for a result schema, so the two never
disagree about a column's domain. Add trailing `EXTENDED` to request those columns plus nullable
VARCHAR fields `file_storage` and `write_default`. FILE storage is `MANAGED` or
`EXTERNAL` only for an explicitly declared FILE column; ordinary columns, including an identical but unmarked
STRUCT, return SQL NULL. A missing legacy FILE storage option means EXTERNAL.
The `write_default` field shows the format-declared scalar used for an omitted
write column. It is display text (not an expression to execute): decimal values
retain their scale, temporal values use ISO text, binary values use hexadecimal
with a `0x` prefix, and an empty string remains empty. SQL NULL means no non-null
write default is declared. This is not the historical read default for absent
fields in older files.
If the selected connector cannot prove its exact FILE declaration, the extended
statement fails instead of guessing or silently substituting current metadata.
The statement uses the same authorized table selection as DESCRIBE and does not
read row or FILE payloads. It does not grant access to managed storage or
introduce a new historical selector.

---

## View DDL

### CREATE VIEW

```sql
CREATE [OR REPLACE] VIEW [IF NOT EXISTS] view_name AS
SELECT ...;
```

**Example:**

```sql
CREATE VIEW prod.analytics.active_users AS
SELECT user_id, name, email
FROM prod.analytics.users
WHERE created_at >= TIMESTAMP '2024-01-01 00:00:00';
```

Creation requires `CREATE_VIEW` on the target relation (normally granted on its schema).
`CREATE OR REPLACE` additionally requires `ALTER` on that relation, even if it is currently
absent. `OR REPLACE` cannot be combined with `IF NOT EXISTS`. Plain CREATE fails on an
existing name; IF NOT EXISTS atomically preserves its definition. Only OR REPLACE may
replace it. Source queries retain invoker authorization; creation does not grant access
to source tables.

Current Iceberg view definitions are scoped to the live connector instance and are lost
when it closes or restarts. This is limited, non-durable view support; it does not publish
Iceberg catalog view metadata. Paimon and Lance view creation remain unsupported.

### DROP VIEW

```sql
DROP VIEW [IF EXISTS] view_name;
```

**Example:**

```sql
DROP VIEW IF EXISTS prod.analytics.active_users;
```

DROP requires `DROP` privilege on the target, including `IF EXISTS`. Missing names fail
unless IF EXISTS is specified. Authentication and an access-control provider are required
for both CREATE and DROP; the optional clauses never bypass authorization.

### SHOW VIEWS

```sql
SHOW VIEWS [FROM | IN schema_name];
```

**Example:**

```sql
SHOW VIEWS FROM prod.analytics;
```

### Semantic Views

A Semantic View stores immutable, explicitly versioned definitions as governed
metadata. These statements do not scan or combine source data. Each
`logicalTables[].source` must use the `catalog.schema.table` form.

```sql
CREATE SEMANTIC VIEW [IF NOT EXISTS] [catalog.][schema.]view_name
VERSION positive_integer
AS '<definition-json>';

ALTER SEMANTIC VIEW [catalog.][schema.]view_name
PUBLISH VERSION positive_integer
[EXPECTING EPOCH current_publication_epoch];

SHOW SEMANTIC VIEWS [FROM [catalog.]schema | IN [catalog.]schema];
```

`IF NOT EXISTS` succeeds for an existing version only if its canonical definition
matches. Only a validated version can be published. Creation requires
`CREATE_TABLE` on the target and publication requires `ALTER`. The Coordinator
checks `SELECT` on every source at creation and again at publication. Listing
requires schema access and `SHOW_TABLES`.

Each Meta statement uses a single grant revision for the authenticated
principal and tenant. The target and all references use that revision.
These checks grant no access to table data.

Send `CREATE` and `ALTER ... PUBLISH` through an authenticated SQL session.
The Coordinator binds the operation to the accepted query, session owner
and execution lease. Creating a version requires a dedicated
[SemanticDefinitionProvider](../configuration/coordinator.md) and a
versioned object storage route. The Coordinator verifies the original
object version, canonical JSON, checksum and source tables before
publication. A missing version or a changed definition blocks publication.
`SHOW` reads only the Meta status projection. An unavailable authority
returns an error, so an empty listing means there are no stored versions
in that schema.

`SHOW SEMANTIC VIEWS` returns one row per stored version. The `version`,
`active_version`, and `publication_epoch` columns are BIGINT; `active` is
BOOLEAN. These types also apply to empty results. Before publication, `active`
is false, `active_version` is null and `publication_epoch` is 0.
Omit `EXPECTING EPOCH` for the first publication. It sets the epoch to 1, even if
the first published version is 7. Every row for the view then reports the same
`active_version` and `publication_epoch`. Only the active version has `active` set
to true.

For later publications, supply the current `publication_epoch` from
`SHOW SEMANTIC VIEWS`. Each successful publication increments the epoch.
Publishing versions 1, 2 and then 1 again leaves version 1 active at epoch 3.
A writer that still expects epoch 1 cannot overwrite that publication. A missing
or stale epoch leaves the active version and epoch unchanged.

`SHOW SEMANTIC VIEWS` fails when a schema contains more than 10,000 stored
versions.

---

## Storage Profile

Manage named storage configurations for external data access.
Creating or dropping a profile requires `MANAGE_STORAGE_PROFILE` on that
storage profile name (or an explicit `*` storage-profile grant). Table and
catalog `ALL` grants do not authorize these account-scoped changes. An
authenticated identity and a configured access-control provider are required.
`SHOW STORAGE PROFILES` returns only profiles covered by `VIEW_STORAGE_PROFILE`
or `MANAGE_STORAGE_PROFILE` on that profile name; it does not enumerate others.
Reading source object bytes requires the separate `READ_STORAGE_PROFILE` privilege.
Definitions persist in the metadata PostgreSQL authority across coordinator restarts.
`CREATE` is atomic across coordinators and never replaces an existing profile.
After `DROP` and re-creation, the new definition has a distinct incarnation;
historical revisions support exact recovery checks and never authorize a new read
after the current profile has been dropped or replaced.
Exact-name `VIEW_STORAGE_PROFILE`, `READ_STORAGE_PROFILE`, `ALL`, and `OWNER`
grants require an existing profile. `DROP` revokes them in the same metadata transaction;
`MANAGE_STORAGE_PROFILE` is a namespace grant that may be assigned before CREATE
and survives DROP. An account-wide `*` grant remains in force for future profiles.

### CREATE STORAGE PROFILE

```sql
CREATE STORAGE PROFILE [IF NOT EXISTS] profile_name
WITH (property = value [, ...]);
```

**Example:**

```sql
CREATE STORAGE PROFILE s3_prod WITH (
    type = 's3',
    region = 'us-west-2',
    bucket = 'my-data-lake',
    'path-style-access' = 'false'
);
```

Supported properties are `type`, `bucket`, `prefix`, `endpoint`, `region`,
`path-style-access`, and `project` for GCS. SQL profile definitions do not accept or persist credential
values. A profile alone does not authorize reading objects. Authorized Volume/Stage file access is documented below; generic file/URI COPY INTO remains unsupported.

### DROP STORAGE PROFILE

```sql
DROP STORAGE PROFILE [IF EXISTS] profile_name;
```

### SHOW STORAGE PROFILES

```sql
SHOW STORAGE PROFILES;
```

---

## Governed AI model privileges

Governed AI models form an account-scoped grant namespace, like storage profiles.
A `MODEL` target takes exactly one name; the `catalog.schema.model` form is rejected,
and that name is stored in the catalog coordinate of the grant with the schema, table
and column coordinates left unset. Privilege names are single identifiers in this
grammar, so the two model privileges are spelled `USAGE_MODEL` and `MANAGE_MODEL`;
only those two and `ALL` are accepted on a `MODEL` scope.

```sql
GRANT USAGE_MODEL ON MODEL bge_m3 TO ROLE analyst;
GRANT MANAGE_MODEL ON MODEL "catalog.embed" TO ROLE ml_admin WITH GRANT OPTION;
REVOKE USAGE_MODEL ON MODEL bge_m3 FROM analyst CASCADE;
```

| Authority | Granted on |
|---|---|
| Invoke a model from SQL — generation, embedding, Cross-Encoder rerank | `USAGE_MODEL` on the exact model name |
| Change a model definition | `MANAGE_MODEL` on the exact model name |

`ALL [PRIVILEGES]` on a model implies both. `USAGE_MODEL` never authorizes changing
the definition and `MANAGE_MODEL` never authorizes invoking the model. A `MODEL`
grant never satisfies a table, column, volume, stage or storage-profile check, and
none of those grants satisfy a model check.

Invocation is authorized in the Coordinator before a Worker deployment is resolved,
so a principal without `USAGE_MODEL` receives no model binding, and a Coordinator
without a configured access-control authority denies model invocation rather than
allowing it. Revocation takes effect on the next query, because the grant is read
from the principal's current roles at that point; it does not cancel a query already
admitted. `CREATE/ALTER/DROP EMBEDDING MODEL`, `CREATE/ALTER AI MODEL` and model
inspection are authorized by the same `MODEL` grants—`MANAGE_MODEL` to change an
entry and `USAGE_MODEL` to read or invoke it—so there is one grant set to audit rather than a role name baked into the
catalog row. The model DDL statements are documented in
[AI Functions](functions/ai-functions.md); grant mutation semantics are in
[SQL privilege administration](../architecture/security.md#sql-privilege-administration).

---

## Volume and Stage DDL

Volumes and stages name non-table file namespaces. Both surfaces persist in the
same metadata authority, but they keep separate namespaces, DDL, and privileges:
a volume and a stage may share a name in one schema without colliding.

This milestone registers and persists the definitions, and the file data plane is
available through the [file access API](../getting-started/catalogs/volumes-stages-files.md):
single-request upload up to 5 GiB, ranged reads with version pinning, recursive
listing, version-checked delete, and multipart upload. `LIST`, `REMOVE`, and manual
`ALTER STAGE ... REFRESH` are implemented. Directory query projections, SQL
`PUT`/`GET`, and `COPY INTO`/`read_files` ingestion are not implemented yet.

| Operation | Volume | Stage |
|---|---|---|
| Create managed/internal | `CREATE_VOLUME` on the schema | `CREATE_STAGE` on the schema |
| Create external | `CREATE_EXTERNAL_VOLUME` on the schema (plus location and storage profile) | `CREATE_STAGE` on the schema (plus URL and storage profile) |
| Metadata read | `READ_VOLUME` on the volume | `USAGE_STAGE` on the stage |
| Alter, rename, drop | `MANAGE_VOLUME` on the volume | `OWNER` on the stage |

`SHOW` returns only objects covered by the read privilege; `DESCRIBE` requires
the same exact-object read privilege. Creating an external space additionally
requires a dedicated creation privilege so ordinary users cannot mount arbitrary
buckets. Schema- and catalog-scoped grants cascade to volumes and stages; table
grants and grants on the other space kind never authorize a volume or stage.
Locations must be absolute URIs without whitespace, backslashes, or
`..` segments, and a physical prefix cannot be claimed by two definitions.

Dropping a space revokes exact-name grants in the same transaction; renaming
moves them with the object. Schema-scoped creation grants and `*` wildcards are
namespace grants and survive drop.

### CREATE VOLUME

```sql
CREATE [MANAGED | EXTERNAL] VOLUME [IF NOT EXISTS] [catalog.]schema.name
  [LOCATION 's3://bucket/prefix']
  [STORAGE_PROFILE 'profile']
  [COMMENT 'text'];
```

A managed volume must not declare a location. An external volume requires both
`LOCATION` and `STORAGE_PROFILE`.

### ALTER VOLUME

```sql
ALTER VOLUME name SET STORAGE_PROFILE 'profile';
ALTER VOLUME name SET COMMENT 'text';
ALTER VOLUME name SET OWNER TO user;
ALTER VOLUME name RENAME TO new_name;
```

`RENAME` cannot move a volume between schemas. Managed volumes retain their
persistent physical root when renamed. Recreating a dropped or renamed space's
former name allocates an independent root and does not expose its old files.

### DROP VOLUME

```sql
DROP VOLUME [IF EXISTS] name;
```

### SHOW / DESCRIBE VOLUMES

```sql
SHOW VOLUMES [FROM catalog.schema];
DESCRIBE VOLUME name;
```

### CREATE STAGE

```sql
CREATE [EXTERNAL] STAGE [IF NOT EXISTS] [catalog.]schema.name
  [URL = 's3://bucket/prefix']
  [STORAGE_PROFILE = 'profile']
  [DIRECTORY = (ENABLE = TRUE | FALSE)]
  [COMMENT = 'text'];
```

An internal stage must not declare a URL. An external stage requires `URL` and
`STORAGE_PROFILE`. Only stages accept a directory projection.

### ALTER STAGE

```sql
ALTER STAGE name SET URL = 's3://bucket/prefix';
ALTER STAGE name SET DIRECTORY = (ENABLE = TRUE | FALSE);
ALTER STAGE name SET OWNER TO user;
ALTER STAGE name RENAME TO new_name;
ALTER STAGE name REFRESH [SUBPATH = 'prefix/'];
```

Renaming an internal stage preserves its physical root and files. A new stage
using the former name receives an independent root, including after DROP.

`REFRESH` requires an enabled directory, ownership, `USAGE_STAGE`, `READ_STAGE`,
and a configured file plane. Workers list real object metadata; the coordinator
persists pages privately and atomically publishes only a complete scan. A failed
or superseded scan leaves the published index intact. `SUBPATH` replaces only the
named directory and its descendants; adjacent prefixes are preserved. This does
not yet enable the Native `DIRECTORY(@stage)` query projection or automatic
updates when files are uploaded. See the [refresh contract](../getting-started/catalogs/volumes-stages-files.md#directory-refresh).

### DROP STAGE

```sql
DROP STAGE [IF EXISTS] name;
```

### SHOW / DESCRIBE STAGES

```sql
SHOW STAGES [IN catalog.schema];
DESCRIBE STAGE name;
```

---

## CREATE TABLE AS SELECT (CTAS)

Double-quote column and table names that use reserved words or non-ASCII characters.
For example, `CREATE TABLE summary AS SELECT "NULL" AS "指标" FROM readings` copies
the values of the column named `NULL`.

With `IF NOT EXISTS`, an existing destination keeps its rows. Only a newly created table receives the query output.

```sql
CREATE TABLE [IF NOT EXISTS] table_name AS
SELECT ...;
```

**Example:**

```sql
CREATE TABLE prod.analytics.top_users AS
SELECT user_id, COUNT(*) AS order_count, SUM(amount) AS total_spent
FROM prod.analytics.orders
GROUP BY user_id
HAVING SUM(amount) > 10000;
```

## Tenant membership

```sql
GRANT TENANT "Tenant.One" TO "user@example.com";
REVOKE TENANT "Tenant.One" FROM "user@example.com";
```

The tenant identifier is its exact ID, not its display name or a catalog/schema name.
Both names are single identifiers; quote dots or other punctuation. A statement changes
one principal. GRANT adds MEMBER access; an existing membership in the same tenant is
preserved. REVOKE removes MEMBER access only. Both return `tenant_id`, `principal` and
`changed`. A new statement requesting the existing membership state returns `changed=false`.

The authenticated actor must currently be OWNER or ADMIN of that exact ACTIVE tenant.
Checks and mutations are atomic. Caller group claims and a previously resolved session
role do not establish authority. Cross-tenant transfer and removal of OWNER/ADMIN are
rejected; tenant bootstrap/ownership administration remains a separate trusted operation.
Namespace restrictions, quotas and tenant properties are unchanged.

The Coordinator requires authenticated SQL admission for the selected tenant.
MetaServer verifies the original DDL, current administrator and authorization
revision together. The membership change and its authorization revision commit
atomically. On a lost reply, the client looks up the receipt for that exact
operation within the original deadline. An unresolved outcome remains unknown.
Submitting a new statement creates a separate operation.
