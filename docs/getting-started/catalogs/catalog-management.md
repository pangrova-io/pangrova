---
title: "Catalog Management"
description: "Register, inspect, and drop catalogs via SQL, files, and the CLI utility"
---

# Catalog Management

Register catalogs through SQL at runtime. Operator-selected YAML can seed previously unused catalog names. PostgreSQL remains the sole deployment authority.


## Catalog Management

### Method 1: SQL (Runtime)

Register catalogs dynamically via SQL:

```sql
CREATE CATALOG prod_iceberg
USING iceberg
WITH (
  'type' = 'hive',
  'warehouse' = 'hdfs://namenode:8020/prod-bucket/iceberg',
  'uri' = 'thrift://hive-metastore:9083'
);

SHOW CATALOGS;
DESCRIBE CATALOG prod_iceberg;
DROP CATALOG prod_iceberg;
```

### One-time startup registration

With JDBC metadata enabled, set `metadata.catalog-seed-directory` to a dedicated
read-only directory. It is disabled by default; the Coordinator does not auto-load
the reference examples. Use lowercase identifiers as filenames, e.g. `analytics.yml`:

```yaml
connector: iceberg
allowed-tenants: [analytics_team]
properties:
  type: jdbc
  uri: "jdbc:postgresql://postgres:5432/iceberg"
  jdbc.user: "${ENV:ICEBERG_JDBC_USER}"
  jdbc.password: "${ENV:ICEBERG_JDBC_PASSWORD}"
  warehouse: "/var/lib/pangrova/analytics"
```

Set either a nonempty `allowed-tenants` list or `allow-all-tenants: true`.
Omission does not grant access to all tenants. Quote numeric and boolean property
values. Store credentials as connector secret references, never as literals
or embedded in URLs. The bootstrap stores unresolved references.

Startup parses 1–256 files (up to 64 KiB each) before publishing declarations
in filename order. Each catalog commits separately: fix a failure and retry;
previous receipts survive. HA peers must supply identical manifests.
Simultaneous peers publish one current catalog, immutable revision and invalidation.
Drift, invalid declarations and adopting a live or retired SQL name fail closed.

A seed is not desired-state reconciliation. Use SQL to alter or drop an installed
catalog. Replay compares the original immutable declaration; it cannot overwrite
an ALTER, resurrect a DROP or replace a new SQL incarnation. Removing the file
does not drop the catalog. If PostgreSQL commit acknowledgement is lost, replay
checks the durable receipt.

### Catalog Management Utility

```bash
# List configured catalogs
bin/pangrova-catalog.sh list

# List the schemas in a running Coordinator's registered catalog.
bin/pangrova-catalog.sh test my-iceberg \
  --coordinator-url https://coordinator.example.com:8080 --token-env PANGROVA_TOKEN
```

The probe uses the packaged SQL CLI to run `SHOW SCHEMAS` with the supplied
credentials. It exits nonzero if the catalog is unknown, the caller lacks
access, or the query fails.

---

### Catalog Registration Fails

| Error | Cause | Fix |
|-------|-------|-----|
| `ConnectorFactory not found: iceberg` | Missing connector JAR | Verify `pangrova-connector-iceberg-*.jar` is in `lib/` |
| `Cannot create warehouse directory` | Permission denied on warehouse path | Check filesystem permissions or S3 credentials |
| `Unable to connect to Hive Metastore` | Wrong URI or metastore down | Verify `uri` property and metastore availability |

---

### Query Errors

| Error | Cause | Fix |
|-------|-------|-----|
| `Table not found` | Wrong catalog/schema path | Use fully-qualified name: `catalog.schema.table` |
| `Schema mismatch` | Column type changed | Check schema evolution history with `DESCRIBE TABLE` |

---

### Connector SPI

Pangrova uses a Connector SPI for pluggable data source integration. Each connector implements `ConnectorFactory`:

| Method | Purpose |
|--------|---------|
| `getName()` | Returns the connector type name (e.g., `iceberg`, `paimon`) |
| `apiVersion()` | Returns the API version compiled into the provider |
| `roles()` | Declares the process roles supported by the connector |
| `validateConfiguration(properties)` | Checks connector-owned settings before opening backend resources |
| `create(catalogName, properties, context)` | Creates a connector instance with the given properties |

Catalog YAML is a reference and utility input, not automatic catalog registration. Register catalogs via SQL and validate the actual factory's accepted properties and runtime support. The utility's list/show/test operations do not qualify arbitrary SDK properties or perform registration.
