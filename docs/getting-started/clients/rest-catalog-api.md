---
title: "REST Catalog API"
description: "HTTP catalog and table operations served by the Coordinator under /v1"
---

# REST Catalog API

When the Coordinator runs with the metadata service enabled, it serves catalog and
table operations over HTTP under `/v1`. Use HTTPS and the configured authentication
method for credential-bearing connections. The local plaintext examples are for
isolated development only; they are not production deployment instructions.

All endpoints produce and consume `application/json`. Identifier characters are
restricted to alphanumerics, underscore, dot, and dash.

:::note Not an Iceberg REST client endpoint
This API exposes Pangrova's own catalog and schema model. Table metadata is
projected from what the connector owner actually publishes: `formatVersion`,
`tableUuid` and `location` come from the connector's table handle and published
table identity, per-field `id` from the format's field identifiers, and
`metadataLocation` from the metadata file of the exact metadata the connector
captured, which stays `null` when the connector cannot prove it.
Pangrova never synthesizes an Iceberg identity for a table that does not
have one. Do not point an external Iceberg REST client at this endpoint expecting
Iceberg catalog semantics.
:::

## Namespace model

The API bridges the two-level namespace model of the REST catalog specification
with Pangrova's catalog/schema model:

| Namespace levels | Addresses | Table operations resolve to |
|---|---|---|
| 1 (`warehouse`) | a catalog | that catalog's `default` schema |
| 2 (`warehouse` + `analytics`) | one schema inside a catalog | exactly that schema |

A two-level namespace is encoded in a single path segment with the specification's
unit separator, i.e. `warehouse%1Fanalytics`. Every namespace and table operation
resolves the namespace to the same `(catalog, schema)` pair, so listing, loading,
creating and dropping cannot disagree about which schema they address. Listing
tables never spans every schema of a catalog.

## Authentication, tenant and authorization

Every catalog and table endpoint requires an authenticated principal. A request
without a valid token is rejected with `401`. The authenticated principal must
also resolve to an **active tenant membership**; otherwise the request is rejected
with `403` before any metadata is read. Authorization is then evaluated against the
current RBAC grants — catalog access, `SHOW_SCHEMAS`, `SHOW_TABLES`, `SHOW_COLUMNS`,
`CREATE_SCHEMA`, `CREATE_TABLE`, `DROP`, and the catalog-level
`CREATE_CATALOG` / `ALTER_CATALOG` / `DROP_CATALOG` privileges. Authentication
success alone never grants catalog access.

Base URL:

```
https://<coordinator-host>:8080/v1
```

## Configuration

### GET /v1/config

Returns catalog configuration and defaults for clients. This endpoint requires an
authenticated caller like the rest of `/v1`.

```bash
curl -H "Authorization: Bearer $PANGROVA_TOKEN" \
  https://coordinator.example.com:8080/v1/config
```

## Namespaces

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/v1/namespaces` | List namespaces (supports `parent` query parameter) |
| `POST` | `/v1/namespaces` | Create a namespace |
| `GET` | `/v1/namespaces/{namespace}` | Load namespace metadata |
| `HEAD` | `/v1/namespaces/{namespace}` | Check namespace existence (`204` / `404`) |
| `DELETE` | `/v1/namespaces/{namespace}` | Drop a namespace |
| `POST` | `/v1/namespaces/{namespace}/properties` | Update namespace properties |

Listing without `parent` returns the catalogs this caller may access. A catalog
`parent` returns its schemas as two-level namespaces. A schema `parent` has no
deeper level and returns an empty list.

Creating a **catalog** namespace registers a real catalog deployment, so it requires
an explicit `connector` provider property; a request without one is rejected with
`400` instead of inventing a default provider or warehouse. Creating a **schema**
namespace creates that schema through the catalog's connector and returns `409` when
the schema already exists. A successful create is durable: the namespace is readable
after a Coordinator restart and from a second Coordinator instance.

The create response reports the properties the connector actually published for the
new namespace, never the request echo. A provider that persists no schema properties
reports `properties: null`, which is different from an empty published set. A
provider that has no schema creation capability returns `501` with an explicit
message rather than a false success.

**Examples:**

```bash
# List the catalogs this caller may access
curl -H "Authorization: Bearer $PANGROVA_TOKEN" \
  https://coordinator.example.com:8080/v1/namespaces

# List the schemas of one catalog
curl -H "Authorization: Bearer $PANGROVA_TOKEN" \
  'https://coordinator.example.com:8080/v1/namespaces?parent=warehouse'

# Register a catalog namespace
curl -X POST https://coordinator.example.com:8080/v1/namespaces \
  -H "Authorization: Bearer $PANGROVA_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"namespace": ["warehouse"], "properties": {"connector": "iceberg", "warehouse": "s3://bucket/wh"}}'

# Create a schema namespace
curl -X POST https://coordinator.example.com:8080/v1/namespaces \
  -H "Authorization: Bearer $PANGROVA_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"namespace": ["warehouse", "analytics"], "properties": {}}'

# Check existence
curl -I -H "Authorization: Bearer $PANGROVA_TOKEN" \
  https://coordinator.example.com:8080/v1/namespaces/warehouse%1Fanalytics

# Drop a catalog namespace
curl -X DELETE -H "Authorization: Bearer $PANGROVA_TOKEN" \
  https://coordinator.example.com:8080/v1/namespaces/warehouse
```

### Namespace properties

Property updates and removals are applied by the owner of the namespace in the same
revision, not read-modify-written by the HTTP layer. For a catalog namespace the
owner is the catalog deployment authority; for a schema namespace it is the
catalog's connector. The response reports which requested keys were actually
replaced, removed, or absent:

```bash
curl -X POST https://coordinator.example.com:8080/v1/namespaces/warehouse/properties \
  -H "Authorization: Bearer $PANGROVA_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"updates": {"owner": "data-team"}, "removals": ["legacy_key"]}'
```

```json
{"updated": ["owner"], "removed": ["legacy_key"], "missing": []}
```

`GET /v1/namespaces/{namespace}` returns the properties that owner published for an
existing namespace. `properties` is `null` when the owner publishes no property set
at all, and an empty object when it publishes an empty set; a namespace that does not
exist returns `404` rather than an empty property set.

### Schema namespace removal

`DELETE /v1/namespaces/{namespace}` on a two-level namespace removes that schema
through the catalog's connector. A schema that still owns tables is rejected with
`409`, and an absent schema returns `404`. A provider that has no schema removal or
schema property capability returns `501` with an explicit message rather than a false
success; in that case drop the schema's tables and the catalog instead, or manage
schemas through SQL.

## Tables

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/v1/namespaces/{namespace}/tables` | List tables in the addressed schema |
| `POST` | `/v1/namespaces/{namespace}/tables` | Create a table |
| `GET` | `/v1/namespaces/{namespace}/tables/{table}` | Load table metadata |
| `HEAD` | `/v1/namespaces/{namespace}/tables/{table}` | Check table existence (`204` / `404`) |
| `DELETE` | `/v1/namespaces/{namespace}/tables/{table}` | Drop a table |

**Examples:**

```bash
# List the tables of one schema
curl -H "Authorization: Bearer $PANGROVA_TOKEN" \
  https://coordinator.example.com:8080/v1/namespaces/warehouse%1Fanalytics/tables

# Load table metadata
curl -H "Authorization: Bearer $PANGROVA_TOKEN" \
  https://coordinator.example.com:8080/v1/namespaces/warehouse%1Fanalytics/tables/events

# Drop a table
curl -X DELETE -H "Authorization: Bearer $PANGROVA_TOKEN" \
  https://coordinator.example.com:8080/v1/namespaces/warehouse%1Fanalytics/tables/events
```

### Table metadata projection

`GET .../tables/{table}` returns the connector's own declaration:

```json
{
  "metadataLocation": "s3://bucket/wh/warehouse/analytics/events/metadata/00001-6f1b0f2a.metadata.json",
  "metadata": {
    "formatVersion": 2,
    "tableUuid": "6f1b0f2a-0c1e-4f2b-9f7a-2b1c3d4e5f60",
    "location": "s3://bucket/wh/warehouse/analytics/events",
    "schemas": [
      {"schemaId": 0, "fields": [
        {"id": 1, "name": "id", "type": "BIGINT", "required": null},
        {"id": 2, "name": "name", "type": "VARCHAR", "required": null}
      ]}
    ],
    "currentSchemaId": 0,
    "partitionSpecs": [{"specId": 0, "fields": []}],
    "defaultSpecId": 0,
    "properties": {"write.format.default": "parquet"}
  }
}
```

`formatVersion` comes from the connector's table handle, and `tableUuid` and
`location` come from the connector-published table identity. All three are `null`
when the connector cannot prove them, and Pangrova never substitutes a default.
Field identifiers are reported only when the format assigns them.

`metadataLocation` is the metadata file of the exact metadata the connector
captured for this declaration, so it always describes the same schema, partition
spec and identity reported in `metadata`. It is `null` when the connector cannot
prove which metadata file its declaration came from; Pangrova then reports none
rather than substituting the table root or re-reading a newer metadata file.
`schemaId`, `currentSchemaId`, `specId` and `defaultSpecId` are the format's own
identifiers, taken from the connector's table declaration; they are `null` when the
connector publishes none, and `partitionSpecs` is empty when the connector declares no
partition spec at all. `partitionSpecs[].fields` reports the declared partition fields
with their `sourceId`, `fieldId`, `name` and `transform`. The table's real schema,
control identity and version remain those of the resolved connector table.

## Views

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/v1/namespaces/{namespace}/views` | List views in a namespace |

Pangrova does not manage views through this API, so an existing namespace returns an
empty list and a missing namespace returns `404`.

## Error Handling

Errors follow the REST catalog error model: a JSON body with `error.message`,
`error.type`, and `error.code`. Common status codes:

| Code | Meaning |
|------|---------|
| `400` | Invalid identifier, namespace level count, or request body (`BadRequestException`) |
| `401` | Missing or invalid token |
| `403` | No active tenant membership, or the caller lacks the required privilege |
| `404` | Namespace or table not found (`NoSuchNamespaceException`, `NoSuchTableException`) |
| `409` | The schema namespace already exists, or the schema still owns tables |
| `500` | A metadata lookup or mutation outcome could not be confirmed |
| `501` | The catalog provider has no capability for the requested schema operation |

Table load, existence and drop return `404` only for a confirmed missing table or
catalog. Authorization failures remain `403`; connector and metadata failures must
not be interpreted as absence or as permission to create a replacement.

**See Also:** [REST API](rest-api.md) for query submission,
[Catalog Management](../catalogs/catalog-management.md) for SQL-based catalog registration.
