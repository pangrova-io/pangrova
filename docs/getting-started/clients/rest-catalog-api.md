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

:::note Iceberg REST client compatibility
A table whose connector publishes an Iceberg metadata document is served in the Iceberg
REST catalog shape: `metadata-location` and `metadata` carry the format's own document,
so the official `org.apache.iceberg.rest.RESTCatalog` can load the table with its own
parser and read that metadata file with its own file IO. `GET /v1/config` advertises
exactly the routes this API serves, so an official client discovers them instead of
assuming its own defaults.

Pangrova's own format-agnostic projection of the same table is served under the vendor
key `pangrova-metadata`; it never replaces or imitates the format document. A connector
that publishes no Iceberg document — Paimon or Lance, for example — is still browsable
through this API, but it is not an Iceberg catalog and must not be read as one.

Table commits are not served. Because the advertised endpoint list replaces an official
client's defaults, committing a table is refused by the client itself instead of
reaching an unimplemented route.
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

`POST /v1/oauth/tokens` is rejected with `501`: the Coordinator verifies tokens issued by
the configured identity provider and holds no signing authority, so it cannot mint a
token this API would accept. Configure clients with a bearer token from your identity
provider instead of a client credential.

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

`overrides` and `defaults` are empty: Pangrova configures catalogs per catalog
deployment, not through client-supplied defaults. `endpoints` lists every route this
API really serves, in the REST catalog endpoint notation. The `{prefix}` segment is
part of that notation and is never a request path.

```json
{
  "overrides": {},
  "defaults": {},
  "endpoints": [
    "GET /v1/{prefix}/namespaces",
    "POST /v1/{prefix}/namespaces",
    "GET /v1/{prefix}/namespaces/{namespace}",
    "HEAD /v1/{prefix}/namespaces/{namespace}",
    "DELETE /v1/{prefix}/namespaces/{namespace}",
    "POST /v1/{prefix}/namespaces/{namespace}/properties",
    "GET /v1/{prefix}/namespaces/{namespace}/tables",
    "POST /v1/{prefix}/namespaces/{namespace}/tables",
    "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
    "DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}"
  ]
}
```

An official Iceberg REST client replaces its own default endpoint set with this list as
soon as it is non-empty, so the list stays honest: a route that is not served — table
commits, table renames, table registration, view listing, metrics reporting, credential
vending, scan planning — is absent, and the client refuses those operations itself.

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
an explicit `connector` provider property **and** an explicit tenant policy; a request
missing either is rejected with `400` instead of inventing a default provider,
warehouse or tenant scope. Creating a **schema** namespace creates that schema through
the catalog's connector and returns `409` when the schema already exists. A successful
create is durable: the namespace is readable after a Coordinator restart and from a
second Coordinator instance.

The create response reports the properties the connector actually published for the
new namespace, never the request echo. A provider that persists no schema properties
reports `properties: null`, which is different from an empty published set. A
provider that has no schema creation capability returns `501` with an explicit
message rather than a false success.

### Catalog tenant policy

A catalog namespace belongs to the authenticated caller’s active tenant.
Supply that tenant in `allowed-tenants` and specify the `connector`. The Coordinator
rejects missing or malformed declarations. An all-tenant declaration or a list
that extends beyond the active tenant cannot create a catalog. The declaration
is immutable. A grant alone cannot cross this boundary.

Catalog creation, property updates and removal use a short-lived SQL session
for the original authenticated user. The authentication proof is bound to one
query, its tenant and revision zero of that exact session. Substituting another
session, even at revision zero, fails. The Coordinator checks the current tenant
and catalog permissions, submits the command through the query journal and
closes the session after the operation. An unconfirmed result requires checking
the current catalog before issuing another command.

For catalog namespaces REST accepts the public properties `connector`, `type`,
`catalog-type`, `warehouse`, `owner`, `comment` and `description`. Configure
provider credentials separately. Keep user information, query strings and
fragments out of the warehouse URI. Only `owner`, `comment` and `description`
can be set or removed through the properties endpoint. An update that races
a change to the selected catalog revision fails. The response omits private
provider configuration and the tenant policy.

**Examples:**

```bash
# List the catalogs this caller may access
curl -H "Authorization: Bearer $PANGROVA_TOKEN" \
  https://coordinator.example.com:8080/v1/namespaces

# List the schemas of one catalog
curl -H "Authorization: Bearer $PANGROVA_TOKEN" \
  'https://coordinator.example.com:8080/v1/namespaces?parent=warehouse'

# Register a catalog namespace for one tenant
curl -X POST https://coordinator.example.com:8080/v1/namespaces \
  -H "Authorization: Bearer $PANGROVA_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"namespace": ["warehouse"], "properties": {"connector": "iceberg", "warehouse": "s3://bucket/wh", "allowed-tenants": "acme"}}'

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

`GET .../tables/{table}` returns the table's own metadata document plus Pangrova's
projection of it:

```json
{
  "metadata-location": "s3://bucket/wh/warehouse/analytics/events/metadata/00001-6f1b0f2a.metadata.json",
  "metadata": {
    "format-version": 2,
    "table-uuid": "6f1b0f2a-0c1e-4f2b-9f7a-2b1c3d4e5f60",
    "location": "s3://bucket/wh/warehouse/analytics/events",
    "last-sequence-number": 1,
    "last-updated-ms": 1764902400000,
    "last-column-id": 2,
    "current-schema-id": 0,
    "schemas": [
      {"type": "struct", "schema-id": 0, "fields": [
        {"id": 1, "name": "id", "required": true, "type": "long"},
        {"id": 2, "name": "name", "required": false, "type": "string"}
      ]}
    ],
    "default-spec-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "last-partition-id": 999,
    "default-sort-order-id": 0,
    "sort-orders": [{"order-id": 0, "fields": []}],
    "properties": {"write.format.default": "parquet"}
  },
  "pangrova-metadata": {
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

`metadata-location` and `metadata` are the format's own document — the exact metadata
the connector captured for this declaration, so they always describe the same schema,
partition spec and identity. The example above abbreviates that document; the served
value is the format's complete metadata JSON, parseable by the format's own parser.
Both fields are emitted only when the connector publishes such a document. A connector
that publishes none — Paimon or Lance, for example — omits both, and Pangrova never
synthesizes an Iceberg document for a table that does not have one.

`metadata-location` is the metadata file of that document. It is absent when the
connector cannot prove which metadata file its declaration came from; Pangrova then
reports none rather than substituting the table root or re-reading a newer metadata
file.

`pangrova-metadata` is Pangrova's format-agnostic projection of the same declaration,
for Pangrova clients. `formatVersion` comes from the connector's table handle, and
`tableUuid` and `location` come from the connector-published table identity. All three
are `null` when the connector cannot prove them, and Pangrova never substitutes a
default. Field identifiers are reported only when the format assigns them.
`schemaId`, `currentSchemaId`, `specId` and `defaultSpecId` are the format's own
identifiers, taken from the connector's table declaration; they are `null` when the
connector publishes none, and `partitionSpecs` is empty when the connector declares no
partition spec at all. `partitionSpecs[].fields` reports the declared partition fields
with their `sourceId`, `fieldId`, `name` and `transform`. The table's real schema,
control identity and version remain those of the resolved connector table.

## Views

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/v1/namespaces/{namespace}/views` | Always `501`; views are not served |

Pangrova does not serve views through this API. The route answers `501` with the
`UnsupportedOperationException` error type for every namespace, because an empty list
would report views that really exist as absent. The endpoint is also absent from the
`/v1/config` list, so an official client refuses it before sending a request.

## Error Handling

Every failure on a catalog route — including failures rejected before the resource runs
(authentication, tenant isolation, rate limiting, payload size, API version) — returns the
Iceberg REST error body and nothing else:

```json
{"error": {"message": "...", "type": "...", "code": 404}}
```

`type` is always the Iceberg exception name an official client reconstructs, never an
internal Pangrova class name. The `type` values per status:

| Code | `type` | Raised for |
|------|--------|------------|
| `400` | `IllegalArgumentException` | Invalid identifier, namespace level count or other illegal argument |
| `400` | `BadRequestException` | Malformed or incomplete request body |
| `400` | `ValidationException` | Path or parser validation failure |
| `401` | `NotAuthorizedException` | Missing or invalid token |
| `403` | `ForbiddenException` | No active tenant membership, or the caller lacks the required privilege |
| `404` | `NoSuchNamespaceException` | Catalog or schema namespace not found |
| `404` | `NoSuchTableException` | Table not found |
| `404` | `NotFoundException` | Any other confirmed absence |
| `405` | `RESTException` | Method not served on an existing catalog route |
| `409` | `AlreadyExistsException` | The schema namespace already exists |
| `409` | `NamespaceNotEmptyException` | The schema namespace still owns tables |
| `413` | `RESTException` | Request payload exceeds the accepted size |
| `422` | `RESTException` | Unsupported API version header |
| `429` | `RESTException` | Rate limit or brute-force block |
| `500` | `ServiceFailureException` | A metadata lookup or mutation outcome could not be confirmed |
| `501` | `UnsupportedOperationException` | The catalog provider has no capability for the requested operation |
| `503` | `ServiceUnavailableException` | Storage backend unavailable or not configured |

A rejection that carries protocol headers — for example `405` with `Allow` — keeps those
headers and still uses this body.

Table load, existence and drop return `404` only for a confirmed missing table or
catalog. Authorization failures remain `403`; connector and metadata failures must
not be interpreted as absence or as permission to create a replacement.

Routes outside the catalog surface (`/v1/query/...`, `/v1/oauth/tokens`, and the rest of
the v1 API) keep the flat coordinator body with `error_code`, `error_type` and `message`,
so a client can distinguish the two contracts by route rather than by parsing.

**See Also:** [REST API](rest-api.md) for query submission,
[Catalog Management](../catalogs/catalog-management.md) for SQL-based catalog registration.
