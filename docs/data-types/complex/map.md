---
title: "MAP"
description: "Key-value mapping type: declaration, access, nulls, and connector mappings"
---

# MAP

MAP stores key/value mappings. Use portable non-null scalar keys; complex-key support depends on the connector and actual execution path. Values may include supported nested types.

| Property | Value |
|----------|-------|
| Storage | Key-value mapping |
| Key type | Non-null compatible keys; qualify nested key types separately |
| Value type | Any supported type, including nested types |
| Duplicate keys | Not representable; a mapping has at most one value per key |
| Null values | Supported when the value type is nullable |

## Declaration

```sql
CREATE TABLE configs (
  id BIGINT,
  settings MAP(VARCHAR, VARCHAR),
  counters MAP(VARCHAR, BIGINT)
);
```

## Construction

```sql
SELECT MAP['host', 'localhost', 'port', '8080'] AS config;
```

The current canonical MAP constructor requires non-null literal keys and literal
values; runtime expressions are rejected. Keys must be unique, and the literal
must be assignable to the declared map type. Use compatible key and value types.

## Access

```sql
SELECT settings['host'] AS host_value
FROM configs;

SELECT id
FROM configs
WHERE settings['region'] = 'eu';
```

Missing-key access and a present NULL value both yield NULL. A NULL map is also distinct from an empty map; testing the container with IS NULL is not a membership test for a key.

## Functions and expansion

Map construction and lookup are documented in
[Map functions](../../sql-reference/functions/map.md). `UNNEST(map)` expands entries in the
`FROM` clause; see [table functions](../../sql-reference/functions/table-functions.md).

## Connector mappings

| Connector | Write mapping | Read mapping |
|-----------|---------------|--------------|
| Apache Iceberg | Iceberg `MAP` with declared key/value types | `MAP` with preserved key/value types |
| Apache Paimon | Paimon `MAP` | `MAP` with preserved key/value types |
| Lance | Canonical Arrow map schema, subject to Native validation | `MAP` with persisted key/value-type signatures |

The Paimon SDK typed-row reader also represents an existing `MULTISET(element)` value as
`MAP(element, INTEGER)`, with multiplicities kept as counts, not repeated rows. An empty
multiset stays an empty map and a null multiset stays SQL NULL. Null elements cannot
be represented as SQL map keys. This is a read mapping, not a new SQL MULTISET DDL or
Native Worker qualification.

## Example

```sql
CREATE TABLE sessions (
  session_id BIGINT,
  attributes MAP(VARCHAR, VARCHAR)
);

INSERT INTO sessions
VALUES (1, MAP['browser', 'firefox', 'region', 'eu']);

SELECT session_id, attributes['region'] AS region
FROM sessions
WHERE attributes['browser'] = 'firefox';
```

## Related

- [ARRAY](array.md) and [STRUCT](struct.md) for the other nested types
- [Map functions](../../sql-reference/functions/map.md)
- [Type casting](../type-casting.md)
