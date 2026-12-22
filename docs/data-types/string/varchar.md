---
title: "VARCHAR"
description: "Variable-length UTF-8 string: length rules, operators, mappings, and limits"
---

# VARCHAR

`VARCHAR` is a variable-length UTF-8 string and is unbounded. `STRING` and `CHAR(n)` are accepted spellings that normalize onto `VARCHAR`; `CHAR(n)` does not pad values. `VARCHAR(n)` syntax is accepted in DDL, but the column-declaration path does not preserve n as an enforced logical length.

| Property | Value |
|----------|-------|
| Storage | Variable-length UTF-8 string |
| Length | DDL parameter accepted; not preserved/enforced by the column-declaration path. A `CAST(... AS VARCHAR(n))` keeps n as the plan width |
| Alias | `STRING`, `CHAR(n)` (both normalize onto `VARCHAR`) |
| Null | Supported; empty string and `NULL` are distinct |

## Length semantics

The column-declaration path does not retain the requested n; a `CAST` target does, so the expression's plan type carries it. Iceberg stores unbounded STRING and Paimon writes VarChar(MAX_LENGTH); externally observed Paimon metadata can carry length. Do not infer application length enforcement. Enforce application-level limits when a maximum is
a correctness requirement, and validate the behavior of the selected connector.

## Literals and operators

SQL string literals use UTF-8 and preserve supplementary Unicode characters.

```sql
SELECT 'hello' || ' ' || 'lakehouse' AS greeting;
SELECT CONCAT('a', 'b') AS joined;
SELECT name FROM profiles WHERE name LIKE 'A%';
```

| Operator | Meaning |
|---|---|
| `||` | Concatenation |
| `CONCAT(a, b, ...)` | Concatenation function |
| `LIKE` | Pattern matching |
| `=`, `<>`, `<`, `>`, `<=`, `>=` | Binary comparison by UTF-8 code point order |

## Casting and parsing

`CAST(expression AS VARCHAR)` renders the value using the SQL textual form. String to
numeric casts parse the complete string; invalid input produces a runtime error rather than
a default. `CAST('2024-01-15' AS DATE)` and `CAST('2024-01-15 10:30:00' AS TIMESTAMP)` use
the documented literal formats.

## Connector mappings

| Connector | Write mapping | Read mapping |
|-----------|---------------|--------------|
| Apache Iceberg | `STRING` | `STRING` → `VARCHAR` (unbounded) |
| Apache Paimon | `VarChar(MAX_LENGTH)` | `VARCHAR` |
| Lance | Arrow UTF-8 string | String logical type retained; DDL length is not a verified constraint |

## Example

```sql
CREATE TABLE profiles (
  id BIGINT,
  name VARCHAR,
  email VARCHAR(255),
  bio STRING
);

INSERT INTO profiles VALUES (1, 'Alice', 'alice@example.com', 'Data engineer');

SELECT id, name
FROM profiles
WHERE email LIKE '%@example.com'
ORDER BY name;
```

## Related

- [Type casting](../type-casting.md)
- [String functions](../../sql-reference/functions/string.md)
- [BINARY](../binary.md) for raw byte strings
