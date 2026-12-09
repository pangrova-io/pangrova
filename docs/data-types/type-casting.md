---
title: "Type Casting"
description: "CAST syntax and the type compatibility matrix"
---

# Type Casting

Rules and examples for converting values between data types.


## CAST Syntax

```sql
CAST(expression AS target_type)
```

**Examples:**

```sql
-- Numeric conversions
SELECT CAST(42 AS BIGINT);
SELECT CAST(3.14 AS DECIMAL(5,2));
SELECT CAST('123' AS INT);

-- String conversions
SELECT CAST(42 AS VARCHAR);
SELECT CAST(DATE '2024-01-01' AS VARCHAR);

-- Date/time conversions
SELECT CAST('2024-01-15' AS DATE);
SELECT CAST('2024-01-15 10:30:00' AS TIMESTAMP);

-- Complex type casting
SELECT CAST(ARRAY[1, 2, 3] AS ARRAY(BIGINT)) FROM t;
```

## Type Compatibility Matrix

| From \ To | INT | BIGINT | FLOAT | DOUBLE | DECIMAL | VARCHAR | BOOLEAN |
|-----------|-----|--------|-------|--------|---------|---------|---------|
| INT | - | Yes | Yes | Yes | Yes | Yes | No |
| BIGINT | Narrow | - | Yes | Yes | Yes | Yes | No |
| FLOAT | Truncate | Truncate | - | Yes | Yes | Yes | No |
| DOUBLE | Truncate | Truncate | Narrow | - | Yes | Yes | No |
| DECIMAL | Truncate | Truncate | Yes | Yes | - | Yes | No |
| VARCHAR | Parse | Parse | Parse | Parse | Parse | - | Parse |
| BOOLEAN | No | No | No | No | No | Yes | - |

**Notes:**
- "Narrow" = possible loss of precision or overflow
- "Truncate" = decimal portion is removed
- "Parse" = string must be a valid representation of the target type
- Invalid casts produce a runtime error
- CAST targets include the documented numeric, BOOLEAN, DATE, TIMESTAMP, STRING/VARCHAR, DECIMAL/NUMERIC, UUID, VARBINARY and eligible ARRAY forms. TIMESTAMP_NS is not a current SQL CAST target. Parsed MAP/STRUCT type shapes do not establish supported CAST lowering. Vector and spatial types are not general cast targets.

## Writes into a Declared Column

`CAST` is an explicit request to convert a value. Writing a row into a table is not: the target column
declares the domain, so a value that cannot be represented inside it is refused rather than narrowed.

| Case | Result |
|---|---|
| Integer magnitude above the column domain (e.g. an unsigned MySQL `int` of `4294967295` into `INTEGER`) | Rejected |
| Fraction into an integral column (e.g. `1.5` into `INTEGER`) | Rejected |
| Finite magnitude that would become infinite in `REAL` (e.g. `1e300`) | Rejected |
| `NaN` or `Infinity` into `REAL`/`DOUBLE` | Stored, since the column domain includes them |
| Precision loss within the declared precision of `REAL` (e.g. `0.1` as a double) | Stored |

The rejection is a connector write failure carrying the code `CONNECTOR-0002`, and its message names the
column and the domain, so a change-data pipeline can identify the offending column instead of storing a
row whose value differs from its source.
