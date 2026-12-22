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
- A CAST target is written with the same type declaration a column definition uses, so the accepted set is that
  declaration grammar minus the storage-only shapes. Castable: the fixed-width integers, `FLOAT`/`REAL`/`DOUBLE`,
  `DECIMAL`/`NUMERIC` with an optional `(precision[, scale])`, `BOOLEAN`, `DATE`, `TIME`, `TIMESTAMP`,
  `TIMESTAMP_NS` (the precision-9 spelling of `TIMESTAMP`), `UUID`, `VARCHAR(n)`/`CHAR(n)`/`STRING`,
  `VARBINARY`/`BLOB`, and `ARRAY` of any castable element.
- `MAP`, `STRUCT`, `VECTOR`, `FILE`, `FILE MANAGED`, `VARIANT`, `GEOMETRY`, `GEOGRAPHY` and `INTERVAL` describe how
  a column is stored or need their own value producer, so the parser refuses them at the CAST site with a
  positioned `PARSER-0001` error naming the declaration instead of leaving planning to fail on a type it never
  receives.
- An impossible declaration is refused where it is written as well: a non-positive or non-numeric length, a
  `DECIMAL` precision outside 1-38, and a scale above the precision all fail as positioned parse errors.
- `CHAR(n)` and `STRING` are spellings that normalize onto `VARCHAR`; no fixed-width padding is applied. A cast
  keeps its declared width in the plan, whereas a `VARCHAR(n)` column declaration is not retained by the stored
  schema (see [VARCHAR](string/varchar.md)).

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
