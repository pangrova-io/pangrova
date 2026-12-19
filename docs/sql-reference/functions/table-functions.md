---
title: "Table Functions"
description: "UNNEST, EXPLODE, POSEXPLODE, and GENERATE_SERIES table functions"
---

# Table Functions

Table functions produce rows in the FROM clause. `UNNEST` and
`GENERATE_SERIES` accept direct calls; `EXPLODE` and `POSEXPLODE` use
`TABLE(...)`. `GENERATE_SERIES` also accepts the `TABLE(...)` form.


## Table Functions

| Function | Description |
|----------|-------------|
| `EXPLODE(array)` | Expands an array into rows |
| `POSEXPLODE(array)` | Expands an array into rows, with the one-based position first and then the element value(s) |
| `GENERATE_SERIES(start, end[, step])` | Generates inclusive BIGINT values; step defaults to 1 |
| `UNNEST(collection)` | Expands an array or map in the FROM clause |
| `UNNEST(collection) WITH ORDINALITY` | Adds the one-based position after the expanded value(s) |

**Example:**

```sql
-- Explode array column
SELECT t.id, item
FROM orders t, LATERAL TABLE(EXPLODE(t.items)) AS e(item);

-- Generate series
SELECT n FROM TABLE(GENERATE_SERIES(1, 10)) AS s(n);

-- Equivalent direct form with descending step
SELECT n FROM GENERATE_SERIES(10, 1, -3) AS s(n);

-- Generate a separate inclusive sequence for each input row
SELECT r.lo, s.n
FROM (VALUES (1, 3), (4, 2), (8, 9)) AS r(lo, hi)
CROSS JOIN LATERAL TABLE(GENERATE_SERIES(r.lo, r.hi)) AS s(n)
ORDER BY r.lo, s.n;

-- Correlated collection with explicit output names
SELECT u.value, u.position
FROM orders t CROSS JOIN
UNNEST(t.items) WITH ORDINALITY AS u(value, position);
```

Standalone `GENERATE_SERIES` calls take constant integers in the signed 64-bit range.
In `CROSS JOIN LATERAL TABLE(...)`, each bound and the optional step can also
refer directly to an `INTEGER` or `BIGINT` column on the left. Give the output
column an alias, such as `s(n)`. Arithmetic expressions in the arguments and
outer lateral joins are unsupported.

The end value is included when the step reaches it. A zero step or a NULL argument
raises an error. A step pointing away from the end produces no rows for that
input. In the example, the first input produces 1, 2 and 3, the second produces
no rows, and the third produces 8 and 9.
