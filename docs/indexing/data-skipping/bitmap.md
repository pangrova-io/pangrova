---
title: "BITMAP"
description: "Roaring bitmap index for low-cardinality columns"
---

# BITMAP Index

A Worker can exclude a whole file when its complete bitmap dictionary
contains none of the string or integer keys in an equality or `IN` predicate.
The scan still evaluates the predicate on surviving rows. A partial
dictionary, including one that exceeded `bitmap.max_cardinality`, keeps
the file even when a key is absent.

## When to Use

- Low-cardinality columns (status, region, event_type, flags)
- Queries combining several low-cardinality predicates with AND/OR
- Cases where a bloom filter is a poor fit because the column has few distinct values

## Syntax

```sql
CREATE INDEX idx_orders_status
ON prod.analytics.orders (status)
USING BITMAP
WITH ('bitmap.max_cardinality' = '1000');
```

## Options

| Option | Default | Description |
|--------|---------|-------------|
| `bitmap.max_cardinality` | `10000` | Maximum distinct values tracked by the artifact |

## Query Behavior

```sql
SELECT * FROM prod.analytics.orders WHERE status = 'SHIPPED';

-- Ordinary compound SQL predicate
SELECT * FROM prod.analytics.orders
WHERE status = 'SHIPPED' AND order_date >= DATE '2025-01-01';
```

Columns above `bitmap.max_cardinality` produce a partial artifact. Untracked values are unknown, not proven absent. See [BLOOM_FILTER](bloom-filter.md) for eligible whole-file pruning.

**See Also:** [Index DDL](../index-ddl.md)
