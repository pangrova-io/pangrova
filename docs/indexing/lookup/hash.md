---
title: "HASH"
description: "Open-addressing hash index for fast equality lookups"
---

# HASH Index

The builder stores key fingerprints in an open-addressing hash table.
For an equality or `IN` predicate on strings, integers or booleans, a Worker
can exclude a whole file when every requested fingerprint is absent.
A match or collision keeps the file for ordinary SQL evaluation.

## When to Use

- Equality-only workloads (`=`, `IN (...)`) on high-cardinality columns
- Equality-oriented artifact evaluation, without a query latency guarantee
- Columns never used in range predicates or sorting

## Syntax

```sql
CREATE INDEX idx_users_email
ON prod.analytics.users (email)
USING HASH;
```

## Options

| Option | Default | Description |
|--------|---------|-------------|
| `hash.load_factor` | `0.7` | Load factor from 0.0625 through 1, inclusive. The initial 16 slots must admit at least one entry. |

## Query Behavior

```sql
SELECT * FROM prod.analytics.users WHERE email = 'alice@example.com';
```

For columns that also need range queries, use [BTREE](btree.md) instead.

**See Also:** [Index DDL](../index-ddl.md), [BLOOM_FILTER](../data-skipping/bloom-filter.md) for cheaper membership-based skipping
