---
title: "BLOOM_FILTER"
description: "Probabilistic membership index for equality predicates"
---

# BLOOM_FILTER Index

A Bloom filter answers whether a physical data file may contain a value. An eligible, valid Native hint can exclude whole files for equality and IN predicates on nonempty strings, signed 32/64-bit integers and booleans. Unsupported operands retain the split. The false-positive probability is a sizing target.

## When to Use

- High-cardinality columns filtered with `=` or `IN (...)`
- Point lookups where a full lookup index would be too large
- Accepting a small false-positive probability (candidates are verified on read)

## Syntax

```sql
CREATE INDEX idx_events_user
ON prod.analytics.events (user_id)
USING BLOOM_FILTER
WITH (
  'bloom.fpp' = '0.01',
  'bloom.expected_entries' = '1000000'
);
```

## Options

| Option | Default | Description |
|--------|---------|-------------|
| `bloom.expected_entries` | `10000` | Expected distinct entries in the artifact; drives filter sizing |
| `bloom.fpp` | `0.01` | Target false-positive probability (0 < fpp < 1) |

## Query Behavior

```sql
-- Eligible Bloom hint can exclude a file that cannot contain the value
SELECT * FROM prod.analytics.events WHERE user_id = 'u-123';

-- IN-lists are evaluated per value
SELECT * FROM prod.analytics.events WHERE user_id IN ('u-1', 'u-2', 'u-3');
```

A positive bloom test only narrows the scan; matching rows are still verified against
actual column values.

**See Also:** [Index DDL](../index-ddl.md), [NGRAM_BLOOM_FILTER](ngram-bloom-filter.md) for substring matching
