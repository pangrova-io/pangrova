---
title: "NGRAM_BLOOM_FILTER"
description: "N-gram bloom filter index for substring (LIKE) pattern matching"
---

# NGRAM_BLOOM_FILTER Index

An n-gram bloom filter index indexes fixed-length character n-grams of each value in
a Bloom filter. It is an artifact strategy for substring membership; the current Native hint path does not consume NGRAM_BLOOM_FILTER.

## When to Use

- `LIKE '%...%'` substring search over text columns
- Log message / payload scanning where the pattern position is unknown
- Patterns at least as long as the configured n-gram size

## Syntax

```sql
CREATE INDEX idx_events_payload
ON prod.analytics.events (payload)
USING NGRAM_BLOOM_FILTER
WITH (
  'ngram.size' = '3',
  'ngram.fpp' = '0.01'
);
```

## Options

| Option | Default | Description |
|--------|---------|-------------|
| `ngram.size` | `3` | N-gram length extracted from each value |
| `ngram.expected_entries` | `50000` | Expected distinct n-grams in the artifact |
| `ngram.fpp` | `0.01` | Target false-positive probability |

## Query Behavior

```sql
-- Ordinary substring predicate; a published artifact does not prove acceleration
SELECT * FROM prod.analytics.events WHERE payload LIKE '%timeout%';
```

Patterns shorter than `ngram.size` provide no qualifying n-gram. Verify the actual plan.

**See Also:** [Index DDL](../index-ddl.md), [BLOOM_FILTER](bloom-filter.md) for equality predicates
