---
title: "PREFIX"
description: "Prefix index for prefix-based string matching"
---

# PREFIX Index

The JVM PREFIX artifact stores fixed-length string prefixes. Its presence does not establish a Native indexed scan.

## When to Use

- `LIKE 'prefix%'` anchored-prefix matching
- Single string columns; no composite leading-component guarantee
- String columns where full values are too wide to index directly

## Syntax

```sql
CREATE INDEX idx_products_id_prefix
ON prod.analytics.products (product_id)
USING PREFIX
WITH ('prefix.length' = '8');
```

## Options

| Option | Default | Description |
|--------|---------|-------------|
| `prefix.length` | `8` | Number of leading characters indexed per value |

## Query Behavior

```sql
-- Anchored-prefix SQL predicate
SELECT * FROM prod.analytics.products WHERE product_id LIKE 'SKU-2025%';

-- Unanchored substring SQL predicate
SELECT * FROM prod.analytics.products WHERE product_id LIKE '%2025';
```

For unanchored substring search, use
[NGRAM_BLOOM_FILTER](../data-skipping/ngram-bloom-filter.md).

**See Also:** [Index DDL](../index-ddl.md)
