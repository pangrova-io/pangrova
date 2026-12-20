---
title: "Full-Text"
description: "INVERTED index for token-based full-text search with BM25 scoring"
---

# Full-Text (INVERTED) Index

An inverted index maps tokens to the rows containing them. `MATCH(column, 'query')`
is a boolean predicate; `BM25_SCORE(column, 'query')` returns the DOUBLE relevance
score.

## When to Use

- Keyword search over text columns (descriptions, messages, documents)
- Relevance-ranked retrieval, including hybrid retrieval with
  [Vector Search](../sql-reference/functions/vector-search.md)
- Text compatible with the bundled `standard-v1` analyzer; a dedicated CJK analyzer is not available

## Syntax

```sql
CREATE INDEX idx_products_desc
ON prod.analytics.products (description)
USING INVERTED
WITH ('analyzer' = 'standard-v1');
```

## Options

| Option | Default | Description |
|--------|---------|-------------|
| `analyzer` | `standard-v1` | Only `standard-v1` is accepted by the current build |

`inverted.analyzer` and `inverted.store_positions` are not wired; use the bare
`analyzer` property. Position storage is not implemented.

## Query Behavior — MATCH()

`MATCH(column, 'query')` returns BOOLEAN and acts as a filter. Use
`BM25_SCORE(column, 'query')` to project or sort by the DOUBLE score from
a bound retrieval plan. Use the same column and literal text in a positive
`MATCH` condition. The planner binds the score to the retrieval output.
After an append, the refreshed text index uses corpus statistics for the
entire published snapshot. Documents in both the original and appended
files compete in the same ranking.

```sql
-- Keyword filter
SELECT product_id, name
FROM prod.analytics.products
WHERE MATCH(description, 'wireless noise cancelling');

-- Relevance ranking
SELECT product_id, name, BM25_SCORE(description, 'wireless headphones') AS score
FROM prod.analytics.products
WHERE MATCH(description, 'wireless headphones')
ORDER BY score DESC
LIMIT 10;
```

## Notes

- The query text is tokenized with the same analyzer configured on the index.
- Inspect actual plan and generation binding; recognized syntax or a READY descriptor alone does not prove use of the artifact.

**See Also:** [Index DDL](index-ddl.md), [Vector Search](../sql-reference/functions/vector-search.md) for hybrid full-text + vector retrieval
