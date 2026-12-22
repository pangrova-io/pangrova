---
title: "VECTOR"
description: "Fixed-dimension embedding vector type"
---

# VECTOR


| Property | Value |
|----------|-------|
| Storage | Fixed-dimension floating-point vector |
| Default element | `FLOAT` (32-bit) |
| Optional element | `DOUBLE` (64-bit) |
| Dimension | 1–65535; actual connector and Native shape limits still apply |
| Use case | Embedding vectors for similarity search |

**Declaration:**

```sql
CREATE TABLE articles (
    id BIGINT,
    content VARCHAR,
    embedding VECTOR(3),
    precise_emb VECTOR(3, DOUBLE)
);
```

**Construction:** use an array with exactly three elements and explicit FLOAT typing for this vector.

```sql
-- Vectors are constructed using ARRAY literal syntax
INSERT INTO articles (id, embedding) VALUES (1, CAST(ARRAY[0.1, 0.2, 0.3] AS ARRAY(FLOAT)));
```

**Query results:** `AI_EMBED` result columns retain their selected model's
`VECTOR(n)` logical type. On the Arrow Flight result stream, the column uses
`List<Float32>` storage with field metadata
`ARROW:extension:name=pangrova.vector` and
`ARROW:extension:metadata=<dimension>`. Ordinary `ARRAY<FLOAT>` results have
no vector extension metadata. Extension names in the `pangrova.` namespace belong to this
engine, so a client that cannot interpret one refuses the result with SQLSTATE `08P01` and
the code `TRANSPORT_RESULT_SCHEMA_MISMATCH` instead of returning its physical storage; a name
outside that namespace keeps Arrow's storage fallback.

**Distance Functions:**

```sql
SELECT id, l2_distance(embedding, CAST(ARRAY[0.1, 0.2, 0.3] AS ARRAY(FLOAT))) AS dist
FROM articles
ORDER BY l2_distance(embedding, CAST(ARRAY[0.1, 0.2, 0.3] AS ARRAY(FLOAT))) ASC
LIMIT 10;
```

**Index:** Creating an index does not guarantee query acceleration; verify eligible shape, artifact generation and actual binding.

```sql
CREATE INDEX idx_emb ON articles(embedding)
    USING VECTOR WITH ('algorithm'='HNSW', 'metric'='L2');
```

**See Also:** [Vector Search](../../sql-reference/functions/vector-search.md), [AI Functions](../../sql-reference/functions/ai-functions.md)
