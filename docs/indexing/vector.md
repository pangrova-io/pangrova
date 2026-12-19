---
title: "Vector Index"
description: "Native durable VECTOR indexes: HNSW, IVF-PQ, and DiskANN"
---

# Vector Index

A vector index enables approximate nearest neighbor (ANN) search over
[VECTOR](../data-types/ai-native/vector.md) columns. Pangrova implements three
algorithms — **HNSW** (graph-based, default), **IVF_PQ** (quantized,
memory-efficient), and **DISK_ANN** (Vamana graph with the full-precision vectors
kept on disk) — selected at index creation time.

Build and retrieval execute exclusively in Native workers. The Coordinator
only resolves canonical capabilities, creates durable build jobs, binds an
immutable artifact generation, and dispatches ordinary tasks. Pangrova has no
Java HNSW, IVF-PQ, DiskANN, or brute-force search engine.

## When to Use

- Similarity search over embeddings (`ORDER BY distance(...) LIMIT k`)
- Semantic retrieval for external applications, where eligible hybrid plans use [full-text search](full-text.md)
- High-dimensional columns where exact brute-force search is too slow

## Syntax

```sql
-- HNSW index (default algorithm, default metric L2)
CREATE INDEX idx_embedding ON embeddings(embedding)
USING VECTOR
WITH ('algorithm' = 'HNSW', 'metric' = 'L2',
      'max_connections' = '16', 'ef_construction' = '200');

-- IVFPQ index (L2, COSINE, or INNER_PRODUCT)
CREATE INDEX idx_embedding_pq ON embeddings(embedding)
USING VECTOR
WITH ('algorithm' = 'IVF_PQ', 'metric' = 'L2',
      'coarse_clusters' = '256', 'pq_subvectors' = '8',
      'pq_bits_per_code' = '8');

-- Drop / inspect
DROP INDEX idx_embedding ON embeddings;
SHOW INDEXES ON embeddings;
```

Index options are string key/value pairs. Common build-time options: `algorithm`
(`HNSW` default, `IVF_PQ`/`IVFPQ`, `DISK_ANN`) and `metric`. HNSW and IVF-PQ
support `L2` (default), `COSINE`, and `INNER_PRODUCT`. DiskANN requires `L2`.
An unsupported metric fails before a build job is persisted. `EUCLIDEAN` is
normalized to `L2`, and the canonical metric is always persisted in metadata.

HNSW and IVF-PQ use version 2 artifact formats and capability contracts. The
metric is encoded in the index bytes; build properties, query options, and
loaded index bytes must agree. Version 1 indexes must be rebuilt; there is no
legacy reader. Native candidate ranking and exact rescoring use the same metric
(Euclidean distance, cosine distance, or negative inner product; lower is better).
IVF-PQ trains residual quantizers with Euclidean reconstruction error and ranks
reconstructed vectors using the configured metric.

The SQL spelling `IVFPQ` is normalized to `IVF_PQ` before metadata is persisted.
The SQL options `ivfpq.nlist`, `ivfpq.m`, and `ivfpq.nbits` map to
`coarse_clusters`, `pq_subvectors`, and `pq_bits_per_code`; conflicting values
for a SQL option and its canonical equivalent are rejected.

An empty source snapshot publishes an explicit zero-object generation through
the same durable publication fence. No Native work pages are required because
the snapshot contains no source objects. Nonempty builds still require every
source page and its complete output bundle before publication.

## HNSW Parameters

| Parameter | Description | Default | Range |
|-----------|-------------|---------|-------|
| `max_connections` | Max connections per node | 16 | [2, 512] |
| `ef_construction` | Candidate list size during build | 200 | [max_connections, 100000] |
| `ef_search` | Candidate list size during search | dynamic | [topK, 100000] |

Trade-offs: higher `M` → better recall, more memory, slower build; higher
`efConstruction` → better graph quality, slower build; higher `efSearch` → better
recall, slower search.

## IVFPQ Parameters

| Parameter | Description | Default | Range |
|-----------|-------------|---------|-------|
| `coarse_clusters` | Number of IVF clusters | 64 | [1, 4096] |
| `nprobes` | Clusters searched per query | min(8, coarse_clusters) | [1, coarse_clusters] |
| `pq_subvectors` | Number of PQ sub-vectors | largest divisor ≤ 32 | must divide dimension |
| `pq_bits_per_code` | Bits per PQ code | 8 | [1, 8] |

## HNSW vs IVFPQ

| Criterion | HNSW | IVFPQ |
|-----------|------|-------|
| Recall | Depends on data, metric, and search parameters | Depends on data, quantization, and probe count |
| Memory drivers | Graph links and retained vectors | PQ codes, codebooks, and retained retrieval data |
| Supported durable format metric | L2, COSINE, INNER_PRODUCT | L2, COSINE, INNER_PRODUCT |
| Update model | Immutable generation rebuild | Immutable generation rebuild |
| Typical trade-off | More graph exploration for recall | More compression with quantization error |

No qualified comparative benchmark establishes fixed recall percentages, memory
figures, or dataset-size cutoffs. Measure these on the intended workload.

**Recommendation:** default to HNSW. Use IVF-PQ when memory is constrained.
DiskANN keeps the full-precision vectors in a companion on-disk file and rereads
them for exact rescoring, while the adjacency lists and PQ codes are loaded into
process memory when the artifact opens; a fully disk-resident layout is a planned
artifact-format change, not current behaviour. All three publish immutable,
snapshot-pinned generations; refreshes never mutate a serving artifact in place.

## ANN Query Pattern

An eligible `ORDER BY <distance> LIMIT k` query over a `VECTOR` column can use ANN
when a compatible index is bound. Without that binding it can remain an exact
SQL scan. The following query shapes assume a VECTOR(4) column and matching artifact:

```sql
SELECT id, content, l2_distance(embedding, ARRAY[0.1, 0.2, 0.3, 0.4]) AS distance
FROM embeddings
ORDER BY l2_distance(embedding, ARRAY[0.1, 0.2, 0.3, 0.4])
LIMIT 10;

-- Pre-filtered DiskANN (L2)
SELECT id, content
FROM embeddings
WHERE category = 'tech' AND created_at > TIMESTAMP '2024-01-01 00:00:00'
ORDER BY l2_distance(embedding, ARRAY[0.1, 0.2, 0.3, 0.4])
LIMIT 10;

```

The planner stores the selected Native retrieval `CapabilityRef` in the plan.
The Coordinator binds a compatible `ArtifactFormatRef`, complete source-object
coverage, checksums, row-locator contract, and generation. Workers that do not
advertise the exact capability and format are ineligible. Missing or incomplete
artifacts cannot silently return an empty or partial Top-K; behavior follows the
explicit execution policy.

Filtered DiskANN requires a complete published source-object generation for
the task's scan. If file pruning leaves only part of that generation, the
query uses the exact Native scan. A supported full-source predicate executes
the filtered Native ANN operator; predicates outside its typed plan shape also
use the exact scan. `search_list_size` bounds graph exploration per source
object. A selective filter can need more exploration to fill `LIMIT k`; when
the bound is insufficient, the task reports an error rather than returning a
short or silently substituted result. Size this bound for the workload and
verify Recall and latency on the intended data distribution.

## Checking vector recall

For a versioned S3 index, deploy the signed index output and read roles. Give
the reader access to the exact object versions in the index prefix. Before
measuring recall, confirm that the query uses the published generation and
that its source snapshot matches the baseline scan.

To reproduce the small correctness check, use 1,000 stored 16-dimensional
FLOAT32 vectors, L2 distance and `search_list_size = 1000`. Read the coordinates
back over JDBC. Use four midpoints between distinct rows as queries, discarding
queries with a tie across ranks 20 and 21. For each query, compute the exact
top 20 independently from the returned coordinates. Divide the count of shared
row IDs by 20 and compare each result with the recall threshold on the issued
Worker task. Repeat with the predicate applied to the baseline population.

To compare HNSW and IVF-PQ, build one generation at a time against the same
snapshot. For the 1,000-row check, use ten batches of 100 rows. Set
`ef_search` to 100 for HNSW. For IVF-PQ, use four coarse clusters, four probes,
eight sub-vectors and eight bits per code. Check the issued algorithm,
generation, snapshot and manifest digest for each query. Verify distances
against the original FLOAT32 coordinates after rescoring. After dropping
each index, repeat a query and check that the exact scan returns all 20
expected IDs without an index binding.

A larger corpus or a lower exploration budget needs its own measurement.

**See Also:** [Vector Search](../sql-reference/functions/vector-search.md) for the full query-side guide, [Vector Functions](../sql-reference/functions/vector.md), [Indexing Architecture](../architecture/indexing.md) for the design
