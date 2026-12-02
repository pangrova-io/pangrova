---
title: "Analytics and multimodal data"
description: "Use relational SQL, governed FILE references, vectors, and documented retrieval paths over lakehouse data."
---

# Analytics and multimodal data

Pangrova provides the data-management and query foundation for applications
that combine structured data with other modalities. Keep application-specific
model orchestration, training loops, and data-loader policy in the application.
Storage, schema, authorization, query execution, and documented retrieval
contracts belong to the engine.

## Start with relational SQL

Use the [query reference](../sql-reference/queries.md) for filtering, joins,
aggregations, and window functions over registered lakehouse tables. The
[versioning reference](../sql-reference/versioning.md) describes snapshot
selection, where supported, so a repeatable workload can use the same input.

## Work with file and vector columns

- [FILE](../data-types/ai-native/file.md) describes a governed object reference
  with MIME type, size, checksum, and creation metadata. Consult
  [Volume and Stage access](../getting-started/catalogs/volumes-stages-files.md)
  for the separate file-transfer and authorization contracts.
- [VECTOR](../data-types/ai-native/vector.md) documents fixed-dimensional
  floating-point columns. Check the declared dimension and element type before
  using the [vector functions](../sql-reference/functions/vector.md).

This separates tabular metadata and retrieval from moving or decoding
potentially large media payloads. Use qualified file-access paths rather than
materializing whole objects in query results or treating an opaque FILE URI as
a directly accessible storage path.

## Choose a retrieval path

Start with the exact relational and distance-function behavior documented by
[Vector Search](../sql-reference/functions/vector-search.md). Evaluate
[vector indexes](../indexing/vector.md) when the query shape and index binding
are eligible. For text, review the [full-text index](../indexing/full-text.md),
its analyzer, and scoring semantics. Check the execution path before relying on
ANN, full-text, hybrid retrieval, or reranking. Recognized syntax is not proof
that a particular combination can be accelerated or executed end to end.

Apply the [performance workflow](performance.md) to measure correctness,
resource use, and latency against the same data and query semantics.

## Integrate with applications

Choose [CLI](../getting-started/clients/cli.md), [JDBC](../getting-started/clients/jdbc.md),
[REST](../getting-started/clients/rest-api.md), or the
[Python SDK](../getting-started/clients/python.md) according to your application's
needs. For governed media transfer, use the
[multimodal storage walkthrough](../getting-started/clients/multimodal-pilot.md). [AI functions](../sql-reference/functions/ai-functions.md) and
[AI-native architecture](../architecture/ai-native.md) describe model capability
contracts and their implementation boundaries. A model declaration alone does
not install a provider or qualify every modality. Review the
[roadmap](../getting-started/roadmap.md) for training-dataset, additional provider,
and qualification work that remains open.
