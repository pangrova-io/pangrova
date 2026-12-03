---
title: "Product Boundary"
description: "Storage-first scope, ownership, integration seams, and architecture review criteria"
---

# Product Boundary

**Decision:** Pangrova is an open lakehouse data foundation and distributed SQL
engine. Its responsibility ends at durable, governed data and efficient,
reproducible access. AI applications, feature-serving platforms, data-loading
frameworks, and model-training systems are customers of that data foundation,
not subsystems that Pangrova must recreate.

This boundary governs roadmap and new code. It does not imply that every
currently documented capability is production-qualified. Existing public
compatibility must be reviewed before removal, and a capability is not
advertised until its full applicable execution path is validated.

## Ownership

| Area | Pangrova owns | Outside the core |
|---|---|---|
| Open data | Catalog, connector contracts, table/file identity, schema, snapshots, row identity, transactions, durable publication, retention and reclamation | Business-specific pipelines and application state |
| Governed files and multimodal data | Stage/Volume, FILE and format-owned Blob, original bytes and references, metadata, typed labels and vectors, lineage, authorized range delivery and bounded inspection | OCR, ASR, captioning, detection, transcoding, media production, robotics/episode processing and other domain-specific transform pipelines |
| Relational and retrieval execution | SQL, native scan, joins, exchange, materialization, CDC, scalar/full-text/vector/hybrid indexes, coverage, exact/ANN retrieval and resource controls | Retrieval-to-generation application pipelines, agents, prompt workflows, model quality management and inference serving |
| Datasets | Logical immutable versions, exact source references, selection and schema identity, access, retention, ordinary snapshot reads, optional explicit reusable materialization, proven split/cursor interfaces | Training/validation workflow policy, sampling, epoch and shuffle orchestration, rank/worker mapping, elastic scheduling, model/optimizer checkpoints and experiments |
| External integration | Open connector/provider SPI, SQL/JDBC/REST/Arrow Flight/Python, model identity and vector compatibility as **data provenance** | Model download, weights, training, fine-tuning, hosting, GPU scheduling, model registry and promotion, online Feature Store or evaluation platform |

Data engineering transforms may be executed by the existing generic query,
UDF or generation mechanisms within their documented resource and authorization
contracts. A user can import outputs of external models or invoke an explicit
governed external integration. This does not transfer ownership of that model or
application workflow to Pangrova. No new concrete model, training framework,
model runtime, or model-specific quality pilot is a required server dependency.
Existing provider compatibility is not a reason to expand the product into a
model platform.

## Dataset semantics

A logical Dataset version names a reproducible selection of data, not a
particular training run or a mandatory second physical copy. Its manifest
binds source/table incarnation and snapshot or exact file versions, selection
or normalized plan, schema, policy/lineage, and the promised retention.

- **Snapshot:** ordinary version-bound SQL/connector access. An unordered
  relational result may be reproducible without promising an ordered cursor.
- **Selection:** exact versioned row or file membership, when supported; do
  not duplicate payloads merely to name a curated collection.
- **Materialized:** explicit, independently justified derivation through shared
  Generation/Materialization, with exact output receipts and consumer roots.
  No silent fallback converts a reference into a materialized copy.

Only publish a mode when its real retention and access route are proven.
Do not infer an exact row count or deterministic order from file statistics.
A separately qualified resumable split contract may expose stable opaque
identities and within-split positions for external loaders. They own sampling,
assignment, consumption acknowledgements and model checkpoint atomicity.
A reader close, expiry or failed task is not physical drain. Reuse ordinary
execution ownership and generic storage roots; no parallel dataset scheduler,
durable execution authority, garbage collector or data transport.

See the [Dataset read strategy ADR](training-dataset-read-adr.md) for details.

## Integration and access boundary

Use standard interfaces and independent adapters rather than adding a service
for every consumer. External loaders can use SQL/Flight/Arrow iterators or
explicitly scoped native table/object access. The latter requires the same
immutable version, current whole-object authorization, exact backend
identity, promised retention and bounded credentials; it must not bypass
row filtering or column masking.

Vector and text indexes are database capabilities. Record input schema,
snapshot, vector space, dimension, metric, and generation provenance.
Evaluate coverage and approximate recall against an exact data-plane oracle.
Model training, semantic benchmark selection and application-level model
quality are external responsibilities. A specific embedding model is not part
of the storage index's identity contract beyond explicit provenance and
compatibility of the actual vectors.

## Architecture admission criteria

A new feature belongs in core only when **all** of the following are true:

1. Its primary effect is a generally reusable data/storage, query or
   governance capability; an application can change models or training
   frameworks without changing the feature's contract.
2. Its authoritative state, commit/retention owner and failure semantics fit
   an existing domain or an explicitly justified general domain. It must not
   duplicate an existing query, generation, connector, GC, or transport path.
3. It preserves open format and protocol boundaries, avoids unnecessary data
   copies, and has a clean optional integration seam.
4. Its documented semantics can be validated on the real affected
   coordinator/worker, storage and connector path; unsupported cases fail
   explicitly. New mandatory runtime dependencies require a storage/query
   justification, not an application demo.
5. The PR identifies compatibility/migration, bounded resources, concurrent
   operations, recovery, retention and test evidence. A feature outside this
   boundary is an external integration proposal, not a core roadmap item.

No new model-specific adapter is wired into default Coordinator, Worker, or
Standalone runtime merely to demonstrate a workload. No training framework
dependency or training-control state is added to the server or the base SDK.
A minimal optional client example can show how to consume data without
implementing a second loader or training platform. Do not remove an existing
public compatibility path without identifying the owning API, callers and
a safe migration.

## Evidence behind the decision

- [lakeFS Enterprise Datasets](https://docs.lakefs.io/datasets/) separates
  immutable references from payload storage and explicitly documents that
  source GC can invalidate references. Pangrova must protect the actual bytes.
- [Lance PyTorch integration](https://lance.org/integrations/pytorch/) and
  [Lance tags and branches](https://lance.org/guide/tags_and_branches/)
  illustrate direct consumption and format-level retained versions.
- [Snowflake Datasets](https://docs.snowflake.com/en/developer-guide/snowflake-ml/dataset)
  illustrate an explicit materialized immutable data object with storage
  costs; this is one useful mode, not the only design.
- [Databricks UCDataset](https://docs.databricks.com/aws/en/machine-learning/ai-runtime/develop-workloads/load-uc-tables)
  is a Beta direct Delta reader with explicit limitations (including row
  policies and checkpointing); it does not prove arbitrary ordered replay.
- [Iceberg REST Catalog](https://iceberg.apache.org/rest-catalog-spec/)
  and [Arrow Flight RPC](https://arrow.apache.org/docs/format/Flight)
  illustrate interoperable metadata and data interfaces.
- [Ray Data and Train](https://docs.ray.io/en/latest/train/user-guides/data-loading-preprocessing.html)
  and [Mosaic Streaming](https://docs.mosaicml.com/projects/streaming/en/stable/api_reference/generated/streaming.StreamingDataset.html)
  provide training consumption, sharding and recovery. [Feast](https://docs.feast.dev/v0.58-branch)
  owns a separate ML feature-serving layer. These are integration targets,
  not core subsystem designs.

The [Roadmap](../getting-started/roadmap.md) is the delivery plan within
this boundary. New scope must have a concrete architecture decision before
implementation, not appear in the roadmap because another product has it.
