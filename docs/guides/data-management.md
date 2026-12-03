---
title: "Load and manage data"
description: "Choose a lakehouse format and warehouse, register tables, write data, access governed files, and manage the data lifecycle."
---

# Load and manage data

Pangrova works with open lakehouse tables and governed object references. Start
with the connector, storage backend, and operations that your deployment
supports instead of assuming that all formats have identical capabilities.

## 1. Connect to your lakehouse

Choose the format of your existing data, or the format you intend to write:

- [Apache Iceberg](../getting-started/connectors/iceberg.md): catalog types,
  snapshots, table reads, and supported write paths.
- [Apache Paimon](../getting-started/connectors/paimon.md): catalog configuration,
  snapshot planning, and connector-specific boundaries.
- [Lance](../getting-started/connectors/lance.md): managed datasets, warehouse
  configuration, snapshot reads, and supported table operations.

Review the [connector overview](../getting-started/connectors/index.md) and
[storage backends](../getting-started/catalogs/storage-backends.md) together.
Then follow [catalog management](../getting-started/catalogs/catalog-management.md)
to register the catalog and inspect the tables visible to your session. The
[multi-catalog example](../getting-started/catalogs/multi-catalog-example.md)
shows how to work with multiple registered catalogs.

## 2. Create tables and load data

Use the [DDL reference](../sql-reference/ddl.md) to select a supported table
definition. For data already represented as SQL rows, see
[INSERT and COPY INTO](../sql-reference/dml.md). The supported `COPY INTO` path
appends a query result from a `SELECT`; it does not implement arbitrary
file- or URI-based table loading. Review each connector's mutation and
publication constraints before choosing a write method.

## 3. Manage files and media

Use [Volumes, Stages and Files](../getting-started/catalogs/volumes-stages-files.md)
to discover the file data plane, bounded reads, and file transfer contracts.
[FILE](../data-types/ai-native/file.md) represents governed object metadata
rather than storing the entire file payload in every table row. File access,
table ingestion, and FILE construction have distinct authority and
qualification requirements; successful access to a Stage is not proof that
any file can be loaded directly into any table format. The
[multimodal Python walkthrough](../getting-started/clients/multimodal-pilot.md)
shows governed FILE access, bounded ranges and managed import, with the exact
acceptance limits.

## 4. Reuse a versioned Dataset

The development-cohort [Python Dataset reader](../getting-started/clients/python-training.md)
distinguishes retained snapshot SQL from explicit materialized range delivery.
Snapshot SQL reopens from the beginning; exact ordinal resume applies only to
materialized versions. Check the supported source and publication contract
before treating a Dataset as independently reproducible.

## 5. Manage changes over time

Review [versioning](../sql-reference/versioning.md) for time travel, snapshots,
and format-specific branches and tags. Use [maintenance](../sql-reference/maintenance.md)
to find supported compaction and cleanup operations, including their controlled
table requirements. [Streaming and refresh](../sql-reference/streaming.md)
documents the current CDC, continuous-query and dynamic-table boundaries.

Keep the connector, exact table version, and storage identity explicit when
validating change and recovery behavior. Review the
[production checklist](../deployment/production-checklist.md) and
[operations guide](../operations/index.md) before applying these workflows to
a deployment carrying important data.
