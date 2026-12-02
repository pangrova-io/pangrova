---
title: "Performance optimization"
description: "Diagnose query execution, choose workload-appropriate indexes, configure resources, and verify performance with reproducible evidence."
---

# Performance optimization

Pangrova uses Calcite for SQL planning and Velox for native vectorized
execution. Optimize the actual query and data layout before relying on an
index, a configuration change, or a proposed execution optimization.

## 1. Establish a baseline

Run a representative query against a known table snapshot and validate the
result before comparing performance. Record the input data, query, connector,
configuration, deployment resources, and client. Use
[EXPLAIN and query examples](../sql-reference/queries.md#explain) and
the query execution and profile facilities documented for the
[REST API](../getting-started/clients/rest-api.md) or [CLI](../getting-started/clients/cli.md).

## 2. Reduce unnecessary work

Project only the columns you need and use selective predicates where the
connector and planner support them. Review [query optimization](../architecture/query-optimization.md)
and [dynamic filters](../architecture/dynamic-filtering.md) to distinguish
implemented pruning paths from target designs.

Use an [index type](../indexing/index.md) for the workload it serves:

- Eligible BLOOM_FILTER and single-column BTREE can prune whole files under the Native hint contract.
- Other scalar index families describe JVM artifact intent, not proof of Native indexed execution or direct-row access.
- Vector and full-text indexes have their own build, retrieval, and
  approximation contracts.

Follow the [index DDL](../indexing/index-ddl.md), and verify the published
artifact, exact table version, eligible query plan, and result correctness
before attributing improvements to an index.

## 3. Bound execution resources

Review [resource configuration](../configuration/resources.md) and
[resource management](../architecture/resource-management.md) for admission,
memory and spill behavior. See the [native execution layer](../architecture/native-execution.md)
for execution ownership and [observability](../configuration/observability.md)
for the configured metrics and tracing model. Use the
[operations guide](../operations/index.md) when the apparent performance issue
is a deployment or recovery problem.

## 4. Measure again

Compare equivalent workloads and results using the same resources, snapshots,
cache conditions, client, and measurement methodology. For repeatable
lakehouse benchmarks, see the [TPC-derived benchmark methodology](../testing/tpc-benchmark-methodology.md).
This methodology is not a claim of certified TPC results or industry-leading
performance. Report observed latency, throughput, resource use, and
correctness separately from planned optimizations.
