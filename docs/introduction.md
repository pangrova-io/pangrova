---
title: "Overview"
description: "Explore Pangrova's open multimodal data foundation vision and start using the distributed SQL engine for open lakehouses."
slug: /
---

# Overview {#introduction}

Pangrova is building **The Open Multimodal Data Foundation for Analytics and AI**.

**Available today.** The open-source distributed SQL engine queries Apache
Iceberg and Apache Paimon tables and supports managed Lance datasets, subject
to each connector's capabilities. Apache Calcite plans SQL; C++20 Workers
execute vectorized fragments with Velox and exchange columnar data over Arrow
Flight.

**What we're building.** We want teams to turn the same governed data into
analytical insights, reproducible training datasets, and replayable episodes
for robotics and autonomous driving. These are development goals, not a claim
of end-to-end support. See the [project positioning guide](getting-started/project-positioning.md)
and [roadmap](getting-started/roadmap.md). The
[product boundary](architecture/product-boundary.md) explains storage ownership
and why model orchestration and training execution remain external.

## Explore the documentation

Start with a deployment, connect a client, or find the task you want to complete.

<div class="docs-card-grid docs-card-grid--featured">
  <a class="docs-card docs-card--featured" href="getting-started/quickstart/"><strong>Run your first query <span aria-hidden="true">→</span></strong><span>Build from source, start a standalone Coordinator and Worker, and execute SQL.</span></a>
  <a class="docs-card" href="deployment/"><strong>Deploy Pangrova <span aria-hidden="true">→</span></strong><span>Plan a self-hosted deployment with Docker, Helm / Kubernetes, or distributed components.</span></a>
</div>

### Work with your data

<div class="docs-card-grid">
  <a class="docs-card" href="getting-started/connectors/"><strong>Catalogs &amp; storage</strong><span>Connect Iceberg, Paimon, and Lance. Choose a supported warehouse backend.</span></a>
  <a class="docs-card" href="guides/data-management/"><strong>Load &amp; manage data</strong><span>Register tables, write data, access Stage and Volume files, and maintain snapshots.</span></a>
  <a class="docs-card" href="guides/analytics-and-retrieval/"><strong>Analytics &amp; multimodal data</strong><span>Run SQL; work with FILE references, vectors, and supported retrieval paths.</span></a>
  <a class="docs-card" href="guides/performance/"><strong>Performance optimization</strong><span>Inspect query plans, select indexes, configure resources, and measure results.</span></a>
  <a class="docs-card" href="configuration/security/"><strong>Security &amp; reliability</strong><span>Configure authentication and access control, and review the supported security model.</span></a>
  <a class="docs-card" href="operations/"><strong>Operations &amp; troubleshooting</strong><span>Observe deployments, follow day-2 procedures, and use failure-recovery runbooks.</span></a>
</div>

## Clients

Choose the interface for your application. All paths use the configured
Pangrova service and its authorization boundaries. The REST Catalog API is a
server-side catalog surface for external tooling, not a client.

<div class="docs-card-grid">
  <a class="docs-card" href="getting-started/clients/cli/"><strong>CLI</strong><span>Explore catalogs and run SQL interactively.</span></a>
  <a class="docs-card" href="getting-started/clients/jdbc/"><strong>JDBC</strong><span>Connect Java applications and JDBC-compatible tools.</span></a>
  <a class="docs-card" href="getting-started/clients/python/"><strong>Python SDK</strong><span>Install from source; submit authenticated SQL, stream Arrow batches, and read governed data.</span></a>
  <a class="docs-card" href="getting-started/clients/rest-api/"><strong>REST API</strong><span>Submit queries, observe execution, and use the documented HTTP and Flight interfaces.</span></a>
  <a class="docs-card" href="getting-started/clients/rest-catalog-api/"><strong>REST Catalog API</strong><span>Server-side catalog API for external tooling; not a client module.</span></a>
</div>

See the [Client Capability Matrix](getting-started/clients/client-capability-matrix.md)
for the verified capability surface of each client.

See the [CLI Demo](getting-started/clients/cli-demo.mdx) for a short recorded
example of the interactive workflow.

## Key Capabilities

- **Open table formats:** Iceberg, Paimon, and managed Lance through a pluggable
  Connector SPI. Check each connector's table, file, write, and versioning limits.
- **Native execution:** Calcite planning, vectorized Velox execution, Arrow data
  exchange, resource management, and spilling.
- **Analytics and retrieval:** relational SQL, `VECTOR` and `FILE` types, and
  data-skipping, lookup, spatial, full-text, and vector index implementations.
- **Versioned data and governance:** format-specific snapshots, branches and tags,
  authentication, authorization, lineage, and operational controls.

> **Support boundary.** Syntax, an SPI, or a component test alone do not establish
> end-to-end support. Review each feature's connector, runtime, and maturity
> constraints. The Python SDK and bounded Dataset snapshot/materialized read
> contracts are development cohorts; complete connector parity, independent
> distributed delivery, resumable snapshot cursors, dynamic-table refresh and
> materialized-view lifecycles require additional qualification. Model serving,
> training and online feature serving are outside the product scope. Overall
> production and comparative performance qualification
> remain open; see the [roadmap](getting-started/roadmap.md).

### Reference and architecture

<div class="docs-card-grid">
  <a class="docs-card" href="sql-reference/"><strong>SQL reference</strong><span>Statement contracts, functions, execution constraints, and examples.</span></a>
  <a class="docs-card" href="data-types/"><strong>Data types</strong><span>Type syntax, storage mapping, and connector boundaries.</span></a>
  <a class="docs-card" href="configuration/"><strong>Configuration reference</strong><span>Component settings, resource limits, security, and key definitions.</span></a>
  <a class="docs-card" href="architecture/"><strong>How Pangrova works</strong><span>System architecture, data ownership, native execution, and design invariants.</span></a>
  <a class="docs-card" href="contributing/developer-guide/"><strong>Contribute</strong><span>Build the project, run tests, and develop connectors and engine components.</span></a>
  <a class="docs-card" href="getting-started/roadmap/"><strong>Roadmap</strong><span>Development priorities and outstanding qualification work.</span></a>
</div>

## Problems and Audience

Pangrova is intended for data platform teams using open lakehouse formats,
applications that combine relational filters with retrieval, and integrators
operating their own deployments. Start with a bounded proof of concept using
your real data, correctness expectations, and baseline workload. Review the
[project positioning guide](getting-started/project-positioning.md) and
[production checklist](deployment/production-checklist.md) before deciding
whether a deployment is ready for your use case.
