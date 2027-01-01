<p align="center">
  <img src="website/static/img/logo-transparent.png" alt="Pangrova" width="320" />
</p>

<h1 align="center">Pangrova</h1>

<p align="center"><strong>The Open Multimodal Data Foundation for Analytics and AI</strong></p>

<p align="center">Manage, store, query, and serve versioned tables, media, and sensor data for analytics and AI training.</p>

<p align="center">
  <a href="LICENSE"><img src="https://img.shields.io/badge/License-Apache%202.0-blue.svg" alt="Apache 2.0" /></a>
  <a href="https://github.com/pangrova-io/pangrova/actions/workflows/ci.yml"><img src="https://github.com/pangrova-io/pangrova/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI" /></a>
</p>

<p align="center">
  <a href="#quick-start">Quick Start</a> ·
  <a href="https://pangrova-io.github.io/pangrova/">Website</a> ·
  <a href="https://pangrova-io.github.io/pangrova/docs/">Documentation</a> ·
  <a href="docs/getting-started/roadmap.md">Roadmap</a>
</p>

## Available Today

Pangrova is an open-source distributed SQL engine for open lakehouses. Analyze
Apache Iceberg and Apache Paimon tables and managed Lance datasets, and use
scalar, vector, and full-text retrieval on supported query paths. See the
[connector capability matrix](docs/getting-started/connectors/index.md) and the
[multimodal data pilot](docs/getting-started/clients/multimodal-pilot.md).

## What We're Building

We're building an open foundation where teams can turn the same governed data
into analytical insights, reproducible training datasets, and replayable
episodes for robotics and autonomous driving. See the
[roadmap](docs/getting-started/roadmap.md) for work in progress and qualification
goals.

## The Name

Pangrova evokes the pangolin and the mangrove. The pangolin symbolizes
resilience, protection, and adaptability; the mangrove symbolizes deep roots,
interconnection, and a thriving ecosystem. Together, they express our vision
for data systems: resilient by design, adaptable by nature, and rooted in
openness.

## CLI Demo

https://github.com/user-attachments/assets/99867717-1361-4bb7-8882-f8516ef26f0a

Explore SQL, multimodal FILE data, scalar, full-text and vector indexes,
relational analytics, and table maintenance in a local Standalone session.
See the [demo guide](docs/getting-started/clients/cli-demo.mdx) for prerequisites
and replay instructions.

## Key Features

- **Open lakehouse access:** Query Apache Iceberg and Apache Paimon tables and
  managed Lance datasets. See [connectors](docs/getting-started/connectors/index.md)
  for supported operations.
- **Distributed Native execution:** Run vectorized relational processing on
  Workers and exchange columnar data through Apache Arrow Flight.
- **Storage-native retrieval through SQL:** Use scalar, vector and full-text
  retrieval within supported query paths. Optional governed model invocation
  connects external providers for data derivatives; Pangrova is not a model
  training or serving platform.
- **Open SQL clients:** Connect through JDBC, REST, the CLI, or the
  [Python SDK](docs/getting-started/clients/python.md) for authenticated SQL,
  streaming results and interactive data exploration. See the
  [Roadmap](docs/getting-started/roadmap.md#qualification-goals) for production
  qualification boundaries.
- **Optional ML data consumption:** Development adapters for PyTorch, Ray
  Data and Daft use the original authorized Python Dataset/Arrow contracts.
  The [Python ecosystem guide](docs/getting-started/clients/python-ecosystem.md)
  separates qualified development fixtures from pending distributed and
  production acceptance; the frameworks remain external consumers.

## Architecture

The Java Coordinator uses Apache Calcite for planning and owns authorization,
admission, scheduling, and final catalog commits. Workers execute relational
queries through C++20 and Velox via JNI, exchanging data and streaming results
through Apache Arrow Flight. MetaServer is the sole internal metadata authority,
using OpenRaft and RocksDB for durable replicated state. External catalogs keep
their own metadata and commit ownership; clients can still use the JDBC SQL
interface without an internal PostgreSQL service.

See the [architecture overview](docs/architecture/overview.md) for component
boundaries and execution details.

## Quick Start

1. Follow the [Quickstart](docs/getting-started/quickstart.md) to build from
   source, configure, and start a local Standalone instance.
2. Run the [first query](docs/getting-started/quickstart.md#run-your-first-query).
Optional: Run the [one-command Iceberg trial](docs/getting-started/quickstart.md#run-the-iceberg-trial-in-one-command)
against a separately provisioned, disposable local Standalone instance with
OAuth2 and multi-tenancy enabled, and an enrolled MetaServer connection. Do not
run the trial against a shared or production instance. The script connects over
plain HTTP on loopback only and does not support a TLS-only Coordinator. It verifies `click=2, purchase=1` and cleans
up its temporary data on success.

The first Native build compiles external dependencies. Standalone mode is for
development and evaluation; use the [deployment guide](docs/deployment/planning.md)
to plan a distributed deployment. For tooling requirements and platform-specific
instructions, see the [Developer Guide](docs/contributing/developer-guide.md).
Standalone, distributed processes, Docker and Helm require a reachable MetaServer
and enrolled process identities, not a separately provisioned internal PostgreSQL
database. Use the [MetaServer host guide](docs/deployment/meta-server-bare-metal.md)
and the [Coordinator configuration](docs/configuration/coordinator.md) for the
required service and client settings. An external JDBC-backed catalog is optional
and independent of Pangrova's internal metadata. The
[Docker quick start](docs/getting-started/quickstart.md#docker-quick-start) and
[Helm deployment guide](docs/deployment/helm-kubernetes.md) require verified,
same-source image digests; actual startup and first-query qualification for those
deployment candidates remain pending. Application migration and cross-host
production qualification are separate acceptance gates.

## Documentation

- [SQL Reference](docs/sql-reference/index.md)
- [Connectors](docs/getting-started/connectors/index.md)
- [Configuration](docs/configuration/index.md)
- [Deployment](docs/deployment/planning.md)

## Contributing

Contributions, bug reports, and documentation improvements are welcome.
See [CONTRIBUTING.md](CONTRIBUTING.md) and the
[repository guide](docs/contributing/repository-guide.md) to get started.

Report vulnerabilities through [SECURITY.md](SECURITY.md), not public issues.

## License

[Apache License 2.0](LICENSE). Third-party acknowledgements are in [NOTICE](NOTICE).
