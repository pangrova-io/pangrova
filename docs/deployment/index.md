---
title: "Deployment"
description: "Choose a deployment model and follow the production acceptance path"
---

# Deployment

Pangrova can run its Coordinator and Worker in one standalone JVM, as separate
processes, or in containers. All of those application topologies use a separate
reachable MetaServer for internal metadata and execution ownership. This page
helps select the path and points to the authoritative configuration and acceptance material.

## Deployment models

| Model | Use for | Entry point | Trade-offs |
|---|---|---|---|
| Standalone | Development, evaluation, single-node tests | [Quickstart](../getting-started/quickstart.md), `bin/pangrova-standalone.sh` | One JVM owns Coordinator and Worker; requires an enrolled MetaServer connection; not an HA topology |
| Distributed processes | Production-style control/execution separation | [Distributed deployment](distributed.md) | Requires MetaServer, TLS, object storage, and Worker lifecycle management |
| Standalone Rust MetaServer | Bare-metal process deployment and 1/3/5-voter acceptance | [Rust MetaServer on bare metal](meta-server-bare-metal.md) | Service-only qualification; application migration and cross-host production acceptance remain separate |
| MetaServer release artifact | Exact-SHA packaging, detached signing, and operator verification | [MetaServer release verification](meta-server-release.md) | Requires an independently provisioned operator signing key and approval |
| Zero-PostgreSQL MetaServer on Kubernetes | Helm StatefulSets for 1/3/5 root voters or remote placement hosts | [Zero-PostgreSQL MetaServer on Kubernetes](meta-server-kubernetes.md) | Candidate packaging; live cluster, CNI, TLS, and cutover approval remain separate |
| Docker | Local clusters and container smoke tests | [Docker](docker.md), `deploy/docker/docker-compose-cluster.yml` | Container images must match the packaged Native library |
| Kubernetes / Helm | Managed clusters | [Helm / Kubernetes](helm-kubernetes.md) | Readiness, TLS, secrets, storage, and upgrade behavior must be configured and tested |

## Planning inputs

- [Planning](planning.md) covers capacity, storage, network, and topology decisions.
- [Production checklist](production-checklist.md) lists the infrastructure, security,
  storage, observability, and acceptance checks required before production.
- [Configuration](../configuration/index.md) defines the typed configuration model and
  process-specific keys.

## Prerequisites for the SQL distribution

The JDK and Worker Native library apply to the Coordinator/Worker distribution;
they are not prerequisites for the standalone Rust MetaServer executable.

- A compatible JDK and the packaged Native library for every Worker role.
- MetaServer with durable state, a verified release and the required root route,
  process enrollment and startup checks documented in the
  [MetaServer host guide](meta-server-bare-metal.md) and
  [Coordinator](../configuration/coordinator.md) /
  [Worker](../configuration/worker.md) configuration references.
- TLS for control-plane and Native transport in distributed deployments.
- Catalog and object-storage credentials scoped to the tenant and deployment.
- A tested recovery procedure for MetaServer voter loss, Coordinator loss,
  Worker loss, and storage interruption.

Do not provision a JDBC database for internal metadata or state-store migrations.
An optional external JDBC-backed catalog owns its own external metadata and
requires separate connector qualification.

Deployment readiness is a property of the concrete topology and workload, not of a
successful container start. Record the validation evidence for the release you operate.
