---
title: "Project positioning"
description: "Understand Pangrova's open multimodal data foundation vision, current lakehouse SQL capabilities, and product boundary."
---

# Project positioning {#project-positioning-value-and-target-customers}

Pangrova is building **The Open Multimodal Data Foundation for Analytics and AI**.

**Available today.** Pangrova is an open-source distributed SQL engine for open
lakehouses. It supports relational analytics and documented retrieval paths
over existing tables without requiring migration to a proprietary storage
format. The [connector capability matrix](connectors/index.md) and
[multimodal data pilot](clients/multimodal-pilot.md) describe supported paths
and prerequisites.

**What we're building.** We want teams to manage, store, query, and serve
versioned tables, media, and sensor data. The goal is to turn the same governed
data into analytical insights, reproducible training datasets, and replayable
episodes for robotics and autonomous driving. These end-to-end workflows are
a direction for the project, not a production support claim.

## Core Problems

Data platforms often maintain separate data copies and orchestration paths for
analytics and retrieval. This makes table versions, schema evolution, and
authorization harder to reconcile. Pangrova uses a common SQL entry point,
connector contracts, and distributed execution over open lakehouse formats.

## Advantages and Evidence Boundaries

- **Open storage:** read and manage supported Apache Iceberg, Apache Paimon,
  and managed Lance datasets through the connector boundary.
- **Native execution:** use Calcite planning and Velox vectorized processing with
  Arrow interoperability; validate the actual workload and execution plan.
- **Multimodal data:** manage governed FILE references, VECTOR columns, and
  documented retrieval/index paths alongside relational data.
- **Ownership and governance:** preserve connector-specific table identity,
  snapshot semantics, and documented authorization contracts.

These are architectural goals and implemented components. They are not measured
claims about performance, storage reduction, scale, or full connector parity.
Refer to the [connector overview](connectors/index.md),
[architecture](../architecture/index.md), and [roadmap](roadmap.md) for the
current scope and qualification boundaries.

## Example Scenarios and Validation Priorities

A team can evaluate a known relational workload over its existing lakehouse
catalog first. Then evaluate a workload that uses vector distances or
full-text retrieval with business predicates on the same known data version,
checking exact result semantics, eligible indexes, and governance separately.
Start with the [quickstart](quickstart.md) and
[analytics and multimodal data guide](../guides/analytics-and-retrieval.md).

## Current Maturity and Future Directions

Pangrova focuses on the data and query foundation. Application-specific model
orchestration, training loops, and application policies are not part of that
foundation. The [product boundary](../architecture/product-boundary.md) defines
storage ownership and the external integration contract. Reference Dataset reads
reuse retained source versions rather than requiring a full copy; explicit
materialization has a separate delivery contract. Both depend on the eligible
format and read strategy described in the
[Python Dataset reader](clients/python-training.md). SQL, indexes, runtime
components, and format capabilities must be
evaluated independently. Review the [production checklist](../deployment/production-checklist.md)
before accepting deployment or comparative performance claims.
