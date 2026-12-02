---
title: "Operational resilience"
description: "Find the recovery runbook for an observed deployment problem and understand the staging qualification boundary."
---

# Operational resilience {#monthly-game-day-process}

Use these runbooks to diagnose and recover a self-hosted Pangrova deployment.
Review the [day-2 operations guide](../day-2.md) for the component's current
runtime coverage and the [resilience architecture](../../architecture/resilience.md)
for error classification and recovery contracts.

## Runbooks

| Observed issue | Runbook |
|---|---|
| The active Coordinator is unavailable or leadership cannot be confirmed | [Coordinator failover](runbooks/coordinator-failover-runbook.md) |
| A Worker is unavailable or interrupted while processing data | [Worker recovery](runbooks/worker-crash-runbook.md) |
| The metadata authority cannot be reached | [Metadata connectivity](runbooks/metadata-partition-runbook.md) |
| The cluster reports inconsistent connectivity or leadership | [Network partition recovery](runbooks/network-partition-runbook.md) |
| A Worker is running out of writable storage | [Disk-full recovery](runbooks/disk-full-runbook.md) |
| Node clocks differ enough to affect operation | [Clock synchronization](runbooks/clock-skew-runbook.md) |

Confirm the actual affected component and ownership before making changes.
Recover the service through its configured authority and verify query behavior,
data consistency, and resource release independently of the liveness endpoint.

## Qualification boundary

The detailed game-day scenarios are staging qualification exercises. They do
not establish measured recovery-time guarantees or an operating schedule.
Perform fault and recovery qualification only in an authorized, isolated
environment with a documented scope and rollback plan. Compare real
observations with the deployment's own recovery objectives.

The [production checklist](../../deployment/production-checklist.md) describes
the acceptance boundary. The earlier [staging exercise program](https://github.com/pangrova-io/pangrova/blob/main/engineering-records/operations/game-day/_exercise-program-record.md)
and qualification records remain in the source repository.
