---
title: "Network Partition Runbook"
description: "Diagnose and recover from cluster network partitions"
---

# Runbook: Network Partition (GD-004)

**Use this runbook when:** Connectivity between deployment roles or their shared metadata authority is impaired, or conflicting control-state observations require investigation.

**Risk and recovery contract:** Coordinator peers do not form a majority-consensus election. Shared JDBC metadata grants a single named control lease; query ownership and client routing are separate.

[Repository qualification scenario](https://github.com/pangrova-io/pangrova/blob/main/engineering-records/operations/game-day/scenarios/gd-004-network-partition.md). It is a staging exercise, not production qualification or a guarantee of recovery timing. Use only in an approved isolated environment; this runbook describes diagnosis and recovery, not instructions for introducing faults.

## Step 1: Confirm the partition

Compare liveness, readiness, configured network paths and the metadata database connection for the affected roles. Capture process IDs, current query ownership and logs without treating role logs as authority.

## Step 2: Verify current control authority

Read the current named `coordinator_leader` lease holder, epoch and expiration from the shared metadata authority using its database clock. Two historical LEADER observations do not alone establish simultaneous valid ownership. Escalate evidence of conflicting grants immediately.

## Step 3: Restore service

Work with the infrastructure and database owners to restore the qualified network routes and metadata authority. Do not force election by restarting guessed leaders. Keep unknown write outcomes in reconciliation until their actual commit status is established.

## Step 4: Verify Workers and query results

Check authenticated Worker registry and reachable advertised data endpoints on each intended client-serving Coordinator. Confirm liveness and readiness, then verify completed reads and controlled writes against the same durable authority. Record actual recovery time rather than assuming a configured lease period equals RTO.

## Recovery verification checklist

- [ ] Current authority and exact affected execution owners reconciled.
- [ ] Intended roles are live and ready; authenticated access is verified.
- [ ] Representative completed query results and committed state match acceptance expectations.
- [ ] No cleanup or retry relies on ambiguous ownership or publication state.
- [ ] Actual outage/recovery interval, diagnostics and remaining qualification gaps recorded.

## Escalation criteria

Escalate to the responsible database, storage or execution owner if authority cannot be established, an operation's outcome remains unknown, or data/state differs from the expected committed result. Avoid destructive cleanup or repeated blind restarts.

## Post-incident

Retain the incident timeline, exact query/operation IDs, owner and epoch evidence, recovery checks and follow-up decisions. Update measured qualification only when the corresponding evidence is complete.
