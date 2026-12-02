---
title: "Metadata Partition Runbook"
description: "Diagnose and recover from metadata-store network partitions"
---

# Runbook: Metadata Store Partition

**Use this runbook when:** The Coordinator cannot reach the PostgreSQL metadata
authority (`pangrova_meta`), causing authorization, admission, metadata, or DDL
failures. Cached metadata does not replace live authorization or durable state.

**Risk and recovery contract:** New authorization, admission and publication that require live authority fail closed; already admitted execution is assessed separately. Cached metadata is not an alternative authority.

[Repository qualification scenario](https://github.com/pangrova-io/pangrova/blob/main/engineering-records/operations/game-day/scenarios/gd-003-metadata-partition.md). It is a staging exercise, not production qualification or a guarantee of recovery timing. Use only in an approved isolated environment; this runbook describes diagnosis and recovery, not instructions for introducing faults.

## Step 1: Confirm the partition

Compare the configured PostgreSQL health, Coordinator connection errors and liveness. Determine the affected scope and preserve query/DDL identifiers and logs. Check infrastructure connectivity through the deployment owner's approved diagnostic process.

## Step 2: Restore the metadata authority

Coordinate restoration of the configured metadata database and network route with the responsible administrator. Protect durable data, verify the selected database is the original authority, and do not change grants or replace it with an empty database as a recovery shortcut.

## Step 3: Verify recovery

Check authenticated catalog access and a completed representative query with the expected result. Verify current tenant/member permissions, exact metadata and any control/owner leases against the restored authority. Cache TTL is not a consistency guarantee.

## Step 4: Reconcile ambiguous operations

Compare any uncertain DDL or DML outcome with its authoritative operation state and committed table version before retrying. Check a representative table definition and actual data read; preserve the discrepancy evidence if any state remains uncertain.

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
