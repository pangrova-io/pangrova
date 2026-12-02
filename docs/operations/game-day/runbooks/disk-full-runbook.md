---
title: "Disk-Full Worker Runbook"
description: "Diagnose and recover from exhausted worker storage"
---

# Runbook: Disk Full on Worker (GD-005)

**Use this runbook when:** A worker node's spill directory or native SSD cache is full, causing query failures or cache degradation.

**Risk and recovery contract:** Capacity exhaustion can fail spill or cache operations. Worker survival and transparent cache fallback are not guaranteed.

[Repository qualification scenario](https://github.com/pangrova-io/pangrova/blob/main/engineering-records/operations/game-day/scenarios/gd-005-disk-full-worker.md). It is a staging exercise, not production qualification or a guarantee of recovery timing. Use only in an approved isolated environment; this runbook describes diagnosis and recovery, not instructions for introducing faults.

## Step 1: Identify exhausted resources

Review the configured Worker spill, shuffle service and SSD cache locations, actual free bytes/inodes, logs and current attempts. Spill failure may be reported as `RESOURCE_SPILL_FAILED` (`RESOURCE-0002`). Check authenticated Worker status; `ACTIVE` is not proof that current queries can finish.

## Step 2: Reclaim safely

Pause affected new workloads according to the operating procedure and allow exact owners to drain. Use application-owned cleanup with terminal evidence. Do not remove task, shuffle, index, FILE or cache objects based on filename or age. Escalate unexplained residuals to the owner rather than removing them manually.

## Step 3: Restore capacity

Coordinate volume expansion or measured quota changes with the infrastructure owner. Validate the intended configuration; apply restart-only changes after orderly drain, preserving identities and durable state.

## Step 4: Verify recovery

Check free space and the intended Worker registry. Execute a bounded representative query through the affected spill or cache path and verify its terminal result. Confirm cleanup completed for the exact owners and monitor retained bytes; record throughput/latency only from measured workloads.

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
