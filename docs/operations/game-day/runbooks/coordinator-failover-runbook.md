---
title: "Coordinator Failover Runbook"
description: "Diagnose and recover from coordinator failover"
---

# Runbook: Coordinator Failover

**Use this runbook when:** The active Coordinator is unresponsive, the cluster has no LEADER, or a scheduled failover is needed for maintenance.

**Risk and recovery contract:** Control-leader reconciliation can pause; unaffected Coordinators may still own queries. In-flight execution owned by the failed process requires terminal or recovery evidence; transparent replay is not guaranteed.

[Repository qualification scenario](https://github.com/pangrova-io/pangrova/blob/main/engineering-records/operations/game-day/scenarios/gd-001-coordinator-failover.md). It is a staging exercise, not production qualification or a guarantee of recovery timing. Use only in an approved isolated environment; this runbook describes diagnosis and recovery, not instructions for introducing faults.

## Step 1: Confirm the failure

Check the intended Coordinator's liveness, process status, logs and resource history. Preserve the last process identity and active query IDs. Distinguish process outage from lost metadata authority.

## Step 2: Verify control leadership

Check the current holder, expiration and epoch of the named JDBC `coordinator_leader` control lease using the metadata database clock. Historical LEADER/STANDBY messages are not current authority. Do not treat a missing or stale role log as proof that the holder expired.

## Step 3: Validate query service

Use an authenticated client and wait for a new query to finish; check the returned result and the intended Worker registry. Query admission can be independent of control leadership. Identify the exact old owner and terminal status of affected queries.

## Step 4: Recover and restore redundancy

Coordinate process recovery with the deployment owner. Preserve each role's durable admission state and identity. Never automatically replay an ambiguous write; reconcile its committed table snapshot and operation state first. Verify the recovered role's liveness, readiness and Worker connectivity.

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
