---
title: "Coordinator Failover Runbook"
description: "Diagnose and recover from coordinator failover"
---

# Runbook: Coordinator Failover

**Use this runbook when:** The active Coordinator is unresponsive, the cluster has no LEADER, or a scheduled failover is needed for maintenance.

**Risk and recovery contract:** Control-leader reconciliation can pause; unaffected Coordinators may still own queries. In-flight execution owned by the failed process requires terminal or recovery evidence; transparent replay is not guaranteed.

A staging exercise is not production qualification or a guarantee of recovery timing. Use only in an approved isolated environment; this runbook describes diagnosis and recovery, not instructions for introducing faults.

## Step 1: Confirm the failure

Check the intended Coordinator's liveness, process status, logs and resource history. Preserve the last process identity and active query IDs. Distinguish process outage from lost metadata authority.

## Step 2: Verify control leadership

For the JDBC control provider, inspect the current lease against the
metadata database clock using a read-only connection.

```sql
SELECT holder_id, epoch, expires_at, expires_at > clock_timestamp() AS live
FROM distributed_lease
WHERE lease_key = 'coordinator_leader';
```

Record the complete holder value, epoch and expiration together. For a
process-bound Coordinator the format is `process:<length>:<id><incarnation>`.
The length counts UTF-16 code units of the logical ID. Preserve embedded
separators. For example, `process:3:c-1boot-a` identifies `c-1` and `boot-a`.
A logical ID alone cannot establish ownership. In a registry-managed
deployment, compare both fields and the epoch with the current LEADER
registration, then read the lease again. A change or missing match leaves
the destination unconfirmed. Meta membership does not populate a second
SQL registration, and a dedicated Meta QUERY service has no such lease.

After a restart, expect the new incarnation to wait for the prior term to
expire or be explicitly released. Confirm a higher epoch before attributing
singleton work to the new process. Preserve the lease row and its epoch.
Historical role messages do not prove an active term. For an ambiguous
materialization publication, reconcile the exact command receipt, original
event and generation before deciding whether any further action is safe.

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
