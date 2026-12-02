---
title: "Clock Skew Runbook"
description: "Diagnose and recover from coordinator or metadata clock skew"
---

# Runbook: Clock Skew (GD-006)

**Use this runbook when:** One or more nodes have significant clock drift,.

**Risk and recovery contract:** Host clock drift can affect authentication, observability and REMOTE shuffle. JDBC lease expiry uses the metadata database clock; it cannot be inferred solely from a host's time.

[Repository qualification scenario](https://github.com/pangrova-io/pangrova/blob/main/engineering-records/operations/game-day/scenarios/gd-006-clock-skew.md). It is a staging exercise, not production qualification or a guarantee of recovery timing. Use only in an approved isolated environment; this runbook describes diagnosis and recovery, not instructions for introducing faults.

## Step 1: Measure clock discipline

Compare time synchronization status for the Coordinator, Worker and metadata database hosts against their configured time authority. Record actual drift and the error observations. REMOTE shuffle uses the stricter documented 50 ms clock budget.

## Step 2: Restore time synchronization

Coordinate time correction with the operating system and database owners, preserving active execution and durable identities. Do not assume correction alone repairs existing authentication or execution state.

## Step 3: Verify authentication and leases

Use a legitimate credential through the configured authentication path and verify a completed authorized query. The JWT parser's tolerance does not override strict expiry validation by the authenticator. Check the current named JDBC control lease and owner epochs with the database clock.

## Step 4: Verify data and ordering

Inspect actual committed snapshots using connector-specific metadata. Snapshot identifiers are not wall-clock timestamps; distinguish identifiers, commit timestamps and event times. Reconcile uncertain operations and confirm a fresh read returns the expected result.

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
