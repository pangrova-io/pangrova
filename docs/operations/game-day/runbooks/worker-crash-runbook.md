---
title: "Worker Crash Runbook"
description: "Diagnose and recover from worker process crashes"
---

# Runbook: Worker Crash Recovery

**Use this runbook when:** A Worker has exceeded the configured heartbeat timeout
(30 seconds by default), its process has exited, or the Coordinator reports it
unavailable. Detection also depends on the monitoring sweep; 15 seconds is not
the default failure threshold.

**Risk and recovery contract:** Active tasks and shuffle ownership may need recovery. The configured heartbeat timeout is 30 seconds by default; sweep delay and actual recovery time must be measured.

[Repository qualification scenario](https://github.com/pangrova-io/pangrova/blob/main/engineering-records/operations/game-day/scenarios/gd-002-worker-crash-shuffle.md). It is a staging exercise, not production qualification or a guarantee of recovery timing. Use only in an approved isolated environment; this runbook describes diagnosis and recovery, not instructions for introducing faults.

## Step 1: Confirm the failure

Compare the Coordinator's authenticated Worker registry, the Worker process status, heartbeat observations and logs. Record process identity, affected task IDs and current attempt/epoch.

## Step 2: Assess query impact

Review affected queries and whether their attempts reached terminal state. Do not assume execution automatically replays or that a successful submission demonstrates recovery. Reconcile ambiguous table writes before retrying.

## Step 3: Reconcile shuffle ownership

Preserve spill and shuffle artifacts until their owning execution is proved drained or terminal. Use owner-driven cleanup and durable lifecycle evidence. Never delete residual files solely by path, age or naming pattern. Escalate unexplained objects.

## Step 4: Recover and verify the Worker

Collect diagnostics before restart, restore the configured role and durable admission directory, and confirm the expected identity is registered as `ACTIVE`. Run and verify a completed query that actually exercises the recovered Worker and relevant shuffle path.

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
