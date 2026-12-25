---
title: "Day-2 Operations"
description: "Rolling upgrade, online DDL, disaster recovery, autoscaling, and operational procedures"
sidebar_label: "Day-2 Operations"
---

# Pangrova — Day-2 Operations

> **Summary.** Epoch-fenced upgrades, online DDL, disaster recovery,
> autoscaling, and failure-recovery SOPs.

## Runtime coverage

| Capability | Entry and authority in this distribution |
| --- | --- |
| Recovery | The Coordinator constructs `RecoveryPlaybook` when `operations.enabled` is true. Explicit incidents with no installed handler are counted as escalations. Worker loss, timeout and OOM have no installed automatic remediation. |
| Scaling | No in-process autoscaler is shipped. Experimental scaling and suspend controller prototypes were retired because no server loop or Kubernetes client was wired. Use the deployment platform Worker controls and verify endpoint, resource and registry evidence before scaling in. |
| Upgrade | The distribution ships `bin/pangrova-rolling-upgrade.sh` for process lifecycle, library backup and readiness checks. The experimental Java controller prototype was retired because it required a host-supplied node operations implementation. |
| Asynchronous DDL | Not shipped. The experimental asynchronous DDL executor prototype was retired because there was no production job store or SQL dispatcher. Use synchronous DDL and reconcile the committed outcome. |
| JVM diagnostics | Not shipped as an in-process API. The experimental diagnostics and hot-reload prototypes were retired because the distribution registers no diagnostics HTTP endpoint or dynamic configuration API. Use deployment-level JVM tooling and restart-based configuration changes. |
| DR and config | Metadata replication and configuration hot-reload are deployment-owner responsibilities; the running Coordinator does not wire the retired operations prototypes. |

## Operate an existing deployment

Use [Planning](../deployment/planning.md) and the [Production checklist](../deployment/production-checklist.md) for the supported deployment configuration. For a change or incident, first record the deployment version, active roles, metadata authority, persistent admission directories, catalog storage paths and relevant query or operation identifiers.

## Protocol-epoch upgrades

The distribution uses one canonical Java/Native protocol descriptor epoch. Keep matching artifacts for each role; an older or newer descriptor is not implicitly compatible. The shipped rolling-upgrade helper manages process lifecycle, library backup and readiness checks, rather than proving arbitrary version-pair, metadata-migration or rollback safety.

For Helm deployments, the Kubernetes Deployment and StatefulSet controllers
own rollout reconciliation. Track the Coordinator Deployment generation and
ReplicaSets, the Worker StatefulSet revisions, and each Pod's UID, readiness
and `status.containerStatuses[].imageID`. After an operator restart, inspect
those objects before issuing a new change. The Worker exits its draining
lifecycle after its tasks complete and deregistration is acknowledged.
Record those engine receipts alongside the rollout revision and an
authenticated query result. A Pod readiness response alone covers process
readiness.

Upgrade safety remains the deployment owner's responsibility. The deployment
owner verifies the actual healthy runtime version before traffic restoration,
stops the rollout on failure, and records the durable rollout outcome.

Before upgrading a role:

1. Qualify the exact version pair, migrations, artifacts and rollback in an isolated copy of the intended topology.
2. Establish the current owner and operation identities. Drain and verify relevant attempts before stopping the process; a drain timeout is a blocker, not authorization to discard state or proceed.
3. Preserve persistent admission and metadata state. Verify the compatible role classpath and Native artifact inventory.
4. Start the intended role, verify liveness and readiness, and confirm authenticated completed reads and controlled writes against the same durable authority.
5. Record the observed recovery interval and evidence. Do not treat a successful process restart as a completed production qualification.

See [JNI runtime](../architecture/jni-runtime.md) for protocol and artifact identity.

## Online DDL

Use the published [DDL reference](../sql-reference/ddl.md) for supported synchronous operations and connector-specific restrictions. Asynchronous DDL submission is not available in this distribution; there is no public `SHOW DDL JOBS`, `CANCEL DDL JOB` or `ALTER ... ASYNC` SQL route. Coordinate maintenance with table owners, and reconcile the committed operation outcome before retrying any ambiguous DDL.

## Disaster recovery

PostgreSQL is the metadata and JDBC control-lease authority for the default distributed deployment. A named control lease is distinct from query ownership: unaffected Coordinators may independently own executions. A configured lease timeout is not the measured recovery time.

Plan database backup/restore, failover, object retention and persistent role identity preservation together. Test a restoration with the actual deployment topology and data. Recovery point and recovery time objectives must be measured; do not assume a particular RPO/RTO or automatic cache/backend fallback from a proposed architecture.

## Scaling

Adjust the deployed Worker count using the deployment's supported controls. Verify advertised endpoints, resource budgets and the authenticated Worker registry. Drain affected executions and confirm exact shuffle ownership and cleanup before removing a Worker. Unknown residency is not an authorization to remove artifacts or scale in.

No in-process autoscaler is shipped. Configure and qualify any external scaling integration separately. See the [Helm guide](../deployment/helm-kubernetes.md) and [resource configuration](../configuration/resources.md).

## Configuration changes

The shipped role launchers load the role YAML configuration at startup. Use the [configuration reference](../configuration/reference.md), explicit environment/secret references and deployment-specific change control. No public configuration hot-reload SQL or administrative dynamic-configuration API is wired by the current server.

Validate and apply changes after the needed drain/restart. Keep the full effective non-secret configuration and version in the deployment record; never log credentials or token values.

## System bootstrap and health

1. Provision the intended database, catalog storage, role configuration and persistent admission directories.
2. Start each Coordinator once and verify its liveness and current named JDBC control-lease observation.
3. Start Workers, and verify the expected authenticated registry and reachable data endpoints.
4. Register the intended qualified catalog; verify readiness and the actual result of an authenticated completed query.

The role launchers accept `--config <path>` and `--daemon`. The shipped health helper uses readiness, not a pure process-liveness signal. The example cluster-status script is not a working cluster-status API. Failure to load a catalog during initialization can fail startup; do not assume every catalog/plugin failure is isolated and degraded.

## Incident recovery

Follow the appropriate [recovery runbook](game-day/index.md). Establish the affected scope, preserve exact owner/epoch and query or operation evidence, and coordinate recovery with the deployment owner. A new operation requiring live authorization or metadata authority must fail closed when that authority is unavailable. Do not blindly retry uncertain commits or delete objects based on age or names. Treat unproven drain and ownership as recovery blockers.

For MetaServer TaskWindow state, use `ReadTaskWindow` and
`ResolveTaskWindow` with the original operation identity to inspect committed
coverage, confirmed frontier, drain custody and receipts. Out-of-order partial
completion is expected, but holes in the roster block window completion and the
confirmed frontier never skips them. Unknown external writes and unproven drain
remain open recovery blockers; expiry, TTL, maximum-slot limits and a process
restart never authorize resource release. Replacement requires a never-dispatched
attempt or a declared pure/idempotent sink contract plus a new attempt id and
explicit supersession; never retry DML or unknown external writes. Coordinator or
leader changes preserve the execution scope fence and require the exact current
ExecutionAnchor owner fence; stale owner/scope fences and conflicting receipts
are rejected.

For a managed Lance Blob write, the Coordinator logs
`event=blob_stage_unconfirmed` with the original query ID, commit fingerprint,
RPC failure and phase. The phase identifies preparation (`prepare`),
member verification (`members`), candidate observation (`observe`), or
retirement (`retire`). Use the identifiers to follow the existing
invocation on its assigned Worker before deciding how to recover.

## Post-recovery checklist

- [ ] Current authoritative metadata and control state verified.
- [ ] Exact affected execution owners and operation outcomes reconciled.
- [ ] Intended roles live and ready, with authenticated access and registered Workers.
- [ ] Representative completed SQL result and controlled durable write/read verified.
- [ ] Object/snapshot and cleanup evidence reconciled where relevant.
- [ ] Representative resource and performance observations compared with the acceptance baseline.
- [ ] Measured recovery interval, diagnostics and follow-up actions recorded.

## Observability integration

Use [observability configuration](../configuration/observability.md) and the [observability architecture](../architecture/observability.md) to provision the actual OTLP pipeline. Verify configured metrics, traces and structured logs with representative workloads. The operations library defines instrumentation extension points; it is not evidence that every proposed upgrade, scaling, hot-reload or recovery metric is emitted by the running Coordinator.

## Conditional Iceberg branch TTL cleanup

The maintenance leader scans the table control registry in pages. An automatic
drop requires an active `MANAGED` registration in the maintenance tenant's scope,
a catalog visible to `system`, and the original deployment and physical table
identity. An `OBSERVED` table or a `LINKED` table with a compaction or expiration
grant cannot enter this cleanup. Losing leadership invalidates the old scan,
including when the same process becomes leader again.

Set a positive `branch.ttl` such as `7d12h` on the table to opt in. Age is
measured from the branch head snapshot's commit timestamp. Invalid and overflowing
durations are ignored. `main`, tags and internal pins are excluded. A branch
with an explicit Iceberg reference lifetime remains protected until both
intervals have elapsed. The Coordinator records `reason=reference_lifetime`
when that interval prevents a drop and continues with other branches.

The conditional removal checks the original metadata file, table UUID, location,
reference type and head snapshot. After a successful drop the next decision
requires a fresh metadata base and the same TTL. A changed base, conflict or
unknown commit result stops work on that table until a later fresh scan.
The Coordinator never retries with an unconditional drop. Paimon has no
qualified conditional branch removal and cannot take this automatic path.

Standalone `CREATE` and `DROP` operations on branches and tags require table
`ALTER` and current catalog visibility for the caller's tenant. With
`pangrova.table-control.external-readonly=true` they use the same managed
ownership and physical identity checks as `ALTER TABLE` before changing a reference.

PostgreSQL-backed SDK `JdbcCatalog` instances support this operation through an
atomic SQL comparison of the complete old metadata location. This also protects
against a branch being replaced by a same-name tag at the same snapshot after
the TTL check. Data-file location does not determine catalog commit safety:
JDBC-backed tables are not rejected merely because their table root uses S3.

Configure the Iceberg catalog with `type=jdbc`, a `jdbc:postgresql:` `uri`,
`warehouse`, `jdbc.user`, and `jdbc.password` (credentials supplied through the
deployment's secret handling). The coordinator assembly includes the PostgreSQL
runtime driver; the connector declares it as an optional runtime dependency for
other assemblies. The ordinary connector factory uses SDK `CatalogUtil` wiring.

The currently verified non-JDBC path remains Hadoop catalog metadata on local
files with atomic version publication. REST, Hive, HDFS and Hadoop-catalog object
storage are not enabled by this change and fail explicitly. Supporting them
requires backend-specific atomicity/conditional-commit validation, not adding
URI schemes to an allowlist or falling back to `removeBranch().commit()`.
