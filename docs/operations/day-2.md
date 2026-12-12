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
| Scaling | `AutoScalingController` implements scaling decisions for an injected worker-count source, executor and shuffle residency policy. Unknown residency keeps the current worker pool on scale-in. `KubernetesScalingExecutor` requires a host-supplied deployment client. The server has no Kubernetes client, autoscaling loop or predictive model wired. |
| Upgrade | The distribution ships `bin/pangrova-rolling-upgrade.sh`. The experimental Java controller requires a caller-supplied `NodeOperations` implementation. Verification must succeed before a node is reported upgraded. |
| Asynchronous DDL | `AsyncDdlExecutor` requires a job store with atomic state transitions and a callback. There is no shipped production job store or SQL dispatcher for this executor. Cancelling fences completion and skips queued work. A callback already executing can finish its external side effects. |
| JVM diagnostics | `JvmDiagnostics` uses the JDK for thread dumps, heap dumps and Flight Recorder. Trusted hosts supply caller identity for heap dumps and close the diagnostic service to release active recordings and the scavenger. The distribution does not register a diagnostics HTTP endpoint. |
| DR and config | The replication target, failover executor and hot-reload callbacks require host integration. The running Coordinator does not wire them from the examples below. |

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

A host embedding the experimental Java controller supplies `NodeOperations`.
Its `verify` method reads the healthy runtime's actual version. The controller
checks the starting version before drain and the deployed version before
restoring traffic. On failure it stops before the next node. A rollback
restores the prior runtime in the drained state, then verifies its version
before allowing traffic. Each node result records the forward failure phase,
observed version when available, and one of `UPGRADED`,
`FAILED_WITHOUT_ROLLBACK`, `ROLLED_BACK`, or `ROLLBACK_FAILED`. Recovery
failures carry their own reason alongside the forward failure. Results belong
to that Java invocation. The deployment owner maintains its durable rollout
record.

Before upgrading a role:

1. Qualify the exact version pair, migrations, artifacts and rollback in an isolated copy of the intended topology.
2. Establish the current owner and operation identities. Drain and verify relevant attempts before stopping the process; a drain timeout is a blocker, not authorization to discard state or proceed.
3. Preserve persistent admission and metadata state. Verify the compatible role classpath and Native artifact inventory.
4. Start the intended role, verify liveness and readiness, and confirm authenticated completed reads and controlled writes against the same durable authority.
5. Record the observed recovery interval and evidence. Do not treat a successful process restart as a completed production qualification.

See [JNI runtime](../architecture/jni-runtime.md) for protocol and artifact identity.

## Online DDL

Use the published [DDL reference](../sql-reference/ddl.md) for supported synchronous operations and connector-specific restrictions. The experimental asynchronous executor has no public `SHOW DDL JOBS`, `CANCEL DDL JOB` or `ALTER ... ASYNC` SQL route in this distribution. Coordinate maintenance with table owners, and reconcile the committed operation outcome before retrying any ambiguous DDL.

## Disaster recovery

PostgreSQL is the metadata and JDBC control-lease authority for the default distributed deployment. A named control lease is distinct from query ownership: unaffected Coordinators may independently own executions. A configured lease timeout is not the measured recovery time.

Plan database backup/restore, failover, object retention and persistent role identity preservation together. Test a restoration with the actual deployment topology and data. Recovery point and recovery time objectives must be measured; do not assume a particular RPO/RTO or automatic cache/backend fallback from a proposed architecture.

## Scaling

Adjust the deployed Worker count using the deployment's supported controls. Verify advertised endpoints, resource budgets and the authenticated Worker registry. Drain affected executions and confirm exact shuffle ownership and cleanup before removing a Worker. Unknown residency is not an authorization to remove artifacts or scale in.

The experimental scaling module is an extension point, not a running Kubernetes autoscaler. Configure and qualify any external scaling integration separately. See the [Helm guide](../deployment/helm-kubernetes.md) and [resource configuration](../configuration/resources.md).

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

Tables with `branch.ttl` use conditional branch removal against the observed
snapshot. `main` and tags are never cleanup candidates. A conflict or unknown
commit result defers work until a later fresh scan; it does not replay an
unconditional drop or continue acting on the stale ref listing.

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
