package org.pangrova.coordinator.query.statement;

import org.pangrova.coordinator.exception.MaintenancePostSettlementException;
import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;

import org.pangrova.coordinator.clustering.WorkerReclusterDispatcher;
import org.pangrova.coordinator.maintenance.contract.ScheduledFence;
import org.pangrova.coordinator.maintenance.enums.GcDomain;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.metadata.resolution.ConnectorTableLookup;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;
import org.pangrova.table.api.maintenance.CompactionWorkStatistics;
import org.pangrova.table.api.maintenance.TableMaintenancePolicy;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPublicationMetrics;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.clustering.ClusteringMaintenance;
import org.pangrova.connector.api.exception.ClusteringPublicationException;
import org.pangrova.connector.api.enums.ClusteringMode;
import org.pangrova.connector.api.enums.ClusteringState;
import org.pangrova.parser.api.ast.statement.ReclusterTableStatement;
import org.pangrova.parser.api.ast.statement.SetClusteringOrderStatement;
import org.pangrova.parser.api.ast.statement.ShowClusteringStatusStatement;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.SnapshotExpirationArgumentPolicy;
import org.pangrova.connector.api.enums.RetentionBound;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableCapabilities;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.coordination.api.lease.LeaseEntry;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;

/**
 * Executes maintenance only for controlled tables, under a policy and a
 * distributed lease.
 *
 * <p>OBSERVED tables are rejected without touching the connector. LINKED tables
 * execute only operations their policy explicitly enables, and only after the
 * format version is observed twice and found stable: an external writer that
 * commits between those observations aborts the run. MANAGED tables use the
 * ownership defaults. Every attempt that reaches execution is recorded in
 * {@code table_control_maintenance_run} with the version observed beforehand.</p>
 */
public final class ControlledTableMaintenance {
    private final ExecutionTraceContextFactory traceContexts;

    private static final Logger LOG = LoggerFactory.getLogger(ControlledTableMaintenance.class);
    private static final Duration DEFAULT_LEASE_TTL = Duration.ofMinutes(30);
    private static final String SOURCE = "MAINTENANCE";
    private static final String CLUSTERING_REVISION = "clustering_revision";
    private static final String SYSTEM_ACTOR = "system:maintenance";
    public static final String SYSTEM_TENANT = "system";
    private static final String MODE_MANUAL = "MANUAL";
    private static final String MODE_AUTOMATIC = "AUTOMATIC";

    private final CatalogRegistry catalogs;
    private final TableControlMaintenanceService policyService;
    private final DistributedLease lease;
    private final String holderId;
    private final Duration leaseTtl;
    private final Clock clock;
    private volatile WorkerReclusterDispatcher reclusterDispatcher;
    private volatile org.pangrova.coordinator.query.audit.TableControlAuditEmitter audit;
    private volatile CompactionPageAuthority compactionAuthority;
    private volatile ManagedBlobExpiration blobExpiration;

    @FunctionalInterface
    public interface ManagedBlobExpiration {
        List<TypedRow> withOriginal(TableControlRecord record, ConnectorSession session,
                java.util.function.Function<ConnectorMetadata, List<TypedRow>> execute);
    }

    public synchronized void installManagedBlobExpiration(ManagedBlobExpiration owner) {
        if (blobExpiration != null) throw new IllegalStateException("Blob expiration owner is already installed");
        blobExpiration = java.util.Objects.requireNonNull(owner);
    }

    // The process owns host installation and shutdown; both callers borrow the same qualification and execution.
    private volatile WorkerCompactionExecution workerCompaction;

    /** Installs the same qualified Worker host used by scheduled maintenance. */
    public synchronized void installWorkerCompaction(WorkerCompactionRunHost host) {
        if (workerCompaction != null || compactionAuthority != null) {
            throw new IllegalStateException("A compaction execution owner is already installed");
        }
        java.util.Objects.requireNonNull(host).install();
        workerCompaction = host;
    }

    public ControlledTableMaintenance(CatalogRegistry catalogs,
            TableControlMaintenanceService policyService, DistributedLease lease,
            String holderId, ExecutionTraceContextFactory traceContexts) {
        this(catalogs, policyService, lease, holderId, DEFAULT_LEASE_TTL, Clock.systemUTC(), traceContexts);
    }

    /** Creates the executor with explicit lease TTL and clock for deterministic tests. */
    public ControlledTableMaintenance(CatalogRegistry catalogs,
            TableControlMaintenanceService policyService, DistributedLease lease,
            String holderId, Duration leaseTtl, Clock clock, ExecutionTraceContextFactory traceContexts) {
        this.traceContexts = java.util.Objects.requireNonNull(traceContexts, "traceContexts");
        this.catalogs = java.util.Objects.requireNonNull(catalogs, "catalogs");
        this.policyService = java.util.Objects.requireNonNull(policyService, "policyService");
        this.lease = lease;
        this.holderId = holderId == null || holderId.isBlank() ? "coordinator" : holderId;
        this.leaseTtl = leaseTtl == null ? DEFAULT_LEASE_TTL : leaseTtl;
        this.clock = clock == null ? Clock.systemUTC() : clock;
    }

    /** Records every maintenance attempt in the durable audit trail. */
    public void setTableControlAudit(
            org.pangrova.coordinator.query.audit.TableControlAuditEmitter emitter) {
        this.audit = emitter;
    }

    /** Provides staging for SQL RECLUSTER on a process with authenticated Workers. */
    public void setReclusterDispatcher(WorkerReclusterDispatcher dispatcher) {
        reclusterDispatcher = java.util.Objects.requireNonNull(dispatcher, "dispatcher");
    }

    /**
     * Explicit synchronous candidate composition. Production bootstrap must not wire
     * this local-stage path to the durable Worker authority before qualification.
     */
    synchronized void setCompactionPageAuthority(
            CompactionPageAuthority authority) {
        if (workerCompaction != null) throw new IllegalStateException("Worker compaction already installed");
        this.compactionAuthority = java.util.Objects.requireNonNull(authority, "compaction authority");
    }

    /** Runs the operation, returning the connector's result rows. */
    public List<TypedRow> execute(MaintenanceOperation operation, Identifier tableName,
            QuerySession context) {
        return execute(operation, SessionTableNames.resolveTableRef(tableName.parts(), context),
                context, MODE_MANUAL, Map.of());
    }

    /** Sets the clustering declaration under the table maintenance lease. */
    public List<TypedRow> setClusteringOrder(SetClusteringOrderStatement statement, QuerySession context) {
        var target = clusteringTarget(statement.tableName(), context, true);
        var mode = ClusteringMode.valueOf(statement.mode() == null ? "INTERLEAVE"
                : statement.mode().toUpperCase(Locale.ROOT));
        return withClusteringLease(target, authority -> {
            requireConfirmedClustering(target, context, authority);
            target.connector().setOrder(statement.columnNames(), mode, authority);
            return List.of(TypedRow.builder().putString("table", target.name().toString())
                    .putString("result", "CLUSTERING ORDER SET").putString("mode", mode.name()).build());
        });
    }

    /** Runs a journaled clustering rewrite and returns the confirmed snapshot. */
    public List<TypedRow> recluster(ReclusterTableStatement statement, QuerySession context) {
        var target = clusteringTarget(statement.tableName(), context, true);
        var dispatcher = reclusterDispatcher;
        if (dispatcher == null) {
            throw new IllegalStateException("RECLUSTER requires authenticated Worker staging");
        }
        return withClusteringLease(target, authority -> {
            requireConfirmedClustering(target, context, authority);
            String actor = context.userIdentity() == null ? "" : context.userIdentity().principal();
            String revision = statement.whereCondition().map(predicate ->
                    target.connector().partitionRevision(ReclusterPartitionTerms.from(predicate)))
                    .orElseGet(target.connector()::revision);
            TableMaintenanceRun run = policyService.beginRun(target.record(), MaintenanceOperation.RECLUSTER,
                    MODE_MANUAL, observeVersion(target.metadata(), target.session(), target.handle()), actor,
                    Map.of(CLUSTERING_REVISION, revision));
            OptionalLong snapshot;
            try {
                var catalog = catalogs.getCatalog(target.name().catalog()).getDescriptor();
                var stage = dispatcher.bind(catalog, target.name(),
                        target.session().getProperties().get("tenant_id"), target.session().getUser(), run.runId());
                snapshot = target.connector().rewrite(run.runId(), revision, stage, () -> {
                    authority.run();
                    var current = catalogs.getCatalog(target.name().catalog()).getDescriptor();
                    if (!catalog.identity().equals(current.identity())) {
                        throw new IllegalStateException("RECLUSTER catalog deployment changed after admission");
                    }
                });
            } catch (ClusteringPublicationException unconfirmed) {
                throw unconfirmed;
            } catch (RuntimeException failure) {
                settleFailure(run, MaintenanceRunState.FAILED, context, target.name(), failure);
                throw failure;
            }
            authority.run();
            var completed = finishClustering(target, context, run, snapshot);
            return List.of(TypedRow.builder().putString("result", "RECLUSTER SUCCEEDED")
                    .putString("table", target.name().toString()).putString("task_id", run.runId().toString())
                    .putString("snapshot_id", completed.versionAfter()).build());
        });
    }

    /** Reports the current declaration, file coverage and the latest durable rewrite state. */
    public List<TypedRow> showClusteringStatus(ShowClusteringStatusStatement statement, QuerySession context) {
        var target = clusteringTarget(statement.tableName(), context, false);
        Optional<TableMaintenanceRun> lastRun = latestClusteringRun(target);
        if (lastRun.filter(run -> run.state() == MaintenanceRunState.RUNNING).isPresent()) {
            var acquired = acquireClusteringLease(target);
            if (acquired.isPresent()) {
                var held = acquired.orElseThrow();
                try (var guard = new MaintenanceLeaseGuard(lease, held, leaseTtl)) {
                    lastRun = recoverClustering(target, context, guardedClustering(target, guard));
                } finally {
                    lease.release(held.leaseKey(), held.holderId(), held.epoch());
                }
            }
        }
        var status = target.connector().status();
        boolean restoring = lastRun.filter(run -> run.state() == MaintenanceRunState.RUNNING).isPresent();
        double ratio = status.totalFiles() == 0 ? 0d : status.clusteredFiles() * 100d / status.totalFiles();
        return List.of(TypedRow.builder().putString("table", target.name().toString())
                .putString("mode", status.mode() == null ? "NONE" : status.mode().name())
                .putString("columns", String.join(", ", status.columns()))
                .putString("clustering_ratio", String.format(Locale.ROOT, "%.2f%%", ratio))
                .putInt("total_files", status.totalFiles()).putInt("clustered_files", status.clusteredFiles())
                .putString("state", clusteringState(status, restoring).name())
                .putString("task_id", lastRun.map(run -> run.runId().toString()).orElse(""))
                .putString("task_state", lastRun.map(run -> run.state().name()).orElse(""))
                .build());
    }

    private static ClusteringState clusteringState(ClusteringMaintenance.Status status, boolean running) {
        if (running) return ClusteringState.RECLUSTERING;
        if (status.mode() == null) return ClusteringState.NONE;
        if (status.clusteredFiles() == 0) return ClusteringState.PENDING;
        return status.clusteredFiles() == status.totalFiles() ? ClusteringState.CLUSTERED : ClusteringState.STALE;
    }

    private ClusteringTarget clusteringTarget(Identifier tableName, QuerySession context, boolean mutate) {
        var ref = SessionTableNames.resolveTableRef(tableName.parts(), context);
        var control = catalogs.tableControl();
        var record = requireControlled(control, ref, MaintenanceOperation.RECLUSTER);
        if (mutate && (record.ownershipMode() != OwnershipMode.MANAGED
                || !policyService.policyFor(record).allows(MaintenanceOperation.RECLUSTER))) {
            throw new AccessDeniedException("Clustering mutation requires a MANAGED table with RECLUSTER enabled");
        }
        var session = SessionContextConverter.toConnectorSession(context, ref.catalog(), ref.schema());
        var metadata = ConnectorTableLookup.getMetadata(catalogs, ref.catalog(), session);
        var handle = ConnectorTableLookup.requireTableHandle(metadata, session, ref);
        control.requireActiveIdentity(record, metadata.getTableIdentity(session, handle), "CLUSTERING");
        var connector = metadata.clusteringMaintenance(session, handle).orElseThrow(() ->
                new PangrovaException(PangrovaErrorCode.CONNECTOR_UNSUPPORTED_OPERATION,
                        "Clustering is unavailable for " + ref));
        return new ClusteringTarget(ref, record, session, metadata, handle, connector);
    }

    private record ClusteringTarget(QualifiedTableName name, TableControlRecord record, ConnectorSession session,
            ConnectorMetadata metadata, ConnectorTableHandle handle, ClusteringMaintenance connector) {}

    @FunctionalInterface
    private interface ClusteringAction {
        List<TypedRow> execute(Runnable authority);
    }

    private List<TypedRow> withClusteringLease(ClusteringTarget target, ClusteringAction action) {
        var held = acquireClusteringLease(target).orElseThrow(() ->
                new AccessDeniedException("Table maintenance is already in progress for " + target.name()));
        try (var guard = new MaintenanceLeaseGuard(lease, held, leaseTtl)) {
            requireNoPendingWorkerCompaction(target.record());
            var authority = guardedClustering(target, guard);
            authority.run();
            return action.execute(authority);
        } finally {
            lease.release(held.leaseKey(), held.holderId(), held.epoch());
        }
    }

    private Optional<LeaseEntry> acquireClusteringLease(ClusteringTarget target) {
        if (lease == null) throw new AccessDeniedException("Clustering requires durable coordination");
        return lease.tryAcquire("table-maintenance:" + target.record().tableId(), holderId + ":" + UUID.randomUUID(),
                leaseTtl);
    }

    private Runnable guardedClustering(ClusteringTarget target, MaintenanceLeaseGuard guard) {
        return () -> {
            var fresh = ConnectorTableLookup.requireTableHandle(target.metadata(), target.session(), target.name());
            catalogs.tableControl().requireActiveIdentity(target.record(),
                    target.metadata().getTableIdentity(target.session(), fresh), "CLUSTERING");
            guard.requireHeld();
        };
    }

    private Optional<TableMaintenanceRun> latestClusteringRun(ClusteringTarget target) {
        return policyService.findLatestRun(target.record().tableId(), MaintenanceOperation.RECLUSTER);
    }

    private void requireConfirmedClustering(ClusteringTarget target, QuerySession context, Runnable authority) {
        if (recoverClustering(target, context, authority)
                .filter(run -> run.state() == MaintenanceRunState.RUNNING).isPresent()) {
            throw new IllegalStateException("A previous RECLUSTER still requires publication confirmation");
        }
    }

    private Optional<TableMaintenanceRun> recoverClustering(
            ClusteringTarget target, QuerySession context, Runnable authority) {
        var lastRun = latestClusteringRun(target);
        if (lastRun.isEmpty() || lastRun.orElseThrow().state() != MaintenanceRunState.RUNNING) return lastRun;
        authority.run();
        var run = lastRun.orElseThrow();
        var evidence = target.connector().reconcile(run.runId(),
                run.details().get(CLUSTERING_REVISION), authority);
        authority.run();
        if (evidence.aborted()) {
            String reason = "Unpublished rewrite fenced at the catalog";
            var stopped = policyService.finishRun(run, MaintenanceRunState.FAILED, "",
                    Map.of("reason", reason));
            auditTerminal(context, target.name(), stopped, reason);
            return Optional.of(stopped);
        }
        return evidence.snapshot().isPresent()
                ? Optional.of(finishClustering(target, context, run, evidence.snapshot())) : lastRun;
    }

    private TableMaintenanceRun finishClustering(
            ClusteringTarget target, QuerySession context, TableMaintenanceRun run, OptionalLong snapshot) {
        String version = snapshot.isPresent() ? Long.toString(snapshot.getAsLong()) : run.versionBefore();
        var completed = policyService.finishRun(run, MaintenanceRunState.SUCCEEDED, version,
                Map.of("published", Boolean.toString(snapshot.isPresent())));
        auditTerminal(context, target.name(), completed, null);
        return completed;
    }

    /** Read an exact durable Worker compaction receipt through the governed CALL boundary. */
    public List<TypedRow> readCompactionStatus(QualifiedTableName ref, Optional<UUID> runId, QuerySession context) {
        if (context.userIdentity() == null || context.tenantId() == null || context.tenantId().isBlank()) {
            throw new AccessDeniedException("Authenticated compaction history requires a tenant");
        }
        var descriptor = catalogs.getCatalog(ref.catalog()).getDescriptor();
        if (!descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(context.tenantId())) {
            throw new AccessDeniedException("Compaction history is not available for this catalog tenant");
        }
        var control = catalogs.tableControl();
        var record = requireControlled(control, ref, MaintenanceOperation.COMPACT);
        var session = SessionContextConverter.toConnectorSession(context, ref.catalog(), ref.schema());
        var metadata = ConnectorTableLookup.getMetadata(catalogs, ref.catalog(), session);
        var handle = WorkerCompactionStatement.lookup(metadata, session, record);
        if (handle == null) throw missingMaintenanceTarget(ref);
        var identity = metadata.compactionTargetIdentity(session, handle).orElseThrow(() ->
                new AccessDeniedException("Compaction status requires the registered table identity"));
        control.requireRetainedReadIdentity(record, identity, "COMPACTION STATUS");
        var rows = policyService.findWorkerCompactionStatus(record.tableId(), context.tenantId(), runId)
                .stream().map(status -> {
                    var run = status.run();
                    var observed = status.observation();
                    var page = observed.flatMap(WorkerCompactionStatus.Observation::latestPage);
                    var published = run.state() == MaintenanceRunState.SUCCEEDED
                            ? CompactionPublicationMetrics.fromDetails(run.details())
                            : Optional.<CompactionPublicationMetrics>empty();
                    return TypedRow.builder().putString("table", ref.toString())
                            .putString("task_id", run.runId().toString()).putString("state", run.state().name())
                            .putString("operation", run.operation().name()).putString("mode", run.mode())
                            .putString("source_version", run.versionBefore())
                            .putString("published_version", run.versionAfter().isEmpty() ? null : run.versionAfter())
                            .putRaw("files_compacted", published.map(CompactionPublicationMetrics::inputFilesReplaced)
                                    .orElse(null))
                            .putRaw("files_produced", published.map(CompactionPublicationMetrics::outputFilesPublished)
                                    .orElse(null))
                            .putString("started_at", run.startedAt().toString())
                            .putString("finished_at", run.finishedAt() == null ? null : run.finishedAt().toString())
                            .putString("execution_state", observed.map(o -> o.executionState().name()).orElse(null))
                            .putRaw("original_lease_live",
                                    observed.flatMap(WorkerCompactionStatus.Observation::originalLeaseLive)
                                            .orElse(null))
                            .putRaw("latest_page", page.map(WorkerCompactionStatus.Page::ordinal).orElse(null))
                            .putRaw("page_groups", page.map(WorkerCompactionStatus.Page::groups).orElse(null))
                            .putRaw("page_issued_groups", page.map(WorkerCompactionStatus.Page::issued).orElse(null))
                            .putRaw("page_drained_groups", page.map(WorkerCompactionStatus.Page::drained).orElse(null))
                            .putRaw("page_settled_groups", page.map(WorkerCompactionStatus.Page::settled).orElse(null))
                            .putRaw("page_settled", page.map(WorkerCompactionStatus.Page::pageSettled).orElse(null))
                            .putString("recovery_disposition", status.recoveryDisposition().orElse(null))
                            .build();
                }).toList();
        control.requireReadOwner(record, "COMPACTION STATUS");
        return rows;
    }

    /** CALL uses the same ownership, policy, lease and identity boundary as maintenance SQL. */
    public List<TypedRow> executeProcedure(String procedure, QualifiedTableName ref,
            Map<String, String> arguments, QuerySession context) {
        MaintenanceOperation operation = MaintenanceOperation.parse(procedure)
                .orElseThrow(() -> new AccessDeniedException("Procedure " + procedure
                        + " has no table-control maintenance policy; execution is not authorized"));
        if (operation == MaintenanceOperation.RECLUSTER) {
            throw new AccessDeniedException("Use RECLUSTER TABLE for governed clustering");
        }
        return execute(operation, ref, context, MODE_MANUAL, arguments);
    }

    /**
     * Runs a leader-owned maintenance operation without a client statement.
     *
     * <p>The run uses a synthetic system session but the same ownership, policy,
     * lease, and version-stability checks as a manual statement. Its history is
     * recorded as {@code AUTOMATIC}.</p>
     */
    public List<TypedRow> executeAutomatic(MaintenanceOperation operation,
            QualifiedTableName ref) {
        return executeAutomatic(operation, ref, () -> { });
    }

    /** Scheduled producer retains its actual deadline/stop check through every new physical action. */
    public List<TypedRow> executeAutomatic(MaintenanceOperation operation, QualifiedTableName ref,
            Runnable requireActive) {
        return execute(operation, ref, systemContext(ref), MODE_AUTOMATIC, Map.of(), requireActive, Optional.empty());
    }

    /** A per-call minimum age can only increase the protection provided by table policy. */
    public List<TypedRow> executeAutomaticRetention(MaintenanceOperation operation, QualifiedTableName ref,
            Duration minimumAge, Runnable requireActive) {
        if (minimumAge.isNegative() || (!operation.isOrphanCleanup()
                && operation != MaintenanceOperation.EXPIRE_SNAPSHOTS)) {
            throw new IllegalArgumentException("Expected a nonnegative retention age and a cleanup operation");
        }
        return execute(operation, ref, systemContext(ref), MODE_AUTOMATIC, Map.of(), requireActive,
                Optional.of(minimumAge));
    }

    /** A registration may restrict maintenance scope, but can never grant its tenant to a system actor. */
    public static boolean inAutomaticScope(TableControlRecord record) {
        return record.observationTenant() == null || SYSTEM_TENANT.equals(record.observationTenant());
    }

    /**
     * Discovers presently executable automatic operations without admitting a run.
     * The current connector declaration, maintenance policy and installed Worker
     * qualification are independent evidence; none implies the other.
     */
    public Set<MaintenanceOperation> automaticOperations(QualifiedTableName ref,
            Set<MaintenanceOperation> candidates) {
        var control = catalogs.tableControl();
        if (candidates.isEmpty() || !control.enabled()) return Set.of();
        var record = control.find(ref.catalog(), ref.schema(), ref.table())
                .filter(value -> value.state() == TableControlState.ACTIVE
                        && value.ownershipMode() != OwnershipMode.OBSERVED);
        if (record.isEmpty() || !inAutomaticScope(record.orElseThrow())) return Set.of();
        var table = record.orElseThrow();
        var policy = policyService.policyFor(table);
        var session = SessionContextConverter.toConnectorSession(systemContext(ref), ref.catalog(), ref.schema());
        var metadata = ConnectorTableLookup.getMetadata(catalogs, ref.catalog(), session);
        var supported = EnumSet.noneOf(MaintenanceOperation.class);
        for (var operation : candidates) {
            if (!policy.allows(operation)) continue;
            var handle = operation.isCompaction()
                    ? WorkerCompactionStatement.lookup(metadata, session, table)
                    : metadata.getTableHandle(session, new SchemaTableName(ref.schema(), ref.table()));
            if (handle == null) continue;
            var source = new WorkerCompactionStatement.Source(ref, table, metadata, session, handle);
            if (allowsAutomatic(control, source, metadata.getTableCapabilities(session, handle), operation)) {
                supported.add(operation);
            }
        }
        return Set.copyOf(supported);
    }

    private boolean allowsAutomatic(TableControlService control, WorkerCompactionStatement.Source source,
            TableCapabilities capabilities, MaintenanceOperation operation) {
        boolean declared = capabilities.allowsMaintenanceOperation(operation.name());
        if (!operation.isCompaction()) return declared;
        if (locallyDeclaredCompaction(source, capabilities, operation)) return true;
        var host = workerCompaction;
        if (host == null) return false;
        // A Worker-only compaction may be scheduled only by its actual qualified
        // deployment. Never infer it from a local connector capability or policy.
        var descriptor = catalogs.getCatalog(source.name().catalog()).getDescriptor();
        String tenant = source.session().getProperties().getOrDefault("tenant_id", "");
        if (!descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant)) return false;
        return WorkerCompactionStatement.bind(catalogs, control, source, operation, MODE_AUTOMATIC)
                .filter(host::qualifiesForScheduling).isPresent();
    }

    private static boolean locallyDeclaredCompaction(WorkerCompactionStatement.Source source,
            TableCapabilities capabilities, MaintenanceOperation operation) {
        return capabilities.allowsMaintenanceOperation(operation.name())
                && !source.metadata().requiresQualifiedWorkerCompaction(source.session(), source.handle());
    }

    private List<TypedRow> execute(MaintenanceOperation operation, QualifiedTableName ref,
            QuerySession context, String mode, Map<String, String> arguments) {
        return execute(operation, ref, context, mode, arguments, () -> { }, Optional.empty());
    }

    private List<TypedRow> execute(MaintenanceOperation operation, QualifiedTableName ref,
            QuerySession context, String mode, Map<String, String> arguments, Runnable requireActive,
            Optional<Duration> minimumAge) {
        requireActive.run();
        TableControlService control = catalogs.tableControl();
        TableControlRecord record = requireControlled(control, ref, operation);
        if (MODE_AUTOMATIC.equals(mode) && !inAutomaticScope(record)) return List.of();
        TableMaintenancePolicy policy = policyService.policyFor(record);
        if (!policy.allows(operation)) {
            throw new AccessDeniedException(operation + " is not enabled for "
                    + record.qualifiedName() + " (" + record.ownershipMode()
                    + "); enabled operations: " + policy.enabledOperations());
        }
        ConnectorSession session = SessionContextConverter.toConnectorSession(
                context, ref.catalog(), ref.schema());
        var owner = blobExpiration;
        if (owner != null && operation == MaintenanceOperation.EXPIRE_SNAPSHOTS && record.isUsable()
                && "LANCE".equals(record.format())) {
            return owner.withOriginal(record, session, metadata -> executeSelected(operation, ref, context, mode,
                    arguments, requireActive, minimumAge, control, record, policy, session, metadata));
        }
        return executeSelected(operation, ref, context, mode, arguments, requireActive, minimumAge, control, record,
                policy, session, ConnectorTableLookup.getMetadata(catalogs, ref.catalog(), session));
    }

    private List<TypedRow> executeSelected(MaintenanceOperation operation, QualifiedTableName ref, QuerySession context,
            String mode, Map<String, String> arguments, Runnable requireActive, Optional<Duration> minimumAge,
            TableControlService control, TableControlRecord record, TableMaintenancePolicy policy,
            ConnectorSession session, ConnectorMetadata metadata) {
        boolean automatic = MODE_AUTOMATIC.equals(mode);
        // A write notification carries only a name. It cannot grant the system principal
        // the writer's tenant or guarantee that the table still exists at dispatch time.
        ConnectorTableHandle handle = operation.isCompaction()
                ? WorkerCompactionStatement.lookup(metadata, session, record)
                : ConnectorTableLookup.resolveTableHandle(metadata, session, ref, automatic);
        if (handle == null) {
            if (!automatic) throw missingMaintenanceTarget(ref);
            LOG.info("event=automatic_maintenance_target_absent table={} operation={}", ref, operation);
            return List.of();
        }
        var automaticSource = new WorkerCompactionStatement.Source(ref, record, metadata, session, handle);
        var automaticCapabilities = automatic ? metadata.getTableCapabilities(session, handle)
                : TableCapabilities.UNSUPPORTED;
        if (automatic && !allowsAutomatic(control, automaticSource, automaticCapabilities, operation)) {
            // Only a capability decision before any lease/run/connector execution is a skip.
            // Failures after issuance keep their original durable outcome and always propagate.
            return List.of();
        }
        Instant admittedAt = clock.instant();
        var connectorArguments = connectorArguments(
                ref, metadata, session, handle, operation, policy, arguments, minimumAge, admittedAt);
        String actor = context.userIdentity() == null ? "" : context.userIdentity().principal();
        var host = workerCompaction;
        requireActive.run();
        if (operation.isCompaction() && host != null) {
            var distributed = executeWorkerCompaction(host, operation, mode, context, ref, record,
                    policy, metadata, session, handle, control, requireActive);
            if (distributed.isPresent()) return distributed.orElseThrow();
        }
        if (automatic && operation.isCompaction()
                && !locallyDeclaredCompaction(automaticSource, automaticCapabilities, operation)) {
            // A qualified Worker may become unavailable since discovery. If it
            // declined before admission, a missing local declaration is still
            // not permission to switch to a connector procedure.
            requireNoPendingWorkerCompaction(record);
            return List.of();
        }
        if (operation.isCompaction() && metadata.requiresQualifiedWorkerCompaction(session, handle)) {
            // This table has no local rewrite path. An unqualified deployment is not a
            // local maintenance attempt, and an old pending run must retain its recovery.
            requireNoPendingWorkerCompaction(record);
            throw new PangrovaException(PangrovaErrorCode.PARSER_UNSUPPORTED_FEATURE,
                    operation + " requires a qualified independent Worker deployment for " + ref);
        }

        requireActive.run();
        String leaseKey = "table-maintenance:" + record.tableId();
        if (lease == null) {
            throw new AccessDeniedException(operation + " requires a distributed lease; "
                    + "coordination is not configured, so two coordinators could run it at once");
        }
        // The lease SPI is reentrant for a holder. Each attempt must have its own
        // holder, otherwise two requests on one coordinator both acquire it.
        UUID attemptId = UUID.randomUUID();
        String attemptHolder = holderId + ":" + attemptId;
        Optional<LeaseEntry> acquired = lease.tryAcquire(leaseKey, attemptHolder, leaseTtl);
        if (acquired.isEmpty()) {
            TableMaintenanceRun skipped = policyService.beginRun(
                    record, operation, mode, "", actor);
            String reason = "maintenance lease held by another coordinator";
            TableMaintenanceRun finished = policyService.finishRun(
                    skipped, MaintenanceRunState.SKIPPED, "", Map.of("reason", reason));
            auditTerminal(context, ref, finished, reason);
            throw new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                    "Maintenance already in progress for " + record.qualifiedName());
        }

        TableMaintenanceRun run = null;
        TableMaintenanceRun durable = null;
        Throwable primaryFailure = null;
        LeaseEntry held = acquired.orElseThrow();
        try (var ownership = new MaintenanceLeaseGuard(lease, held, leaseTtl)) {
            // A prior distributed run may have unresolved physical ownership even after
            // its table lease expired. Do not start another operation or local fallback.
            requireNoPendingWorkerCompaction(record);
            String versionBefore = observeVersion(metadata, session, handle);
            var admission = operation.isCompaction() ? ConnectorMaintenanceRun.admission(
                    session.getProperties().getOrDefault("tenant_id", ""), held.holderId(), held.epoch())
                    : Map.<String, String>of();
            if (operation == MaintenanceOperation.EXPIRE_SNAPSHOTS && "LANCE".equals(record.format())) {
                var details = new LinkedHashMap<>(ConnectorMaintenanceRun.admission(
                        session.getProperties().getOrDefault("tenant_id", ""), held.holderId(), held.epoch()));
                connectorArguments.values().forEach((name, value) -> details.put("retention_" + name, value));
                // Stable table control UUID and connector physical UUID are different identities.
                if (blobExpiration != null && record.isUsable()) {
                    details.put("retention_catalog", record.catalog());
                    details.put("retention_catalog_incarnation", record.catalogIncarnationId());
                    details.put("retention_catalog_revision", String.valueOf(record.catalogRevision()));
                    details.put("retention_physical", record.formatTableUuid());
                    details.put("retention_location", record.formatLocation());
                }
                admission = Map.copyOf(details);
            }
            // Meta verifies the durable Lance expiration attempt against this exact table lease.
            // Allocating another run UUID here would reject the original before any provider access.
            run = operation == MaintenanceOperation.EXPIRE_SNAPSHOTS && "LANCE".equals(record.format())
                    ? policyService.admitRun(attemptId, record, operation, mode, versionBefore, actor, admission)
                    : policyService.beginRun(record, operation, mode, versionBefore, actor, admission);
            List<TypedRow> rows;
            String versionAfter;
            boolean executionStarted = false;
            try {
                requireStableVersion(record, policy, metadata, session, ref, versionBefore);
                var admittedIdentity = metadata.getTableIdentity(session, handle);
                control.requireActiveIdentity(record, admittedIdentity, operation.name());
                ownership.requireHeld();

                requireActive.run();
                executionStarted = true;
                var selectedRun = new ConnectorMaintenanceRun(record.tableId(), run.runId(), held.holderId(),
                        held.epoch(), versionBefore);
                Runnable requireAuthority = () -> {
                    requireActive.run();
                    if (operation == MaintenanceOperation.EXPIRE_SNAPSHOTS || operation.isOrphanCleanup()) {
                        control.requireActiveIdentity(record, admittedIdentity, operation.name());
                        requireRetentionPolicy(operation, policy, policyService.policyFor(record));
                    }
                    ownership.requireHeld();
                };
                if (operation == MaintenanceOperation.EXPIRE_SNAPSHOTS) {
                    var fence = new ScheduledFence(GcDomain.SNAPSHOT, held.epoch(), epoch -> {
                        requireAuthority.run();
                        return epoch == selectedRun.epoch();
                    });
                    rows = fence.runSnapshotExpiration(selectedRun.runId(),
                            connectorArguments.snapshotCutoff(),
                            gc -> metadata.executeRetention(session, "expire_snapshots", connectorArguments.values(),
                                    selectedRun, gc.requireCurrent()));
                    if (rows == null) rows = List.of();
                } else {
                    rows = executeConnector(metadata, session, operation, connectorArguments.values(), selectedRun,
                            handle, admittedIdentity.orElseThrow(), requireAuthority);
                }
                if (operation.isCompaction()) {
                    durable = policyService.confirmedTerminal(run).orElse(null);
                }
                if (durable != null && durable.state() != MaintenanceRunState.SUCCEEDED) {
                    throw new IllegalStateException("Compaction output conflicts with its durable terminal receipt");
                }
                // A retained format may commit the exact catalog pointer and run together.
                // Its terminal version is authoritative, not a mutable later observation.
                versionAfter = durable == null ? observeVersionFresh(metadata, session, ref) : durable.versionAfter();
                control.requireActiveIdentity(record, metadata.getTableIdentity(session, handle),
                        operation.name());
                ownership.requireHeld();
            } catch (RuntimeException failure) {
                if (operation.isCompaction() && executionStarted) {
                    // An uncertain format publication is not evidence for an opposite terminal write.
                    if (durable == null) {
                        try {
                            durable = policyService.confirmedTerminal(run).orElse(null);
                        } catch (RuntimeException confirmationFailure) {
                            if (confirmationFailure != failure) failure.addSuppressed(confirmationFailure);
                            throw failure;
                        }
                    }
                    if (durable != null) throw failure;
                }
                boolean rejected = !executionStarted && failure instanceof AccessDeniedException;
                settleFailure(run, rejected ? MaintenanceRunState.SKIPPED : MaintenanceRunState.FAILED,
                        context, ref, failure);
                throw failure;
            }

            // The physical procedure and its authority checks have returned.
            // A terminal persistence exception may be an unknown acknowledgement.
            // No exception from here on is evidence for an opposite terminal write.
            if (durable == null) {
                durable = policyService.finishRun(run, MaintenanceRunState.SUCCEEDED, versionAfter,
                        Map.of("rows", String.valueOf(rows.size())));
            }
            auditTerminal(context, ref, durable, null);
            try {
                refreshControlVersion(control, record, versionAfter);
            } catch (RuntimeException observationFailure) {
                throw new MaintenancePostSettlementException(durable, "table version observation", observationFailure);
            }
            LOG.info("event=table_maintenance_succeeded table={} tableId={} operation={} "
                            + "versionBefore={} versionAfter={}",
                    record.qualifiedName(), record.tableId(), operation,
                    versionBefore, versionAfter);
            return rows;
        } catch (RuntimeException failure) {
            RuntimeException reported = failure;
            if (durable != null && !(failure instanceof MaintenancePostSettlementException)) {
                reported = new MaintenancePostSettlementException(durable, "post-terminal cleanup", failure);
            }
            primaryFailure = reported;
            LOG.warn("event=table_maintenance_request_failed table={} tableId={} operation={} runId={} "
                            + "confirmedTerminal={} error={}", record.qualifiedName(), record.tableId(), operation,
                    run == null ? null : run.runId(), durable == null ? null : durable.state(), reported.getMessage());
            throw reported;
        } catch (Error failure) {
            primaryFailure = failure;
            throw failure;
        } finally {
            releaseMaintenanceLease(held, primaryFailure, durable);
        }
    }

    private Optional<List<TypedRow>> executeWorkerCompaction(WorkerCompactionExecution host,
            MaintenanceOperation operation, String mode, QuerySession context, QualifiedTableName ref,
            TableControlRecord record, TableMaintenancePolicy policy, ConnectorMetadata metadata,
            ConnectorSession session, ConnectorTableHandle handle, TableControlService control,
            Runnable requireActive) {
        var source = new WorkerCompactionStatement.Source(ref, record, metadata, session, handle);
        var target = WorkerCompactionStatement.bind(catalogs, control, source, operation, mode, requireActive);
        if (target.isEmpty()) {
            requireNoPendingWorkerCompaction(record);
            return Optional.empty();
        }
        var selected = target.orElseThrow();
        requireStableVersion(record, policy, metadata, session, ref, selected.version());
        boolean needsObservation = record.ownershipMode() == OwnershipMode.MANAGED
                && !selected.version().equals(record.versionToken()) && host.qualifiesForScheduling(selected);
        var admitted = needsObservation ? observeWorkerSource(control, source, selected, requireActive) : selected;
        var result = host.execute(admitted);
        if (needsObservation && result.isEmpty()) {
            throw new IllegalStateException("Worker compaction qualification changed after source observation");
        }
        return result.map(outcome -> {
            var run = outcome.run();
            auditTerminal(context, ref, run, null);
            try {
                refreshControlVersion(control, admitted.table(), run.versionAfter());
            } catch (RuntimeException failure) {
                throw new MaintenancePostSettlementException(run, "table version observation", failure);
            }
            return WorkerCompactionStatement.rows(outcome);
        });
    }

    // The physical stage reservation checks the registry version against its original plan.
    // A recent write may precede the periodic observer. Record that exact version before the
    // first issuance and capture the resulting revision for every later authority check.
    WorkerCompactionRunHost.Target observeWorkerSource(TableControlService control,
            WorkerCompactionStatement.Source source, WorkerCompactionRunHost.Target selected, Runnable requireActive) {
        var record = source.record();
        requireNoPendingWorkerCompaction(record);
        selected.requireAuthority().run();
        var token = new TableVersionToken(record.format(), selected.version());
        var outcome = control.observations().observeVersion(record, Optional.of(selected.physical()),
                Optional.of(token), SOURCE, clock.instant());
        if (outcome != org.pangrova.table.api.enums.ObservationOutcome.VERSION_CHANGED) {
            throw new IllegalStateException("Worker compaction source observation lost its original revision");
        }
        var current = control.findById(record.tableId()).orElseThrow();
        if (current.metadataRevision() != Math.incrementExact(record.metadataRevision())
                || !selected.version().equals(current.versionToken())) {
            throw new IllegalStateException("Worker compaction source changed during observation");
        }
        var fresh = WorkerCompactionStatement.lookup(source.metadata(), source.session(), current);
        if (fresh == null) throw missingMaintenanceTarget(source.name());
        var rebound = WorkerCompactionStatement.bind(catalogs, control,
                new WorkerCompactionStatement.Source(source.name(), current, source.metadata(),
                        source.session(), fresh),
                selected.operation(), selected.mode(), requireActive).orElseThrow();
        if (!selected.version().equals(rebound.version()) || !selected.physical().equals(rebound.physical())) {
            throw new IllegalStateException("Worker compaction physical source changed during observation");
        }
        return rebound;
    }

    private void requireNoPendingWorkerCompaction(TableControlRecord record) {
        policyService.findPendingWorkerCompaction(record.tableId()).ifPresent(pending -> {
            throw new IllegalStateException("Worker compaction requires original run recovery: " + pending.runId());
        });
    }

    private void settleFailure(TableMaintenanceRun run, MaintenanceRunState state,
            QuerySession context, QualifiedTableName ref, RuntimeException primary) {
        try {
            TableMaintenanceRun finished = policyService.finishRun(run, state, "",
                    Map.of("error", primary.getClass().getSimpleName(),
                            "reason", String.valueOf(primary.getMessage())));
            auditTerminal(context, ref, finished, primary.getMessage());
        } catch (RuntimeException settlementFailure) {
            if (settlementFailure != primary) {
                primary.addSuppressed(settlementFailure);
            }
            LOG.warn("event=maintenance_failure_settlement_unconfirmed runId={} error={}",
                    run.runId(), settlementFailure.getMessage(), settlementFailure);
        }
    }

    private void releaseMaintenanceLease(LeaseEntry held, Throwable primary,
            TableMaintenanceRun durable) {
        try {
            if (!lease.release(held.leaseKey(), held.holderId(), held.epoch())) {
                LOG.warn("event=maintenance_lease_release_not_confirmed leaseKey={} epoch={}",
                        held.leaseKey(), held.epoch());
            }
        } catch (RuntimeException releaseFailure) {
            if (primary != null) {
                if (primary != releaseFailure) {
                    primary.addSuppressed(releaseFailure);
                }
                return;
            }
            if (durable != null) {
                throw new MaintenancePostSettlementException(durable, "lease release", releaseFailure);
            }
            throw releaseFailure;
        }
    }

    private static PangrovaException missingMaintenanceTarget(QualifiedTableName ref) {
        return new PangrovaException(PangrovaErrorCode.METADATA_TABLE_NOT_FOUND, "Table not found: " + ref);
    }

    private TableControlRecord requireControlled(TableControlService control,
            QualifiedTableName ref, MaintenanceOperation operation) {
        if (!control.enabled()) {
            throw new AccessDeniedException(operation + " requires the table control plane: "
                    + "without ownership records no table can be proven safe to maintain");
        }
        TableControlRecord record = control.find(ref.catalog(), ref.schema(), ref.table())
                .orElseThrow(() -> new AccessDeniedException(operation + " rejected: "
                        + ref + " is OBSERVED; run ALTER TABLE ... ADOPT before maintenance"));
        if (record.state() != TableControlState.ACTIVE) {
            throw new AccessDeniedException(operation + " rejected: the control record for "
                    + ref + " is " + record.state() + "; maintenance requires ACTIVE");
        }
        if (record.ownershipMode() == OwnershipMode.OBSERVED) {
            throw new AccessDeniedException(operation + " rejected: " + ref + " is OBSERVED");
        }
        return record;
    }

    /**
     * Detects an external writer between planning and execution. The version is
     * read from a fresh handle so a cached handle cannot mask a newer snapshot.
     * LINKED tables fail closed when the connector cannot prove stability.
     */
    private void requireStableVersion(TableControlRecord record, TableMaintenancePolicy policy,
            ConnectorMetadata metadata, ConnectorSession session, QualifiedTableName ref,
            String versionBefore) {
        if (!policy.requireStableExternalVersion()) {
            return;
        }
        if (versionBefore.isEmpty()) {
            throw new AccessDeniedException("Maintenance rejected: " + record.qualifiedName()
                    + " is LINKED but the connector cannot report a version token; "
                    + "active external writers cannot be detected");
        }
        String current = observeVersionFresh(metadata, session, ref);
        if (!versionBefore.equals(current)) {
            throw new AccessDeniedException("Maintenance abandoned: the version of "
                    + record.qualifiedName() + " changed between observations ("
                    + versionBefore + " -> " + current + "); an external writer is active");
        }
    }

    private static void requireRetentionPolicy(MaintenanceOperation operation, TableMaintenancePolicy admitted,
            TableMaintenancePolicy current) {
        // Default policies are materialized on every lookup. Compare the grant, not its lookup time.
        boolean changed = operation.isOrphanCleanup()
                ? !admitted.orphanFileAge().equals(current.orphanFileAge())
                : admitted.retainLast() != current.retainLast()
                    || !admitted.snapshotRetention().equals(current.snapshotRetention());
        if (!current.allows(operation) || !current.tableId().equals(admitted.tableId()) || changed
                || current.requireStableExternalVersion() != admitted.requireStableExternalVersion()) {
            throw new AccessDeniedException(operation + " rejected: retention policy changed after admission");
        }
    }

    private static Instant cutoff(Instant admittedAt, Duration policy, Optional<Duration> minimumAge) {
        return admittedAt.minus(minimumAge.filter(age -> age.compareTo(policy) > 0).orElse(policy));
    }

    private record ConnectorArguments(Map<String, String> values, Instant snapshotCutoff) {}

    private ConnectorArguments connectorArguments(QualifiedTableName ref,
            ConnectorMetadata metadata, ConnectorSession session, ConnectorTableHandle handle,
            MaintenanceOperation operation, TableMaintenancePolicy policy, Map<String, String> requested,
            Optional<Duration> minimumAge, Instant admittedAt) {
        Map<String, String> args = new LinkedHashMap<>();
        args.put("arg0", ref.schema() + "." + ref.table());
        Instant snapshotCutoff = cutoff(admittedAt, policy.snapshotRetention(), minimumAge);
        List<RetentionBound> bounds = List.of();
        Optional<SnapshotExpirationArgumentPolicy.CountWindow> countWindow = Optional.empty();
        int maximumArguments = 1;
        if (operation.isOrphanCleanup()) {
            bounds = List.of(RetentionBound.MAXIMUM_EXPIRATION_CUTOFF);
            Instant cutoff = cutoff(admittedAt, policy.orphanFileAge(), minimumAge);
            args.put("arg1", String.valueOf(cutoff.toEpochMilli()));
            args.put("arg2", "false");
            maximumArguments = 3;
        } else if (operation == MaintenanceOperation.EXPIRE_SNAPSHOTS) {
            var argumentPolicy = metadata.snapshotExpirationArgumentPolicy(session, handle)
                    .orElseThrow(() -> new PangrovaException(PangrovaErrorCode.PARSER_UNSUPPORTED_FEATURE,
                            "expire_snapshots is not supported for " + ref));
            bounds = argumentPolicy.retentionArguments();
            if (minimumAge.filter(age -> !age.isZero()).isPresent()
                    && !bounds.contains(RetentionBound.MAXIMUM_EXPIRATION_CUTOFF)) {
                throw new PangrovaException(PangrovaErrorCode.PARSER_UNSUPPORTED_FEATURE,
                        "The connector cannot enforce the requested snapshot retention age");
            }
            countWindow = argumentPolicy.countWindow();
            for (int i = 0; i < bounds.size(); i++) {
                String policyLimit = switch (bounds.get(i)) {
                    case MINIMUM_RETAIN_COUNT -> String.valueOf(policy.retainLast());
                    case MAXIMUM_EXPIRATION_CUTOFF ->
                        String.valueOf(snapshotCutoff.toEpochMilli());
                };
                args.put("arg" + (i + 1), policyLimit);
            }
            maximumArguments = bounds.size() + 2;
            args.put("arg" + (maximumArguments - 1), "false");
        }
        for (String key : requested.keySet()) {
            if (!args.containsKey(key)) {
                throw new IllegalArgumentException(operation + " accepts at most " + maximumArguments + " arguments");
            }
        }
        for (int index = 1; index < maximumArguments; index++) {
            String key = "arg" + index;
            if (!requested.containsKey(key)) {
                continue;
            }
            String value = requested.get(key);
            if (index == maximumArguments - 1) {
                if (!"true".equalsIgnoreCase(value) && !"false".equalsIgnoreCase(value)) {
                    throw new IllegalArgumentException("dry_run must be true or false");
                }
            } else if (!bounds.get(index - 1).permits(Long.parseLong(value), Long.parseLong(args.get(key)))) {
                throw new AccessDeniedException(operation + " argument " + index
                        + " violates the table maintenance retention policy");
            }
            args.put(key, value);
        }
        countWindow.ifPresent(window -> {
            if (Long.parseLong(args.get("arg" + window.maximumPosition()))
                    < Long.parseLong(args.get("arg" + window.minimumPosition()))) {
                throw new IllegalArgumentException("retain_max must be at least retain_min");
            }
        });
        // Use the exact bound accepted from the caller, including a stricter cutoff.
        int position = bounds.indexOf(RetentionBound.MAXIMUM_EXPIRATION_CUTOFF);
        if (position >= 0) {
            snapshotCutoff = Instant.ofEpochMilli(Long.parseLong(args.get("arg" + (position + 1))));
        }
        return new ConnectorArguments(Map.copyOf(args), snapshotCutoff);
    }

    private List<TypedRow> executeConnector(ConnectorMetadata metadata, ConnectorSession session,
            MaintenanceOperation operation, Map<String, String> args, ConnectorMaintenanceRun run,
            ConnectorTableHandle handle, TableIdentity admittedIdentity, Runnable requireAuthority) {
        requireAuthority.run();
        List<TypedRow> rows;
        if (operation.isCompaction()) {
            var authority = this.compactionAuthority;
            var connector = authority == null ? Optional.<CompactionMaintenance>empty()
                    : CompactionMaintenanceProvider.resolve(metadata, session, handle, run);
            if (connector.isPresent()) {
                rows = executeDistributedCompaction(connector.orElseThrow(), authority, run,
                        admittedIdentity, requireAuthority);
            } else {
                // The established guarded connector operation remains the only installed
                // path. A partial distributed qualification is not a fallback after dispatch.
                rows = metadata.executeCompaction(session, args, run);
            }
        } else if (operation.isOrphanCleanup()) {
            rows = metadata.executeRetention(session, "remove_orphan_files", args, run, requireAuthority);
        } else if (operation == MaintenanceOperation.REWRITE_MANIFESTS) {
            rows = metadata.executeProcedure(session, "rewrite_manifests", args);
        } else {
            throw new PangrovaException(PangrovaErrorCode.PARSER_UNSUPPORTED_FEATURE,
                    operation + " is authorized but has no executor yet; refusing to report "
                            + "success without running it");
        }
        return rows == null ? List.of() : rows;
    }

    private List<TypedRow> executeDistributedCompaction(CompactionMaintenance connector,
            CompactionPageAuthority authority, ConnectorMaintenanceRun run,
            TableIdentity admittedIdentity, Runnable requireLease) {
        var budget = new CompactionPlan.Budget(
                64, 8 * 1024 * 1024, 1024, Long.MAX_VALUE, Long.MAX_VALUE, 1024, Long.MAX_VALUE);
        var plan = connector.plan(run, admittedIdentity, budget, requireLease);
        CompactionPageExecution.StageExecutor localStage = (issued, requireActive) -> {
            var receipts = new ArrayList<CompactionStage.Receipt>();
            for (var attempt : issued.attempts()) {
                receipts.add(connector.stage(attempt, requireActive));
            }
            return receipts;
        };
        var execution = new CompactionPageExecution(connector, authority, localStage);

        // Seal the exact sequence of durable outcomes returned by advance, not an inventory
        // retained in coordinator heap. Publication replays and verifies that whole sequence.
        var settlements = new CompactionSettlementReplay(plan);
        var statistics = execution.advancePlan(plan, requireLease, settlements::append);

        // The connector still owns atomic publication and its transaction-size constraints.
        requireLease.run();
        var publication = connector.publish(plan, settlements.seal(authority).open(requireLease), requireLease);
        return List.of(TypedRow.builder()
                .putString("result", "COMPACT")
                .putRaw("pages", statistics.map(CompactionWorkStatistics::pages).orElse(null))
                .putRaw("groups", statistics.map(CompactionWorkStatistics::groups).orElse(null))
                .putRaw("input_files", statistics.map(CompactionWorkStatistics::estimatedInputFiles).orElse(null))
                .putRaw("input_bytes", statistics.map(CompactionWorkStatistics::estimatedInputBytes).orElse(null))
                .putRaw("output_files", statistics.map(CompactionWorkStatistics::stagedOutputFiles).orElse(null))
                .putRaw("output_bytes", statistics.map(CompactionWorkStatistics::stagedOutputBytes).orElse(null))
                .putLong("published_input_files", publication.inputFilesReplaced())
                .putLong("published_output_files", publication.outputFilesPublished())
                .putString("already_published", Boolean.toString(publication.alreadyPublished()))
                .build());
    }

    private QuerySession systemContext(QualifiedTableName ref) {
        return new QuerySession(
                "maintenance-" + UUID.randomUUID(),
                Map.of("catalog", ref.catalog(), "schema", ref.schema()),
                new UserIdentity(SYSTEM_ACTOR, Set.of(), Map.of(), clock.instant()),
                SYSTEM_TENANT, java.util.Optional.empty(), traceContexts.capture(),
                new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                java.util.Map.of(), false, java.util.OptionalLong.empty(),
                java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
    }

    private void auditTerminal(QuerySession context, QualifiedTableName ref,
            TableMaintenanceRun run, String error) {
        var sink = audit;
        if (sink != null) {
            try {
                sink.maintenance(context, ref, run, error);
            } catch (RuntimeException observerFailure) {
                // The audit emitter is an independent, best-effort observer.
                // Delivery failure is visible but cannot change the terminal run.
                LOG.warn("event=maintenance_audit_observer_failed runId={} state={}",
                        run.runId(), run.state(), observerFailure);
            }
        }
    }

    private void refreshControlVersion(TableControlService control, TableControlRecord record,
            String versionAfter) {
        if (versionAfter.isEmpty()) {
            return;
        }
        TableVersionToken token = new TableVersionToken(record.format(), versionAfter);
        control.observations().observeVersion(record, Optional.<TableIdentity>empty(), Optional.of(token),
                SOURCE, clock.instant());
    }

    private static String observeVersion(ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle handle) {
        Optional<TableVersionToken> version = metadata.observeVersion(session, handle);
        return version.map(TableVersionToken::token).orElse("");
    }

    private static String observeVersionFresh(ConnectorMetadata metadata,
            ConnectorSession session, QualifiedTableName ref) {
        ConnectorTableHandle fresh = metadata.getTableHandle(
                session, new SchemaTableName(ref.schema(), ref.table()));
        if (fresh == null) {
            return "";
        }
        return observeVersion(metadata, session, fresh);
    }
}
