package org.pangrova.coordinator.maintenance;

import org.pangrova.observability.api.tracing.ExecutionTraceContextFactory;

import org.pangrova.query.api.session.QuerySession;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.coordinator.query.statement.ControlledTableMaintenance;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.maintenance.TableControlMaintenanceService;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.maintenance.TableMaintenancePolicy;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.value.ColumnValue;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.table.api.maintenance.CompactionResult;
import org.pangrova.table.maintenance.MaintenanceConfig;
import org.pangrova.table.api.maintenance.MaintenanceStatus;
import org.pangrova.table.api.enums.MaintenanceOutcome;
import org.pangrova.table.api.enums.ScheduledMaintenanceOutcome;
import org.pangrova.table.api.maintenance.OrphanCleanupResult;
import org.pangrova.table.api.maintenance.SnapshotExpirationResult;
import org.pangrova.table.api.maintenance.TableMaintenance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Connector-backed maintenance SPI for truly owned tables.
 *
 * <p>The scheduler may only visit records that exist in the control registry.
 * OBSERVED tables are invisible here, LINKED tables run only operations their
 * policy enables, and every operation goes through
 * {@link ControlledTableMaintenance} so it gets the lease, identity fence,
 * version-stability check, and durable run history. A table whose catalog record
 * is quarantined, stale, or missing is skipped instead of being maintained.</p>
 */
public final class CoordinatorTableMaintenance implements TableMaintenance {
    private final ExecutionTraceContextFactory traceContexts;

    private static final Logger LOG =
            LoggerFactory.getLogger(CoordinatorTableMaintenance.class);
    private static final String SYSTEM_ACTOR = "system:maintenance";
    private static final int RUN_HISTORY_LIMIT = 100;

    private final CatalogRegistry catalogs;
    private final TableControlMaintenanceService policies;
    private final ControlledTableMaintenance executor;
    private final MaintenanceConfig config;
    private final Clock clock;

    public CoordinatorTableMaintenance(CatalogRegistry catalogs,
            TableControlMaintenanceService policies, ControlledTableMaintenance executor,
            MaintenanceConfig config, ExecutionTraceContextFactory traceContexts) {
        this(catalogs, policies, executor, config, Clock.systemUTC(), traceContexts);
    }

    /** Creates the SPI with an explicit clock for deterministic scheduling tests. */
    public CoordinatorTableMaintenance(CatalogRegistry catalogs,
            TableControlMaintenanceService policies, ControlledTableMaintenance executor,
            MaintenanceConfig config, Clock clock, ExecutionTraceContextFactory traceContexts) {
        this.traceContexts = java.util.Objects.requireNonNull(traceContexts, "traceContexts");
        this.catalogs = java.util.Objects.requireNonNull(catalogs, "catalogs");
        this.policies = java.util.Objects.requireNonNull(policies, "policies");
        this.executor = java.util.Objects.requireNonNull(executor, "executor");
        this.config = java.util.Objects.requireNonNull(config, "config");
        this.clock = java.util.Objects.requireNonNull(clock, "clock");
    }

    @Override
    public CompletableFuture<CompactionResult> compactAsync(String tableName) {
        try {
            return CompletableFuture.completedFuture(compact(tableName));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    @Override
    public CompletableFuture<OrphanCleanupResult> cleanOrphansAsync(
            String tableName, Duration olderThan) {
        try {
            return CompletableFuture.completedFuture(cleanOrphans(tableName, olderThan));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    @Override
    public CompletableFuture<SnapshotExpirationResult> expireSnapshotsAsync(
            String tableName, Duration olderThan) {
        try {
            return CompletableFuture.completedFuture(expireSnapshots(tableName));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    @Override
    public MaintenanceStatus getMaintenanceStatus(String tableName) {
        QualifiedTableName ref = parse(tableName);
        Optional<TableControlRecord> record = controlled(ref);
        if (record.isEmpty()) {
            return MaintenanceStatus.unavailable(tableName);
        }
        TableStatistics statistics = statistics(ref).orElse(TableStatistics.UNKNOWN);
        OptionalLong unknown = OptionalLong.empty();
        OptionalLong dataSize = nonNegativeMetric(statistics.dataSize());
        // Scan work units can be splits/fragments instead of physical files.
        // The connector has not reported the remaining maintenance metrics.
        UUID tableId = record.orElseThrow().tableId();
        return new MaintenanceStatus(tableName, unknown, unknown,
                dataSize, unknown, unknown, unknown, unknown,
                lastAttempt(tableId, MaintenanceOperation.COMPACT).orElse(null),
                lastAttempt(tableId, MaintenanceOperation.REMOVE_ORPHAN_FILES).orElse(null),
                lastAttempt(tableId, MaintenanceOperation.EXPIRE_SNAPSHOTS).orElse(null));
    }

    @Override
    public boolean isScheduledMaintenanceDue(String tableName) {
        QualifiedTableName ref = parse(tableName);
        return controlled(ref).map(record -> {
            TableMaintenancePolicy policy = policies.policyFor(record);
            return (policy.allows(MaintenanceOperation.COMPACT)
                        && due(record, MaintenanceOperation.COMPACT, config.compactionInterval()))
                    || (policy.allows(MaintenanceOperation.EXPIRE_SNAPSHOTS)
                        && due(record, MaintenanceOperation.EXPIRE_SNAPSHOTS,
                                config.snapshotExpirationInterval()))
                    || (policy.allows(MaintenanceOperation.REMOVE_ORPHAN_FILES)
                        && due(record, MaintenanceOperation.REMOVE_ORPHAN_FILES,
                                config.orphanCleanupInterval()));
        }).orElse(false);
    }

    @Override
    public CompletableFuture<ScheduledMaintenanceOutcome> runScheduledMaintenanceAsync(String tableName) {
        try {
            return CompletableFuture.completedFuture(runScheduled(tableName));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private ScheduledMaintenanceOutcome runScheduled(String tableName) {
        QualifiedTableName ref = parse(tableName);
        Optional<TableControlRecord> found = controlled(ref);
        if (found.isEmpty()) {
            return ScheduledMaintenanceOutcome.SKIPPED;
        }
        TableControlRecord record = found.orElseThrow();
        TableMaintenancePolicy policy = policies.policyFor(record);
        var outcome = ScheduledMaintenanceOutcome.SKIPPED;
        for (MaintenanceOperation operation : List.of(
                MaintenanceOperation.COMPACT,
                MaintenanceOperation.EXPIRE_SNAPSHOTS,
                MaintenanceOperation.REMOVE_ORPHAN_FILES)) {
            if (!policy.allows(operation) || !due(record, operation, intervalFor(operation))) {
                continue;
            }
            // Let failed or ambiguous issued attempts remain failures. An authority
            // exception may happen after the connector call; it is not skip proof.
            var result = executor.executeAutomatic(operation, ref);
            if (operation == MaintenanceOperation.COMPACT) {
                if (!performedNoWork(result)) outcome = ScheduledMaintenanceOutcome.COMPACTION_COMPLETED;
            } else if (outcome == ScheduledMaintenanceOutcome.SKIPPED) {
                outcome = ScheduledMaintenanceOutcome.OTHER_OPERATION_COMPLETED;
            }
        }
        return outcome;
    }

    private CompactionResult compact(String tableName) {
        QualifiedTableName ref = parse(tableName);
        Optional<TableControlRecord> found = controlled(ref);
        if (found.isEmpty()
                || !policies.policyFor(found.orElseThrow()).allows(MaintenanceOperation.COMPACT)) {
            return CompactionResult.skipped(tableName);
        }
        List<TypedRow> rows = executor.executeAutomatic(MaintenanceOperation.COMPACT, ref);
        if (performedNoWork(rows)) {
            return CompactionResult.skipped(tableName);
        }
        TypedRow row = summaryRow(rows);
        return new CompactionResult(tableName, MaintenanceOutcome.COMPLETED,
                metricValue(row, "files_compacted"),
                metricValue(row, "files_produced"),
                metricValue(row, "bytes_rewritten"));
    }

    private OrphanCleanupResult cleanOrphans(String tableName, Duration olderThan) {
        QualifiedTableName ref = parse(tableName);
        Optional<TableControlRecord> found = controlled(ref);
        if (found.isEmpty()
                || !policies.policyFor(found.orElseThrow()).allows(MaintenanceOperation.REMOVE_ORPHAN_FILES)) {
            return OrphanCleanupResult.skipped(tableName);
        }
        List<TypedRow> rows = executor.executeAutomatic(MaintenanceOperation.REMOVE_ORPHAN_FILES, ref);
        if (performedNoWork(rows)) {
            return OrphanCleanupResult.skipped(tableName);
        }
        TypedRow row = summaryRow(rows);
        return new OrphanCleanupResult(tableName, MaintenanceOutcome.COMPLETED,
                metricValue(row, "deleted_file_count"),
                metricValue(row, "deleted_bytes"));
    }

    private SnapshotExpirationResult expireSnapshots(String tableName) {
        QualifiedTableName ref = parse(tableName);
        Optional<TableControlRecord> found = controlled(ref);
        if (found.isEmpty()
                || !policies.policyFor(found.orElseThrow()).allows(MaintenanceOperation.EXPIRE_SNAPSHOTS)) {
            return SnapshotExpirationResult.skipped(tableName);
        }
        List<TypedRow> rows = executor.executeAutomatic(MaintenanceOperation.EXPIRE_SNAPSHOTS, ref);
        if (performedNoWork(rows)) {
            return SnapshotExpirationResult.skipped(tableName);
        }
        TypedRow row = summaryRow(rows);
        return new SnapshotExpirationResult(tableName, MaintenanceOutcome.COMPLETED,
                metricValue(row, "expired_snapshots"));
    }

    private Optional<TableControlRecord> controlled(QualifiedTableName ref) {
        if (!catalogs.tableControl().enabled()) {
            return Optional.empty();
        }
        return catalogs.tableControl().find(ref.catalog(), ref.schema(), ref.table())
                .filter(record -> record.state() == TableControlState.ACTIVE);
    }

    private Optional<TableStatistics> statistics(QualifiedTableName ref) {
        try {
            ConnectorSession session = SessionContextConverter.toConnectorSession(
                    systemContext(ref), ref.catalog(), ref.schema());
            ConnectorMetadata metadata =
                    catalogs.getCatalog(ref.catalog()).getMetadata(session);
            ConnectorTableHandle handle = metadata.getTableHandle(
                    session, new SchemaTableName(ref.schema(), ref.table()));
            if (handle == null) {
                return Optional.empty();
            }
            return Optional.ofNullable(metadata.getTableStatistics(session, handle));
        } catch (RuntimeException failure) {
            LOG.debug("event=maintenance_status_unavailable table={} error={}",
                    ref, failure.getMessage());
            return Optional.empty();
        }
    }

    private boolean due(TableControlRecord record, MaintenanceOperation operation,
            Duration interval) {
        if (operation.isCompaction() && policies.findPendingWorkerCompaction(record.tableId()).isPresent()) {
            return true;
        }
        return lastAttempt(record.tableId(), operation)
                .map(finishedAt -> !clock.instant().isBefore(finishedAt.plus(interval)))
                .orElse(true);
    }

    private Optional<Instant> lastAttempt(UUID tableId, MaintenanceOperation operation) {
        return policies.listRuns(tableId, RUN_HISTORY_LIMIT).stream()
                .filter(run -> run.state() != MaintenanceRunState.RUNNING)
                .filter(run -> sameAction(run.operation(), operation))
                .map(TableMaintenanceRun::finishedAt)
                .findFirst();
    }

    private static boolean sameAction(MaintenanceOperation left, MaintenanceOperation right) {
        if (left == right) {
            return true;
        }
        if (right.isCompaction()) {
            return left.isCompaction();
        }
        if (right.isOrphanCleanup()) {
            return left.isOrphanCleanup();
        }
        return false;
    }

    private Duration intervalFor(MaintenanceOperation operation) {
        if (operation == MaintenanceOperation.EXPIRE_SNAPSHOTS) {
            return config.snapshotExpirationInterval();
        }
        if (operation.isOrphanCleanup()) {
            return config.orphanCleanupInterval();
        }
        return config.compactionInterval();
    }

    private QuerySession systemContext(QualifiedTableName ref) {
        return new QuerySession(
                "maintenance-status-" + UUID.randomUUID(),
                Map.of("catalog", ref.catalog(), "schema", ref.schema()),
                new UserIdentity(SYSTEM_ACTOR, Set.of(), Map.of(), clock.instant()),
                "system", java.util.Optional.empty(), traceContexts.capture());
    }

    /** Only a single procedure summary has defined aggregate counter semantics. */
    private static TypedRow summaryRow(List<TypedRow> rows) {
        return rows == null || rows.size() != 1 ? null : rows.get(0);
    }

    /** A procedure that returned no row performed no work and must not report a rewrite. */
    private static boolean performedNoWork(List<TypedRow> rows) {
        return rows == null || rows.isEmpty();
    }

    private static OptionalLong nonNegativeMetric(long value) {
        return value < 0 ? OptionalLong.empty() : OptionalLong.of(value);
    }

    /** Counts and byte sizes must be exact, non-negative integral observations. */
    private static OptionalLong metricValue(TypedRow row, String column) {
        if (row == null) {
            return OptionalLong.empty();
        }
        ColumnValue value = row.get(column);
        if (value instanceof ColumnValue.IntValue count) {
            return nonNegativeMetric(count.value());
        }
        if (value instanceof ColumnValue.LongValue count) {
            return nonNegativeMetric(count.value());
        }
        // Unknown/unsupported fields cannot become zero, and reporting errors
        // cannot turn a completed connector procedure into a failed operation.
        return OptionalLong.empty();
    }

    static QualifiedTableName parse(String tableName) {
        String[] parts = tableName.split("\\.");
        return switch (parts.length) {
            case 3 -> new QualifiedTableName(parts[0], parts[1], parts[2]);
            case 2 -> new QualifiedTableName("default", parts[0], parts[1]);
            case 1 -> new QualifiedTableName("default", "default", parts[0]);
            default -> throw new IllegalArgumentException(
                    "Invalid maintenance table name: " + tableName);
        };
    }
}
