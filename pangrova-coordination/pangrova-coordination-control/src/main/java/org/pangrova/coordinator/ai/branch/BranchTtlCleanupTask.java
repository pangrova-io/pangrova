package org.pangrova.coordinator.ai.branch;

import org.pangrova.connector.api.enums.SnapshotReferenceType;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.coordinator.query.statement.ControlledTableMaintenance;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.SnapshotReference;
import org.pangrova.connector.api.enums.ConditionalBranchDropResult;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Locale;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Scheduled background task that scans tables with {@code branch.ttl} property,
 * identifies branches exceeding the configured TTL, and drops them via the
 * connector metadata API.
 *
 * <p>The TTL is configured per-table via table properties:
 * {@code ALTER TABLE t SET TBLPROPERTIES ('branch.ttl' = '7d')}.
 * Supported duration formats: {@code 1d}, {@code 12h}, {@code 30m}, {@code 7d12h}.</p>
 *
 * <p>The task runs periodically (default every 60 minutes) and is leader-aware:
 * only the maintenance leader node executes cleanup to avoid duplicate drops.</p>
 */
public final class BranchTtlCleanupTask implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(BranchTtlCleanupTask.class);

    static final String BRANCH_TTL_PROPERTY = "branch.ttl";
    private static final String MAIN_BRANCH = "main";
    private static final int DEFAULT_SCAN_INTERVAL_MINUTES = 60;
    private static final int MINUTES_PER_HOUR = 60;
    private static final int HOURS_PER_DAY = 24;

    private static final Pattern DURATION_PATTERN = Pattern.compile(
            "(?:(\\d+)d)?(?:(\\d+)h)?(?:(\\d+)m)?");

    private static final int REGISTRATION_PAGE_SIZE = 128;
    private static final String OPERATION = "BRANCH TTL";

    private final CatalogRegistry catalogRegistry;
    private final int scanIntervalMinutes;
    private final ScheduledExecutorService scheduler;
    private ScheduledFuture<?> scheduledTask;
    private final AtomicLong generation = new AtomicLong();

    public BranchTtlCleanupTask(CatalogRegistry catalogRegistry) {
        this(catalogRegistry, DEFAULT_SCAN_INTERVAL_MINUTES);
    }

    public BranchTtlCleanupTask(CatalogRegistry catalogRegistry, int scanIntervalMinutes) {
        this.catalogRegistry = catalogRegistry;
        this.scanIntervalMinutes = scanIntervalMinutes;
        this.scheduler = ManagedExecutorFactory.newSingleThreadScheduledExecutor("branch-ttl-cleanup");
    }

    /**
     * Starts the periodic cleanup task at the configured interval.
     */
    public synchronized void start() {
        if (scheduledTask != null) return;
        long owner = generation.incrementAndGet();
        scheduledTask = scheduler.scheduleAtFixedRate(
                () -> runSafe(owner), scanIntervalMinutes, scanIntervalMinutes, TimeUnit.MINUTES);
        LOG.info("action=branch_ttl_cleanup_started intervalMinutes={}", scanIntervalMinutes);
    }

    /**
     * Stops the periodic cleanup task. Idempotent.
     */
    public synchronized void stop() {
        generation.incrementAndGet();
        if (scheduledTask != null) {
            scheduledTask.cancel(false);
            scheduledTask = null;
        }
        LOG.info("action=branch_ttl_cleanup_stopped");
    }

    private void runSafe(long owner) {
        try {
            CleanupResult result = runCleanup(owner);
            LOG.info("action=branch_ttl_cleanup_completed tablesScanned={} branchesDropped={}",
                    result.tablesScanned(), result.branchesDropped());
        } catch (Exception e) {
            LOG.error("action=branch_ttl_cleanup_failed error={}", e.getMessage(), e);
        }
    }

    /**
     * Executes one cleanup cycle. Visible for testing.
     */
    CleanupResult runCleanup() {
        return runCleanup(generation.get());
    }

    private CleanupResult runCleanup(long owner) {
        var control = catalogRegistry.tableControl();
        if (!control.enabled()) return new CleanupResult(0, 0);
        int tablesScanned = 0;
        int branchesDropped = 0;
        Instant now = Instant.now();
        Optional<UUID> after = Optional.empty();
        do {
            var page = control.scanRegistrations(after, REGISTRATION_PAGE_SIZE);
            for (var record : page) {
                if (owner != generation.get()) return new CleanupResult(tablesScanned, branchesDropped);
                // A maintenance grant on LINKED data never grants destructive branch DDL.
                if (!record.isUsable() || !ControlledTableMaintenance.inAutomaticScope(record)) continue;
                try {
                    int dropped = processTable(record, now, owner);
                    if (dropped >= 0) {
                        tablesScanned++;
                        branchesDropped += dropped;
                    }
                } catch (RuntimeException failure) {
                    LOG.warn("action=branch_ttl_table_deferred tableId={} reason={}",
                            record.tableId(), failure.getClass().getSimpleName());
                }
            }
            after = page.size() < REGISTRATION_PAGE_SIZE ? Optional.empty()
                    : Optional.of(page.get(page.size() - 1).tableId());
        } while (after.isPresent() && owner == generation.get());
        return new CleanupResult(tablesScanned, branchesDropped);
    }

    private int processTable(TableControlRecord record, Instant now, long owner) {
        String catalogName = record.catalog();
        var tableName = new SchemaTableName(record.schema(), record.table());
        var session = new BranchConnectorSession(catalogName, record.schema());
        var visible = catalogRegistry.requireVisibleDescriptor(catalogName, ControlledTableMaintenance.SYSTEM_TENANT);
        var current = catalogRegistry.requireCurrentMetadataReadIdentity(
                catalogName, ControlledTableMaintenance.SYSTEM_TENANT);
        if (!current.incarnationId().equals(visible.incarnationId()) || current.revision() != visible.revision()) {
            return -1;
        }
        catalogRegistry.tableControl().requireCurrentCatalog(record, OPERATION);
        var metadata = catalogRegistry.getCatalog(catalogName).getMetadata(session);
        var tableHandle = metadata.getTableHandle(session, tableName);
        if (tableHandle == null) return -1;
        requireAuthority(record, metadata, session, tableHandle);
        Duration ttl = resolveBranchTtl(metadata, session, catalogName, tableName, tableHandle);
        if (ttl == null) return -1;
        return dropExpiredBranches(metadata, session, tableHandle, record, tableName, ttl, now, owner);
    }

    private void requireAuthority(TableControlRecord record, ConnectorMetadata metadata, ConnectorSession session,
                                  ConnectorTableHandle handle) {
        var identity = metadata.getTableIdentity(session, handle);
        catalogRegistry.requireVisibleDescriptor(record.catalog(), ControlledTableMaintenance.SYSTEM_TENANT);
        catalogRegistry.tableControl().requireActiveIdentity(record, identity, OPERATION);
    }

    private Duration resolveBranchTtl(ConnectorMetadata metadata, ConnectorSession session,
                                      String catalogName, SchemaTableName tableName,
                                      ConnectorTableHandle tableHandle) {
        ConnectorTableMetadata tableMetadata;
        try {
            tableMetadata = metadata.getTableMetadata(session, tableHandle);
        } catch (Exception e) {
            LOG.debug("action=skip_table_metadata table={}.{} reason={}",
                    catalogName, tableName, e.getMessage());
            return null;
        }

        Map<String, String> properties = tableMetadata.properties();
        String ttlValue = properties.get(BRANCH_TTL_PROPERTY);
        if (ttlValue == null || ttlValue.isBlank()) {
            return null;
        }

        Duration ttl = parseDuration(ttlValue);
        if (ttl == null || ttl.isZero() || ttl.isNegative()) {
            LOG.warn("action=invalid_branch_ttl table={}.{}.{} value={}",
                    catalogName, tableName.schema(), tableName.table(), ttlValue);
            return null;
        }
        return ttl;
    }

    private int dropExpiredBranches(ConnectorMetadata metadata, ConnectorSession session,
                                    ConnectorTableHandle tableHandle, TableControlRecord record,
                                    SchemaTableName tableName, Duration ttl, Instant now, long owner) {
        String catalogName = record.catalog();
        List<SnapshotReference> refs;
        try {
            refs = metadata.listSnapshotReferences(session, tableHandle);
        } catch (Exception e) {
            LOG.warn("action=list_snapshot_references_failed table={}.{} reason={}",
                    catalogName, tableName, e.getMessage());
            return 0;
        }

        if (ttl.compareTo(Duration.between(Instant.MIN, now)) >= 0) return 0;
        Instant cutoff = now.minus(ttl);
        int dropped = 0;
        for (SnapshotReference ref : refs) {
            if (!isExpiredBranch(metadata, session, tableName, ref, cutoff)) {
                continue;
            }
            if (owner != generation.get()) break;
            ConditionalBranchDropResult result = dropBranch(metadata, session, dropped == 0 ? tableHandle : null,
                    record, tableName, ref, ttl, owner);
            if (result == ConditionalBranchDropResult.DROPPED) {
                dropped++;
            } else if (result != ConditionalBranchDropResult.RETAINED) {
                // The table metadata may have changed or the commit outcome may
                // be unknown. Do not act on further refs from the stale listing.
                break;
            }
        }
        return dropped;
    }

    private boolean isExpiredBranch(ConnectorMetadata metadata, ConnectorSession session,
                                    SchemaTableName tableName, SnapshotReference ref, Instant cutoff) {
        if (ref.type() != SnapshotReferenceType.BRANCH || MAIN_BRANCH.equals(ref.name())) {
            return false;
        }
        Instant createdAt = resolveSnapshotTimestamp(metadata, session, tableName, ref.snapshotId());
        return createdAt != null && createdAt.isBefore(cutoff);
    }

    private ConditionalBranchDropResult dropBranch(
            ConnectorMetadata metadata, ConnectorSession session,
            ConnectorTableHandle tableHandle, TableControlRecord record,
            SchemaTableName tableName, SnapshotReference ref, Duration ttl, long owner) {
        String catalogName = record.catalog();
        try {
            // Our preceding commit advanced the metadata pointer. Bind the next CAS only
            // after rechecking the original retention decision on its new exact base.
            if (tableHandle == null) {
                tableHandle = metadata.getTableHandle(session, tableName);
                if (tableHandle == null || !ttl.equals(
                        resolveBranchTtl(metadata, session, catalogName, tableName, tableHandle))) {
                    return ConditionalBranchDropResult.RETRYABLE_CONFLICT;
                }
            }
            requireAuthority(record, metadata, session, tableHandle);
            if (owner != generation.get()) return ConditionalBranchDropResult.FAILED;
            ConditionalBranchDropResult result = metadata.dropBranchIfSnapshotMatches(
                    session, tableHandle, ref.name(), ref.snapshotId());
            if (result == ConditionalBranchDropResult.DROPPED) {
                LOG.info("action=branch_ttl_expired catalog={} table={}.{} branch={}",
                        catalogName, tableName.schema(), tableName.table(), ref.name());
                return result;
            }
            if (result == ConditionalBranchDropResult.RETAINED) {
                LOG.info("action=branch_ttl_retained tableId={} branch={} reason=reference_lifetime",
                        record.tableId(), ref.name());
                return result;
            }
            LOG.warn("action=branch_ttl_drop_deferred catalog={} table={}.{} branch={} status={}",
                    catalogName, tableName.schema(), tableName.table(), ref.name(), result);
            return result;
        } catch (Exception e) {
            LOG.warn("action=branch_drop_failed catalog={} table={}.{} branch={} error={}",
                    catalogName, tableName.schema(), tableName.table(), ref.name(), e.getMessage(), e);
            return ConditionalBranchDropResult.FAILED;
        }
    }

    private Instant resolveSnapshotTimestamp(ConnectorMetadata metadata, ConnectorSession session,
                                             SchemaTableName tableName, long snapshotId) {
        try {
            Optional<Instant> timestamp = metadata.resolveSnapshotTimestamp(
                    session, tableName.schema(), tableName.table(), snapshotId);
            return timestamp.orElse(null);
        } catch (Exception e) {
            LOG.debug("action=snapshot_timestamp_resolve_failed table={} snapshotId={} reason={}",
                    tableName, snapshotId, e.getMessage());
            return null;
        }
    }

    /**
     * Parses a duration string in the format {@code Nd}, {@code Nh}, {@code Nm},
     * or combinations like {@code 7d12h}.
     *
     * @return the parsed duration, or null if the format is invalid
     */
    static Duration parseDuration(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        String trimmed = value.trim().toLowerCase(Locale.ROOT);
        Matcher matcher = DURATION_PATTERN.matcher(trimmed);
        if (!matcher.matches()) {
            return null;
        }

        String days = matcher.group(1);
        String hours = matcher.group(2);
        String minutes = matcher.group(3);

        if (days == null && hours == null && minutes == null) {
            return null;
        }

        try {
            long totalMinutes = Math.addExact(parsePart(days, HOURS_PER_DAY * MINUTES_PER_HOUR),
                    Math.addExact(parsePart(hours, MINUTES_PER_HOUR), parsePart(minutes, 1)));
            return Duration.ofMinutes(totalMinutes);
        } catch (ArithmeticException | NumberFormatException invalid) {
            return null;
        }
    }

    private static long parsePart(String part, long multiplier) {
        return part != null ? Math.multiplyExact(Long.parseLong(part), multiplier) : 0;
    }

    @Override
    public void close() {
        stop();
        scheduler.shutdownNow();
        LOG.info("action=branch_ttl_cleanup_shutdown");
    }

    record CleanupResult(int tablesScanned, int branchesDropped) {}
}
