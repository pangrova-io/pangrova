package org.pangrova.table.maintenance;

import org.pangrova.table.api.enums.OwnershipMode;
import org.pangrova.table.api.enums.TableControlState;
import org.pangrova.table.api.ownership.TableControlStore;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableControlMaintenanceStore;
import org.pangrova.table.api.maintenance.TableMaintenancePolicy;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Authorizes maintenance and records its history.
 *
 * <p>Policy is keyed by {@code table_id}. A LINKED table starts with no enabled
 * operations; adopting it never grants rewrite rights implicitly. Every run is
 * persisted so an operator can see what was attempted, with which version, and
 * why it was skipped or failed.</p>
 */
public final class TableControlMaintenanceService {

    private static final Logger LOG =
            LoggerFactory.getLogger(TableControlMaintenanceService.class);

    public static final String PROP_OPERATIONS = "maintenance_operations";
    public static final String PROP_RETAIN_LAST = "retain_last";
    public static final String PROP_ORPHAN_FILE_AGE_HOURS = "orphan_file_age_hours";
    public static final String PROP_SNAPSHOT_RETENTION_HOURS = "snapshot_retention_hours";
    public static final String PROP_ACTIVE_WRITER_GUARD = "active_writer_guard";

    private static final Set<String> ADOPTION_KEYS = Set.of(
            PROP_OPERATIONS, PROP_RETAIN_LAST, PROP_ORPHAN_FILE_AGE_HOURS,
            PROP_SNAPSHOT_RETENTION_HOURS, PROP_ACTIVE_WRITER_GUARD);

    private final TableControlMaintenanceStore store;
    private final Clock clock;

    public TableControlMaintenanceService(TableControlMaintenanceStore store) {
        this(store, Clock.systemUTC());
    }

    public TableControlMaintenanceService(TableControlMaintenanceStore store, Clock clock) {
        this.store = store;
        this.clock = clock;
    }

    public Optional<TableMaintenancePolicy> findPolicy(UUID tableId) {
        return store.findPolicy(tableId);
    }

    /** Returns the persisted policy, or the ownership-appropriate defaults. */
    public TableMaintenancePolicy policyFor(TableControlRecord record) {
        return store.findPolicy(record.tableId())
                .orElseGet(() -> TableMaintenanceDefaults.defaultsFor(record, clock.instant()));
    }

    /** Advisory discovery only; execution always rechecks current ownership, authority and policy. */
    public List<String> candidateNames(List<TableControlRecord> registrations) {
        if (registrations.isEmpty()) return List.of();
        TableControlStore.requirePageLimit(registrations.size());
        var active = registrations.stream().filter(record -> record.state() == TableControlState.ACTIVE).toList();
        if (active.isEmpty()) return List.of();
        var ids = active.stream().map(TableControlRecord::tableId).collect(java.util.stream.Collectors.toSet());
        var explicit = store.findPolicies(ids);
        var now = clock.instant();
        return active.stream().filter(record -> {
            var policy = explicit.get(record.tableId());
            if (policy == null) policy = TableMaintenanceDefaults.defaultsFor(record, now);
            return !policy.enabledOperations().isEmpty();
        }).map(TableControlRecord::qualifiedName).toList();
    }

    public void savePolicy(TableMaintenancePolicy policy) {
        store.savePolicy(policy);
    }

    /**
     * Applies {@code ALTER TABLE ... ADOPT WITH (...)} properties.
     *
     * <p>Unknown keys and unknown operation names are rejected instead of being
     * ignored: silently dropping a misspelled authorization would leave an
     * operator believing maintenance is enabled when it is not.</p>
     */
    public TableMaintenancePolicy applyAdoptionProperties(
            TableControlRecord record, Map<String, String> properties, String actor) {
        TableMaintenancePolicy policy = parseAdoptionProperties(
                record.ownershipMode(), record.tableId(), properties, actor);
        if (properties == null || properties.isEmpty()) {
            return policy;
        }
        store.savePolicy(policy);
        LOG.info("event=table_maintenance_policy_saved table={} tableId={} operations={} "
                        + "retainLast={} orphanFileAge={}",
                record.qualifiedName(), record.tableId(), policy.enabledOperations(),
                policy.retainLast(), policy.orphanFileAge());
        return policy;
    }

    /**
     * Validates properties before any ownership state is written. A rejected
     * ADOPT must not leave a control record behind for a statement that failed.
     */
    public void validateAdoptionProperties(
            OwnershipMode mode, Map<String, String> properties) {
        parseAdoptionProperties(mode, new UUID(0L, 0L), properties, "");
    }

    private TableMaintenancePolicy parseAdoptionProperties(OwnershipMode mode, UUID tableId,
            Map<String, String> properties, String actor) {
        TableMaintenancePolicy defaults = TableMaintenanceDefaults.defaultsFor(
                mode, tableId, clock.instant());
        if (properties == null || properties.isEmpty()) {
            return defaults;
        }
        for (String key : properties.keySet()) {
            if (!ADOPTION_KEYS.contains(key.toLowerCase(Locale.ROOT))) {
                throw new AccessDeniedException("ADOPT rejected: unknown maintenance property '"
                        + key + "'; supported properties are " + ADOPTION_KEYS);
            }
        }
        Set<MaintenanceOperation> operations = parseOperations(
                value(properties, PROP_OPERATIONS), defaults.enabledOperations());
        int retainLast = parsePositiveInt(
                value(properties, PROP_RETAIN_LAST), defaults.retainLast(), PROP_RETAIN_LAST);
        Duration orphanAge = parseHours(value(properties, PROP_ORPHAN_FILE_AGE_HOURS),
                defaults.orphanFileAge(), PROP_ORPHAN_FILE_AGE_HOURS);
        Duration snapshotRetention = parseHours(
                value(properties, PROP_SNAPSHOT_RETENTION_HOURS),
                defaults.snapshotRetention(), PROP_SNAPSHOT_RETENTION_HOURS);
        boolean guard = parseBoolean(value(properties, PROP_ACTIVE_WRITER_GUARD),
                defaults.requireStableExternalVersion(), PROP_ACTIVE_WRITER_GUARD);
        if (mode == OwnershipMode.LINKED && !guard) {
            throw new AccessDeniedException("ADOPT rejected: an active-writer guard cannot be "
                    + "disabled for LINKED tables; concurrent external writers must be detected "
                    + "before maintenance");
        }
        return new TableMaintenancePolicy(tableId, operations, retainLast, orphanAge,
                snapshotRetention, guard, actor, clock.instant());
    }

    /** Records the start of a run before any connector call is made. */
    public TableMaintenanceRun beginRun(TableControlRecord record,
            MaintenanceOperation operation, String mode, String versionBefore, String actor) {
        return beginRun(record, operation, mode, versionBefore, actor, Map.of());
    }

    /** Persists a connector's immutable admission evidence with the running attempt. */
    public TableMaintenanceRun beginRun(TableControlRecord record,
            MaintenanceOperation operation, String mode, String versionBefore, String actor,
            Map<String, String> details) {
        TableMaintenanceRun run = TableMaintenanceRun.running(
                record, operation, mode, versionBefore, actor, clock.instant(), details);
        store.createRun(run);
        return run;
    }

    /**
     * Persists a host-reserved identifier so the execution anchor and maintenance history
     * refer to the same logical work. On an uncertain acknowledgement, only the exact
     * original receipt confirms admission.
     */
    public TableMaintenanceRun admitRun(UUID runId, TableControlRecord record,
            MaintenanceOperation operation, String mode, String versionBefore, String actor,
            Map<String, String> details) {
        TableMaintenanceRun run = TableMaintenanceRun.running(
                runId, record, operation, mode, versionBefore, actor, clock.instant(), details);
        try {
            store.createRun(run);
        } catch (RuntimeException failure) {
            try {
                if (store.findRun(run.runId()).filter(run::equals).isPresent()) return run;
            } catch (RuntimeException unavailable) {
                if (unavailable != failure) failure.addSuppressed(unavailable);
            }
            throw failure;
        }
        return run;
    }

    /** Persists the terminal state of a run. */
    public TableMaintenanceRun finishRun(TableMaintenanceRun run, MaintenanceRunState state,
            String versionAfter, Map<String, String> details) {
        TableMaintenanceRun finished = run.finished(
                state, versionAfter, details, clock.instant());
        MaintenanceRunTransition transition = new MaintenanceRunTransition(run, finished);
        return transition.requireConfirmedReceipt(store.applyTerminalTransition(transition));
    }

    /**
     * Reopens the exact original run after a format-owned atomic publication. The format may
     * have committed its terminal evidence in the same transaction as the catalog pointer.
     * Observing that receipt never proposes an additional transition.
     */
    public Optional<TableMaintenanceRun> confirmedTerminal(TableMaintenanceRun admission) {
        var current = store.findRun(admission.runId()).orElseThrow(() ->
                new TableControlException("Original maintenance admission is absent: " + admission.runId()));
        if (current.state() == MaintenanceRunState.RUNNING) {
            if (!admission.equals(current)) {
                throw TableControlException.staleWrite("Original maintenance admission changed: " + admission.runId());
            }
            return Optional.empty();
        }
        new MaintenanceRunTransition(admission, current);
        return Optional.of(current);
    }

    /** Reopens only the durable original admission by identity, independent of newer history. */
    public TableMaintenanceRun requireRun(UUID runId) {
        return store.findRun(runId).orElseThrow(() ->
                new TableControlException("Original maintenance admission is absent: " + runId));
    }

    public Optional<TableMaintenanceRun> findPendingWorkerCompaction(UUID tableId) {
        return store.findPendingWorkerCompaction(tableId);
    }

    /** A retired execution proven never to have issued physical work may end without publishing. */
    public Optional<TableMaintenanceRun> recoverUnissuedWorkerCompaction(TableMaintenanceRun original) {
        if (!original.isWorkerCompaction() || original.state() != MaintenanceRunState.RUNNING) {
            throw new IllegalArgumentException("Expected an original running Worker compaction");
        }
        return store.recoverUnissuedWorkerCompaction(original);
    }

    /** Read-only original Worker receipt; neither latest lookup nor point read grants execution ownership. */
    public Optional<TableMaintenanceRun> findWorkerCompaction(UUID tableId, String tenant, Optional<UUID> runId) {
        if (tenant == null || tenant.isBlank()) throw new IllegalArgumentException("Compaction tenant is required");
        var observed = runId.isPresent() ? store.findRun(runId.orElseThrow())
                : store.findLatestWorkerCompaction(tableId, tenant);
        return observed.filter(run -> run.tableId().equals(tableId) && run.isWorkerCompaction()
                && tenant.equals(run.details().get("maintenance_tenant")));
    }

    /** Exact internal HA routing lookup; arbitrary non-maintenance execution IDs have no match. */
    public Optional<TableMaintenanceRun> findWorkerCompactionExecution(String executionId) {
        UUID runId;
        try {
            runId = UUID.fromString(executionId);
        } catch (IllegalArgumentException notMaintenance) {
            return Optional.empty();
        }
        return runId.toString().equals(executionId)
                ? store.findRun(runId).filter(TableMaintenanceRun::isWorkerCompaction) : Optional.empty();
    }

    /** Read current physical evidence without joining mutable state outside the backend snapshot. */
    public Optional<WorkerCompactionStatus> findWorkerCompactionStatus(
            UUID tableId, String tenant, Optional<UUID> runId) {
        if (tenant == null || tenant.isBlank()) throw new IllegalArgumentException("Compaction tenant is required");
        return store.findWorkerCompactionStatus(tableId, tenant, runId);
    }

    /** Read only the durable page evidence needed to route a running recovery claim. */
    public boolean hasWorkerCompactionPage(UUID tableId, String tenant, UUID runId) {
        if (tenant == null || tenant.isBlank()) throw new IllegalArgumentException("Compaction tenant is required");
        return store.hasWorkerCompactionPage(tableId, tenant, runId);
    }

    public Optional<TableMaintenanceRun> findLatestRun(UUID tableId, MaintenanceOperation operation) {
        return store.findLatestRun(tableId, operation);
    }

    /**
     * Gets terminal attempt times for requested actions, including their procedure aliases.
     * Each requested action returns at most one actual durable completion instant.
     */
    public Map<MaintenanceOperation, Instant> latestTerminalAttempts(UUID tableId,
            Set<MaintenanceOperation> requested) {
        if (requested.isEmpty()) return Map.of();
        var actions = EnumSet.noneOf(MaintenanceOperation.class);
        requested.forEach(operation -> actions.add(operation.canonicalAction()));
        var exact = EnumSet.noneOf(MaintenanceOperation.class);
        for (var operation : MaintenanceOperation.values()) {
            if (actions.contains(operation.canonicalAction())) exact.add(operation);
        }
        var times = new EnumMap<MaintenanceOperation, Instant>(MaintenanceOperation.class);
        store.latestTerminalAttempts(tableId, exact).forEach((operation, finishedAt) ->
                times.merge(operation.canonicalAction(), finishedAt, TableControlMaintenanceService::newer));
        var results = new EnumMap<MaintenanceOperation, Instant>(MaintenanceOperation.class);
        for (var operation : requested) {
            var finishedAt = times.get(operation.canonicalAction());
            if (finishedAt != null) results.put(operation, finishedAt);
        }
        return Map.copyOf(results);
    }

    private static Instant newer(Instant first, Instant second) {
        return first.isAfter(second) ? first : second;
    }

    public List<TableMaintenanceRun> listRuns(UUID tableId, int limit) {
        return store.listRuns(tableId, limit);
    }

    private static String value(Map<String, String> properties, String key) {
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            if (entry.getKey().equalsIgnoreCase(key)) {
                return entry.getValue();
            }
        }
        return null;
    }

    private static Set<MaintenanceOperation> parseOperations(
            String raw, Set<MaintenanceOperation> fallback) {
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        EnumSet<MaintenanceOperation> operations = EnumSet.noneOf(MaintenanceOperation.class);
        for (String token : raw.split(",")) {
            String trimmed = token.trim();
            if (trimmed.isEmpty()) {
                continue;
            }
            MaintenanceOperation operation = MaintenanceOperation.parse(trimmed)
                    .orElseThrow(() -> new AccessDeniedException(
                            "ADOPT rejected: unknown maintenance operation '" + trimmed + "'"));
            operations.add(operation);
        }
        return operations;
    }

    private static int parsePositiveInt(String raw, int fallback, String name) {
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            int parsed = Integer.parseInt(raw.trim());
            if (parsed < 1) {
                throw new AccessDeniedException(
                        "ADOPT rejected: " + name + " must be at least 1, got " + parsed);
            }
            return parsed;
        } catch (NumberFormatException e) {
            throw new AccessDeniedException(
                    "ADOPT rejected: " + name + " must be an integer, got '" + raw + "'");
        }
    }

    private static Duration parseHours(String raw, Duration fallback, String name) {
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        try {
            long hours = Long.parseLong(raw.trim());
            if (hours < 1) {
                throw new AccessDeniedException(
                        "ADOPT rejected: " + name + " must be positive, got " + hours);
            }
            return Duration.ofHours(hours);
        } catch (NumberFormatException e) {
            throw new AccessDeniedException(
                    "ADOPT rejected: " + name + " must be an integer hour count, got '"
                            + raw + "'");
        }
    }

    private static boolean parseBoolean(String raw, boolean fallback, String name) {
        if (raw == null || raw.isBlank()) {
            return fallback;
        }
        if ("true".equalsIgnoreCase(raw.trim())) {
            return true;
        }
        if ("false".equalsIgnoreCase(raw.trim())) {
            return false;
        }
        throw new AccessDeniedException(
                "ADOPT rejected: " + name + " must be true or false, got '" + raw + "'");
    }
}
