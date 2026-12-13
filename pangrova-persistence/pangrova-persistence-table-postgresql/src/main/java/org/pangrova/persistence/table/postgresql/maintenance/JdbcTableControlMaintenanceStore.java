package org.pangrova.persistence.table.postgresql.maintenance;

import org.pangrova.table.api.enums.MaintenanceRunDisposition;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.maintenance.TableControlMaintenanceStore;
import org.pangrova.table.api.maintenance.TableMaintenancePolicy;
import org.pangrova.table.api.maintenance.TableMaintenanceRun;
import org.pangrova.table.api.maintenance.WorkerCompactionStatus;
import org.pangrova.table.api.maintenance.MaintenanceRunTransition;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.persistence.jdbc.operation.JdbcExecutionIdentityLock;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.EnumMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setJson;

/**
 * JDBC-backed maintenance policy and run history.
 *
 * <p>Authorization and the active-writer guard must agree across coordinators,
 * so any deployment that executes maintenance uses this store.</p>
 */
@ThreadSafe
public final class JdbcTableControlMaintenanceStore implements TableControlMaintenanceStore {

    private static final String SELECT_POLICIES =
            "SELECT table_id, enabled_operations, retain_last, orphan_file_age_seconds, "
                    + "snapshot_retention_seconds, require_stable_external_version, "
                    + "updated_by, updated_at FROM table_control_maintenance_policy "
                    + "WHERE ";
    private static final String FIND_POLICY = SELECT_POLICIES + "table_id=?";
    private static final String FIND_POLICIES = SELECT_POLICIES + "table_id = ANY (?)";

    private static final String UPSERT_POLICY =
            "INSERT INTO table_control_maintenance_policy (table_id, enabled_operations, "
                    + "retain_last, orphan_file_age_seconds, snapshot_retention_seconds, "
                    + "require_stable_external_version, updated_by, updated_at) "
                    + "VALUES (?,?,?,?,?,?,?,?) "
                    + "ON CONFLICT (table_id) DO UPDATE SET "
                    + "enabled_operations=EXCLUDED.enabled_operations, "
                    + "retain_last=EXCLUDED.retain_last, "
                    + "orphan_file_age_seconds=EXCLUDED.orphan_file_age_seconds, "
                    + "snapshot_retention_seconds=EXCLUDED.snapshot_retention_seconds, "
                    + "require_stable_external_version=EXCLUDED.require_stable_external_version, "
                    + "updated_by=EXCLUDED.updated_by, updated_at=EXCLUDED.updated_at";

    private static final String INSERT_RUN =
            "INSERT INTO table_control_maintenance_run (run_id, table_id, operation, mode, "
                    + "state, version_before, version_after, details, actor, started_at, "
                    + "finished_at) VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (run_id) DO NOTHING";

    private static final String SETTLE_RUN = """
            UPDATE table_control_maintenance_run
            SET state=?, version_after=?, details=?, finished_at=?
            WHERE run_id=? AND table_id=? AND operation=? AND mode=? AND state='RUNNING'
              AND version_before IS NOT DISTINCT FROM ? AND version_after IS NOT DISTINCT FROM ?
              AND (details-'_worker_result')=? AND actor=? AND started_at=? AND finished_at IS NULL
            RETURNING run_id, table_id, operation, mode, state, version_before, version_after,
                      (details-'_worker_result') AS details, actor, started_at, finished_at
            """;

    private static final String FIND_RUN = """
            SELECT run_id, table_id, operation, mode, state, version_before, version_after,
                   (details-'_worker_result') AS details, actor, started_at, finished_at
            FROM table_control_maintenance_run WHERE run_id=?
            """;

    private static final String LIST_RUNS =
            "SELECT run_id, table_id, operation, mode, state, version_before, version_after, "
                    + "(details-'_worker_result') AS details, actor, started_at, finished_at "
                    + "FROM table_control_maintenance_run WHERE table_id=? "
                    + "ORDER BY started_at DESC, run_id DESC LIMIT ?";

    private static final String LATEST_OPERATION_RUN = """
            SELECT run_id, table_id, operation, mode, state, version_before, version_after,
                   (details-'_worker_result') AS details, actor, started_at, finished_at
            FROM table_control_maintenance_run WHERE table_id=? AND operation=?
            ORDER BY started_at DESC, run_id DESC LIMIT 1
            """;

    // A bounded exact-operation index seek for each requested enum member. Do not
    // scan an arbitrary recent global history page or deserialize full run details.
    private static final String LATEST_TERMINAL_ATTEMPTS = """
            SELECT requested.operation,latest.finished_at
            FROM unnest(?::varchar[]) AS requested(operation)
            CROSS JOIN LATERAL (
                SELECT finished_at FROM table_control_maintenance_run
                WHERE table_id=? AND operation=requested.operation
                  AND state<>'RUNNING' AND finished_at IS NOT NULL
                ORDER BY finished_at DESC,run_id DESC LIMIT 1
            ) latest
            """;

    private static final String PENDING_WORKER_COMPACTION = """
            SELECT run_id, table_id, operation, mode, state, version_before, version_after,
                   (details-'_worker_result') AS details, actor, started_at, finished_at
            FROM table_control_maintenance_run
            WHERE table_id=? AND operation IN ('COMPACT','OPTIMIZE') AND state='RUNNING'
              AND details->>'compaction_execution'='WORKER'
            """;

    // The exact run row is locked before this statement; the page authority takes the
    // same lock before issuance. The original lease row is also locked before sampling
    // database time. Retired execution is the same predicate as the execution backend.
    private static final String UNISSUED_RECOVERY_TIME = """
            SELECT clock_timestamp() AS recovered_at,
                EXISTS(SELECT 1 FROM compaction_pages WHERE run_id=?) AS planned
            WHERE NOT EXISTS (SELECT 1 FROM distributed_lease
                WHERE lease_key=? AND holder_id=? AND epoch=? AND expires_at>clock_timestamp())
              AND unstarted_worker_compaction_evidence(?)
            """;

    private static final String LATEST_WORKER_COMPACTION = """
            SELECT run_id, table_id, operation, mode, state, version_before, version_after,
                   (details-'_worker_result') AS details, actor, started_at, finished_at
            FROM table_control_maintenance_run
            WHERE table_id=? AND operation IN ('COMPACT','OPTIMIZE')
              AND details->>'compaction_execution'='WORKER' AND details->>'maintenance_tenant'=?
            ORDER BY started_at DESC, run_id DESC LIMIT 1
            """;

    private static final String EXACT_WORKER_COMPACTION = FIND_RUN + """
             AND table_id=? AND operation IN ('COMPACT','OPTIMIZE')
             AND details->>'compaction_execution'='WORKER' AND details->>'maintenance_tenant'=?
            """;

    private final DataSource dataSource;

    public JdbcTableControlMaintenanceStore(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    public Optional<TableMaintenancePolicy> findPolicy(UUID tableId) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(FIND_POLICY)) {
            ps.setObject(1, tableId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapPolicy(rs)) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new TableControlException(
                    "Failed to load maintenance policy for tableId=" + tableId, e);
        }
    }

    @Override
    public Map<UUID, TableMaintenancePolicy> findPolicies(Set<UUID> tableIds) {
        if (tableIds.isEmpty()) return Map.of();
        org.pangrova.table.api.ownership.TableControlStore.requirePageLimit(tableIds.size());
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(FIND_POLICIES)) {
            var ids = conn.createArrayOf("uuid", tableIds.toArray(UUID[]::new));
            try {
                ps.setArray(1, ids);
                try (ResultSet rs = ps.executeQuery()) {
                    Map<UUID, TableMaintenancePolicy> policies = new LinkedHashMap<>();
                    while (rs.next()) {
                        TableMaintenancePolicy policy = mapPolicy(rs);
                        policies.put(policy.tableId(), policy);
                    }
                    return Map.copyOf(policies);
                }
            } finally {
                ids.free();
            }
        } catch (SQLException e) {
            throw new TableControlException("Failed to load maintenance policies for a catalog page", e);
        }
    }

    @Override
    public void savePolicy(TableMaintenancePolicy policy) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(UPSERT_POLICY)) {
            ps.setObject(1, policy.tableId());
            setJson(ps, 2, serializeOperations(policy.enabledOperations()));
            ps.setInt(3, policy.retainLast());
            ps.setLong(4, policy.orphanFileAge().toSeconds());
            ps.setLong(5, policy.snapshotRetention().toSeconds());
            ps.setBoolean(6, policy.requireStableExternalVersion());
            ps.setString(7, policy.updatedBy());
            JdbcOperations.setInstant(ps, 8, policy.updatedAt());
            ps.executeUpdate();
        } catch (SQLException e) {
            throw new TableControlException(
                    "Failed to save maintenance policy for tableId=" + policy.tableId(), e);
        }
    }

    @Override
    public void createRun(TableMaintenanceRun run) {
        if (run.state() != MaintenanceRunState.RUNNING) {
            throw new IllegalArgumentException("A maintenance admission must be RUNNING");
        }
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(INSERT_RUN)) {
            conn.setAutoCommit(false);
            try {
                bindRun(ps, run);
                if (ps.executeUpdate() != 1) {
                    throw TableControlException.staleWrite("Maintenance run already exists: " + run.runId());
                }
                conn.commit();
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(conn, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            // An uncertain admission is not ownership to invoke the procedure.
            throw new TableControlException("Failed to confirm maintenance admission " + run.runId(), failure);
        }
    }

    @Override
    public MaintenanceRunTransition.Settlement applyTerminalTransition(MaintenanceRunTransition transition) {
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                Optional<TableMaintenanceRun> applied = applyTerminal(conn, transition);
                MaintenanceRunTransition.Settlement result = applied.isPresent()
                        ? new MaintenanceRunTransition.Settlement(MaintenanceRunDisposition.APPLIED,
                                applied.orElseThrow())
                        : requireTerminalReplay(conn, transition);
                conn.commit();
                return result;
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(conn, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            return reconcileUnknownSettlement(transition, failure);
        }
    }

    private static void bindRun(PreparedStatement ps, TableMaintenanceRun run) throws SQLException {
        int parameter = 1;
        ps.setObject(parameter++, run.runId());
        ps.setObject(parameter++, run.tableId());
        ps.setString(parameter++, run.operation().name());
        ps.setString(parameter++, run.mode());
        ps.setString(parameter++, run.state().name());
        ps.setString(parameter++, run.versionBefore());
        ps.setString(parameter++, run.versionAfter());
        setJson(ps, parameter++, serializeDetails(run.details()));
        ps.setString(parameter++, run.actor());
        JdbcOperations.setInstant(ps, parameter++, run.startedAt());
        JdbcOperations.setNullableInstant(ps, parameter, run.finishedAt());
    }

    private static Optional<TableMaintenanceRun> applyTerminal(Connection conn,
            MaintenanceRunTransition transition) throws SQLException {
        TableMaintenanceRun expected = transition.expected();
        TableMaintenanceRun terminal = transition.terminal();
        try (PreparedStatement ps = conn.prepareStatement(SETTLE_RUN)) {
            int parameter = 1;
            ps.setString(parameter++, terminal.state().name());
            ps.setString(parameter++, terminal.versionAfter());
            setJson(ps, parameter++, serializeDetails(terminal.details()));
            JdbcOperations.setInstant(ps, parameter++, terminal.finishedAt());
            ps.setObject(parameter++, expected.runId());
            ps.setObject(parameter++, expected.tableId());
            ps.setString(parameter++, expected.operation().name());
            ps.setString(parameter++, expected.mode());
            ps.setString(parameter++, expected.versionBefore());
            ps.setString(parameter++, expected.versionAfter());
            setJson(ps, parameter++, serializeDetails(expected.details()));
            ps.setString(parameter++, expected.actor());
            JdbcOperations.setInstant(ps, parameter, expected.startedAt());
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapRun(rs)) : Optional.empty();
            }
        }
    }

    private static Optional<TableMaintenanceRun> findRun(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(FIND_RUN)) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapRun(rs)) : Optional.empty();
            }
        }
    }

    private static MaintenanceRunTransition.Settlement requireTerminalReplay(Connection conn,
            MaintenanceRunTransition transition) throws SQLException {
        return findRun(conn, transition.expected().runId())
                .filter(transition::matchesReplay)
                .map(run -> new MaintenanceRunTransition.Settlement(MaintenanceRunDisposition.REPLAYED, run))
                .orElseThrow(() -> TableControlException.staleWrite(
                        "Maintenance run admission or terminal receipt differs: " + transition.expected().runId()));
    }

    /** Read-only confirmation after an uncertain database acknowledgement; never issue another write. */
    private MaintenanceRunTransition.Settlement reconcileUnknownSettlement(MaintenanceRunTransition transition,
            SQLException failure) {
        var unavailable = new TableControlException(
                "Failed to confirm maintenance terminal receipt " + transition.expected().runId(), failure);
        try (Connection conn = dataSource.getConnection()) {
            Optional<TableMaintenanceRun> observed = findRun(conn, transition.expected().runId());
            if (observed.filter(transition::matchesReplay).isPresent()) {
                return new MaintenanceRunTransition.Settlement(MaintenanceRunDisposition.REPLAYED,
                        observed.orElseThrow());
            }
        } catch (SQLException | RuntimeException observationFailure) {
            unavailable.addSuppressed(observationFailure);
        }
        throw unavailable;
    }

    @Override
    public Optional<TableMaintenanceRun> findRun(UUID runId) {
        try (Connection conn = dataSource.getConnection()) {
            return findRun(conn, runId);
        } catch (SQLException failure) {
            throw new TableControlException("Failed to read original maintenance run " + runId, failure);
        }
    }

    @Override
    public Optional<TableMaintenanceRun> findPendingWorkerCompaction(UUID tableId) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(PENDING_WORKER_COMPACTION)) {
            ps.setObject(1, tableId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapRun(rs)) : Optional.empty();
            }
        } catch (SQLException failure) {
            throw new TableControlException("Failed to reopen pending compaction for tableId=" + tableId, failure);
        }
    }

    @Override
    public Optional<TableMaintenanceRun> recoverUnissuedWorkerCompaction(TableMaintenanceRun original) {
        if (!original.isWorkerCompaction() || original.state() != MaintenanceRunState.RUNNING) {
            throw new IllegalArgumentException("Expected an original running Worker compaction");
        }
        String holder = original.details().get("lease_holder");
        String epochText = original.details().get("lease_epoch");
        String leaseKey = "table-maintenance:" + original.tableId();
        if (holder == null || holder.isBlank() || epochText == null) return Optional.empty();
        long epoch = Long.parseLong(epochText);
        if (epoch <= 0) return Optional.empty();
        try (Connection conn = dataSource.getConnection()) {
            // The next statement must observe any owner that finished while we waited for its lock.
            conn.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            conn.setAutoCommit(false);
            try {
                JdbcExecutionIdentityLock.lock(conn, original.runId().toString());
                if (!lockOriginalRun(conn, original)
                        || !JdbcExecutionIdentityLock.isRetired(conn, original.runId().toString())) {
                    conn.commit();
                    return Optional.empty();
                }
                lockLease(conn, leaseKey);
                var recoveredAt = recoveryTime(conn, original, leaseKey, holder, epoch);
                if (recoveredAt.isEmpty()) {
                    conn.commit();
                    return Optional.empty();
                }
                var terminal = original.finished(MaintenanceRunState.FAILED, "",
                        Map.of("compaction_recovery", recoveredAt.orElseThrow().disposition()),
                        recoveredAt.orElseThrow().instant());
                var result = applyTerminal(conn, new MaintenanceRunTransition(original, terminal));
                if (result.filter(terminal::equals).isEmpty()) {
                    throw TableControlException.staleWrite("Original compaction changed during retirement");
                }
                conn.commit();
                return result;
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(conn, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            // Do not admit a replacement if the original decision has an uncertain acknowledgement.
            throw new TableControlException("Failed to confirm unissued compaction recovery", failure);
        }
    }

    private static boolean lockOriginalRun(Connection conn, TableMaintenanceRun original) throws SQLException {
        try (var lock = conn.prepareStatement(FIND_RUN + " FOR UPDATE")) {
            lock.setObject(1, original.runId());
            try (var rows = lock.executeQuery()) {
                return rows.next() && original.equals(mapRun(rows));
            }
        }
    }

    private static void lockLease(Connection conn, String key) throws SQLException {
        try (var lock = conn.prepareStatement("SELECT lease_key FROM distributed_lease WHERE lease_key=? FOR UPDATE")) {
            lock.setString(1, key);
            lock.execute(); // An existing lease row remains locked until transaction completion.
        }
    }

    private record UnstartedRecovery(java.time.Instant instant, boolean planned) {
        private String disposition() {
            return planned ? "RETIRED_BEFORE_FIRST_WORKER" : "RETIRED_BEFORE_FIRST_PAGE";
        }
    }

    private static Optional<UnstartedRecovery> recoveryTime(Connection conn, TableMaintenanceRun original,
            String key, String holder, long epoch) throws SQLException {
        try (var test = conn.prepareStatement(UNISSUED_RECOVERY_TIME)) {
            test.setObject(1, original.runId());
            test.setString(2, key);
            test.setString(3, holder);
            test.setLong(4, epoch);
            test.setObject(5, original.runId());
            try (var rows = test.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var recovered = JdbcOperations.getInstant(rows, "recovered_at");
                return recovered.isBefore(original.startedAt()) ? Optional.empty()
                        : Optional.of(new UnstartedRecovery(recovered, rows.getBoolean("planned")));
            }
        }
    }

    @Override
    public Optional<TableMaintenanceRun> findLatestWorkerCompaction(UUID tableId, String tenant) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(LATEST_WORKER_COMPACTION)) {
            ps.setObject(1, tableId);
            ps.setString(2, tenant);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapRun(rs)) : Optional.empty();
            }
        } catch (SQLException failure) {
            throw new TableControlException("Failed to read Worker compaction history for tableId=" + tableId, failure);
        }
    }

    @Override
    public Optional<WorkerCompactionStatus> findWorkerCompactionStatus(
            UUID tableId, String tenant, Optional<UUID> runId) {
        try (Connection conn = dataSource.getConnection()) {
            conn.setReadOnly(true);
            conn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            conn.setAutoCommit(false);
            try (var select = conn.prepareStatement(runId.isPresent()
                    ? EXACT_WORKER_COMPACTION : LATEST_WORKER_COMPACTION)) {
                int parameter = 1;
                if (runId.isPresent()) select.setObject(parameter++, runId.orElseThrow());
                select.setObject(parameter++, tableId);
                select.setString(parameter, tenant);
                Optional<WorkerCompactionStatus> status;
                try (var rows = select.executeQuery()) {
                    if (rows.next()) {
                        var run = mapRun(rows);
                        status = Optional.of(new WorkerCompactionStatus(run,
                                Optional.of(JdbcWorkerCompactionObservation.read(conn, run))));
                    } else {
                        status = Optional.empty();
                    }
                }
                conn.commit();
                return status;
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(conn, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new TableControlException("Failed to observe original compaction progress", failure);
        }
    }

    @Override
    public boolean hasWorkerCompactionPage(UUID tableId, String tenant, UUID runId) {
        try (var conn = dataSource.getConnection()) {
            conn.setReadOnly(true);
            conn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            conn.setAutoCommit(false);
            try (var select = conn.prepareStatement(EXACT_WORKER_COMPACTION)) {
                select.setObject(1, runId);
                select.setObject(2, tableId);
                select.setString(3, tenant);
                boolean original;
                try (var rows = select.executeQuery()) {
                    original = rows.next();
                }
                // Do not load lease or execution-history diagnostics just to choose the recovery route.
                boolean observed = original && JdbcWorkerCompactionObservation.page(conn, runId).isPresent();
                conn.commit();
                return observed;
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(conn, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new TableControlException("Failed to observe original compaction page for routing", failure);
        }
    }

    @Override
    public Optional<TableMaintenanceRun> findLatestRun(UUID tableId, MaintenanceOperation operation) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(LATEST_OPERATION_RUN)) {
            ps.setObject(1, tableId);
            ps.setString(2, operation.name());
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapRun(rs)) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new TableControlException("Failed to load latest maintenance run for tableId=" + tableId, e);
        }
    }

    @Override
    public Map<MaintenanceOperation, Instant> latestTerminalAttempts(UUID tableId,
            Set<MaintenanceOperation> operations) {
        if (operations.isEmpty()) return Map.of();
        var names = operations.stream().map(MaintenanceOperation::name).toArray(String[]::new);
        try (Connection conn = dataSource.getConnection();
                var query = conn.prepareStatement(LATEST_TERMINAL_ATTEMPTS)) {
            var requested = conn.createArrayOf("varchar", names);
            try {
                query.setArray(1, requested);
                query.setObject(2, tableId);
                var completed = new EnumMap<MaintenanceOperation, Instant>(MaintenanceOperation.class);
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        completed.put(MaintenanceOperation.valueOf(rows.getString("operation")),
                                JdbcOperations.getInstant(rows, "finished_at"));
                    }
                }
                return Map.copyOf(completed);
            } finally {
                requested.free();
            }
        } catch (SQLException failure) {
            throw new TableControlException("Failed to read terminal maintenance attempts for tableId=" + tableId,
                    failure);
        }
    }

    @Override
    public List<TableMaintenanceRun> listRuns(UUID tableId, int limit) {
        if (limit <= 0) {
            return List.of();
        }
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(LIST_RUNS)) {
            ps.setObject(1, tableId);
            ps.setInt(2, limit);
            try (ResultSet rs = ps.executeQuery()) {
                List<TableMaintenanceRun> runs = new ArrayList<>();
                while (rs.next()) {
                    runs.add(mapRun(rs));
                }
                return runs;
            }
        } catch (SQLException e) {
            throw new TableControlException(
                    "Failed to list maintenance runs for tableId=" + tableId, e);
        }
    }

    private static TableMaintenancePolicy mapPolicy(ResultSet rs) throws SQLException {
        return new TableMaintenancePolicy(
                rs.getObject("table_id", UUID.class),
                parseOperations(rs.getString("enabled_operations")),
                rs.getInt("retain_last"),
                Duration.ofSeconds(rs.getLong("orphan_file_age_seconds")),
                Duration.ofSeconds(rs.getLong("snapshot_retention_seconds")),
                rs.getBoolean("require_stable_external_version"),
                rs.getString("updated_by"),
                JdbcOperations.getInstant(rs, "updated_at"));
    }

    private static TableMaintenanceRun mapRun(ResultSet rs) throws SQLException {
        return new TableMaintenanceRun(
                rs.getObject("run_id", UUID.class),
                rs.getObject("table_id", UUID.class),
                MaintenanceOperation.valueOf(rs.getString("operation")),
                rs.getString("mode"),
                MaintenanceRunState.valueOf(rs.getString("state")),
                rs.getString("version_before"),
                rs.getString("version_after"),
                parseDetails(rs.getString("details")),
                rs.getString("actor"),
                JdbcOperations.getInstant(rs, "started_at"),
                JdbcOperations.getInstant(rs, "finished_at"));
    }

    private static String serializeOperations(Set<MaintenanceOperation> operations) {
        try {
            List<String> names = operations.stream().map(Enum::name).sorted().toList();
            return CanonicalJsonMapper.writeValueAsString(names);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new TableControlException("Failed to serialize maintenance operations", e);
        }
    }

    private static Set<MaintenanceOperation> parseOperations(String json) {
        if (json == null || json.isBlank()) {
            return Set.of();
        }
        try {
            List<String> names = CanonicalJsonMapper.readValue(
                    json, new com.fasterxml.jackson.core.type.TypeReference<>() { });
            EnumSet<MaintenanceOperation> operations = EnumSet.noneOf(MaintenanceOperation.class);
            for (String name : names) {
                operations.add(MaintenanceOperation.valueOf(name));
            }
            return operations;
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new TableControlException("Failed to deserialize maintenance operations", e);
        }
    }

    private static String serializeDetails(Map<String, String> details) {
        if (details.containsKey("_worker_result")) {
            throw new IllegalArgumentException("Private maintenance result is not a public run detail");
        }
        try {
            return CanonicalJsonMapper.writeValueAsString(details);
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new TableControlException("Failed to serialize maintenance run details", e);
        }
    }

    private static Map<String, String> parseDetails(String json) {
        if (json == null || json.isBlank()) {
            return Map.of();
        }
        try {
            return new LinkedHashMap<>(CanonicalJsonMapper.readValue(
                    json, new com.fasterxml.jackson.core.type.TypeReference<>() { }));
        } catch (com.fasterxml.jackson.core.JsonProcessingException e) {
            throw new TableControlException("Failed to deserialize maintenance run details", e);
        }
    }
}
