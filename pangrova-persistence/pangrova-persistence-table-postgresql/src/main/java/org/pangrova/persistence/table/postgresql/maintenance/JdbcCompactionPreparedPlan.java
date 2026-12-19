package org.pangrova.persistence.table.postgresql.maintenance;

import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.table.api.enums.MaintenanceOperation;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Metadata-only original plan staging; permanent issuance retains the exact same page. */
final class JdbcCompactionPreparedPlan implements CompactionPageAuthority.PlanPreparation {
    private static final String TERMINAL = """
            SELECT 1 FROM compaction_prepared_plan_pages
            WHERE run_id=? AND plan_admission_sha256=? AND terminal
            """;
    private static final String LOAD_ANY = """
            SELECT page_content::text FROM compaction_prepared_plan_pages WHERE run_id=? AND page_ordinal=?
            UNION ALL
            SELECT page_content::text FROM compaction_pages WHERE run_id=? AND page_ordinal=?
            """;
    private static final String LOAD_WINDOW = """
            SELECT page_content::text,page_ordinal FROM compaction_prepared_plan_pages
            WHERE run_id=? AND page_ordinal BETWEEN ? AND ?
            UNION ALL
            SELECT page_content::text,page_ordinal FROM compaction_pages
            WHERE run_id=? AND page_ordinal BETWEEN ? AND ?
            """;
    private static final String INSERT_PAGE = """
            INSERT INTO compaction_prepared_plan_pages
                (run_id,page_ordinal,plan_admission_sha256,page_content,terminal) VALUES (?,?,?,?,?)
            """;
    private static final String LOAD_TAIL = """
            SELECT page_content::text,page_ordinal FROM (
                (SELECT page_content,page_ordinal FROM compaction_prepared_plan_pages
                 WHERE run_id=? ORDER BY page_ordinal DESC LIMIT 1)
                UNION ALL
                (SELECT page_content,page_ordinal FROM compaction_pages
                 WHERE run_id=? ORDER BY page_ordinal DESC LIMIT 1)
            ) tail ORDER BY page_ordinal DESC
            """;
    private final DataSource dataSource;
    private final CompactionPlan plan;

    JdbcCompactionPreparedPlan(DataSource dataSource, CompactionPlan plan) {
        this.dataSource = Objects.requireNonNull(dataSource);
        this.plan = Objects.requireNonNull(plan);
    }

    @Override
    public boolean sealed() {
        return transaction(conn -> sealed(conn, plan));
    }

    @Override
    public void append(CompactionPlanPage page) {
        appendWindow(List.of(page));
    }

    @Override
    public void appendWindow(List<CompactionPlanPage> pages) {
        var original = List.copyOf(pages);
        CompactionPageAuthority.requirePreparationWindow(original);
        original.forEach(page -> requirePlan(page.cursor()));
        transaction(conn -> {
            requireOriginalRunningRun(conn, plan.run());
            var existing = loadWindow(conn, original.get(0).cursor(),
                    original.get(original.size() - 1).cursor().ordinal());
            Optional<CompactionPlanPage> tail = Optional.empty();
            for (var page : original) {
                var previous = existing.get(page.cursor().ordinal());
                if (previous != null) {
                    requireSamePage(page, previous);
                    continue;
                }
                if (tail.isEmpty()) tail = loadTail(conn, plan.run().runId());
                requireExtension(page.cursor(), tail);
                insertPage(conn, page);
                tail = Optional.of(page);
            }
            return null;
        });
    }

    private static Map<Long, CompactionPlanPage> loadWindow(Connection conn,
            CompactionPlanPage.Cursor first, long last) throws SQLException {
        UUID runId = first.plan().run().runId();
        try (var statement = conn.prepareStatement(LOAD_WINDOW)) {
            statement.setObject(1, runId);
            statement.setLong(2, first.ordinal());
            statement.setLong(3, last);
            statement.setObject(4, runId);
            statement.setLong(5, first.ordinal());
            statement.setLong(6, last);
            try (var rows = statement.executeQuery()) {
                var candidates = new HashMap<Long, CompactionPlanPage>();
                while (rows.next()) {
                    addWindowPage(candidates, first, last, rows.getLong(2),
                            CompactionPlanPageCodec.fromJson(rows.getString(1)));
                }
                return candidates;
            }
        }
    }

    static void addWindowPage(Map<Long, CompactionPlanPage> candidates, CompactionPlanPage.Cursor first,
            long last, long ordinal, CompactionPlanPage page) {
        if (ordinal < first.ordinal() || ordinal > last || ordinal != page.cursor().ordinal()
                || !first.plan().equals(page.cursor().plan()) || candidates.putIfAbsent(ordinal, page) != null) {
            throw TableControlException.staleWrite("Compaction prepared page window differs from its original run");
        }
    }

    private void insertPage(Connection conn, CompactionPlanPage page) throws SQLException {
        try (var statement = conn.prepareStatement(INSERT_PAGE)) {
            statement.setObject(1, plan.run().runId());
            statement.setLong(2, page.cursor().ordinal());
            statement.setString(3, plan.identity().admissionSha256());
            JdbcOperations.setJson(statement, 4, CompactionPlanPageCodec.toJson(page));
            statement.setBoolean(5, page.next().isEmpty());
            statement.executeUpdate();
        }
    }

    @Override
    public CompactionPlanPage page(CompactionPlanPage.Cursor cursor) {
        requirePlan(cursor);
        return transaction(conn -> {
            if (!sealed(conn, plan)) {
                throw TableControlException.staleWrite("Original compaction metadata preparation is incomplete");
            }
            var result = loadAny(conn, cursor).orElseThrow(() ->
                    TableControlException.staleWrite("Original prepared compaction page is unavailable"));
            if (!cursor.equals(result.cursor())) {
                throw TableControlException.staleWrite("Prepared compaction page differs from its original cursor");
            }
            return result;
        });
    }

    /** Called with the existing issuance transaction and original run-row lock. */
    static boolean requireIssuance(Connection conn, CompactionPlanPage page) throws SQLException {
        var plan = page.cursor().plan();
        UUID runId = plan.run().runId();
        // Only one bounded round trip, including the exact requested page.
        try (var statement = conn.prepareStatement("""
                SELECT EXISTS (SELECT 1 FROM compaction_prepared_plan_pages WHERE run_id=?) AS prepared,
                    EXISTS (SELECT 1 FROM compaction_prepared_plan_pages
                        WHERE run_id=? AND plan_admission_sha256=? AND terminal) AS sealed,
                    (SELECT page_content::text FROM compaction_prepared_plan_pages
                        WHERE run_id=? AND page_ordinal=?) AS content
                """)) {
            statement.setObject(1, runId);
            statement.setObject(2, runId);
            statement.setString(3, plan.identity().admissionSha256());
            statement.setObject(4, runId);
            statement.setLong(5, page.cursor().ordinal());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw TableControlException.staleWrite("Compaction prepared issuance observation is unavailable");
                }
                if (!rows.getBoolean("prepared")) return false;
                if (!rows.getBoolean("sealed")) {
                    throw TableControlException.staleWrite("Compaction issuance requires its complete prepared plan");
                }
                String content = rows.getString("content");
                if (content == null) {
                    throw TableControlException.staleWrite("Compaction issuance has no original prepared page");
                }
                requireSamePage(page, CompactionPlanPageCodec.fromJson(content));
                return true;
            }
        }
    }

    /** No prepared row disappears until its identical permanent issued row exists. */
    static void consume(Connection conn, CompactionPlanPage page) throws SQLException {
        try (var statement = conn.prepareStatement("""
                DELETE FROM compaction_prepared_plan_pages WHERE run_id=? AND page_ordinal=?
                """)) {
            statement.setObject(1, page.cursor().plan().run().runId());
            statement.setLong(2, page.cursor().ordinal());
            if (statement.executeUpdate() != 1) {
                throw TableControlException.staleWrite("Original prepared compaction page disappeared during issuance");
            }
        }
    }

    private static boolean sealed(Connection conn, CompactionPlan plan) throws SQLException {
        if (preparedTerminal(conn, plan)) return true;
        // The final prepared row is consumed only when its identical terminal
        // page becomes durable issuance. Recovery can still see that seal.
        try (var statement = conn.prepareStatement("""
                SELECT page_content::text FROM compaction_pages WHERE run_id=? ORDER BY page_ordinal DESC LIMIT 1
                """)) {
            statement.setObject(1, plan.run().runId());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return false;
                var issued = CompactionPlanPageCodec.fromJson(rows.getString(1));
                return plan.equals(issued.cursor().plan()) && issued.next().isEmpty();
            }
        }
    }

    private static boolean preparedTerminal(Connection conn, CompactionPlan plan) throws SQLException {
        try (var statement = conn.prepareStatement(TERMINAL)) {
            statement.setObject(1, plan.run().runId());
            statement.setString(2, plan.identity().admissionSha256());
            try (var rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    private static Optional<CompactionPlanPage> loadAny(Connection conn, CompactionPlanPage.Cursor cursor)
            throws SQLException {
        UUID runId = cursor.plan().run().runId();
        try (var statement = conn.prepareStatement(LOAD_ANY)) {
            statement.setObject(1, runId);
            statement.setLong(2, cursor.ordinal());
            statement.setObject(3, runId);
            statement.setLong(4, cursor.ordinal());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var result = CompactionPlanPageCodec.fromJson(rows.getString(1));
                if (rows.next()) {
                    throw TableControlException.staleWrite("Compaction page has duplicate preparation and issuance");
                }
                return Optional.of(result);
            }
        }
    }

    // Each side reads only its newest row. An issued page may already have
    // consumed the matching prepared row, so both stores count as one chain.
    private static Optional<CompactionPlanPage> loadTail(Connection conn, UUID runId) throws SQLException {
        try (var statement = conn.prepareStatement(LOAD_TAIL)) {
            statement.setObject(1, runId);
            statement.setObject(2, runId);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                var page = CompactionPlanPageCodec.fromJson(rows.getString(1));
                long ordinal = rows.getLong(2);
                if (ordinal != page.cursor().ordinal() || (rows.next() && rows.getLong(2) == ordinal)) {
                    throw TableControlException.staleWrite("Original compaction preparation has a conflicting tail");
                }
                return Optional.of(page);
            }
        }
    }

    static void requireExtension(CompactionPlanPage.Cursor requested, Optional<CompactionPlanPage> tail) {
        if (tail.isEmpty()) {
            if (requested.equals(CompactionPlanPage.Cursor.start(requested.plan()))) return;
        } else {
            var before = tail.orElseThrow();
            if (requested.plan().equals(before.cursor().plan())
                    && before.next().filter(requested::equals).isPresent()) return;
        }
        throw TableControlException.staleWrite("Compaction preparation must extend its exact durable cursor chain");
    }

    /** Shared exact run admission under the row lock used by all page writes. */
    static void requireOriginalRunningRun(Connection conn, ConnectorMaintenanceRun original)
            throws SQLException {
        try (var lock = conn.prepareStatement("""
                SELECT table_id,operation,state,version_before,details->>'lease_holder' AS holder,
                       details->>'lease_epoch' AS epoch, details->>'compaction_execution' AS execution
                FROM table_control_maintenance_run WHERE run_id=? FOR UPDATE
                """)) {
            lock.setObject(1, original.runId());
            try (var rows = lock.executeQuery()) {
                if (!rows.next() || !MaintenanceRunState.RUNNING.name().equals(rows.getString("state"))
                        || !original.tableId().equals(rows.getObject("table_id", UUID.class))
                        || !original.versionBefore().equals(rows.getString("version_before"))
                        || MaintenanceOperation.parse(rows.getString("operation"))
                                .filter(MaintenanceOperation::isCompaction).isEmpty()
                        || !matchesAdmittedLease(original, rows.getString("holder"), rows.getString("epoch"))) {
                    throw TableControlException.staleWrite(
                            "Compaction page requires its original running table, source and lease admission");
                }
                if ("WORKER".equals(rows.getString("execution"))) {
                    JdbcWorkerCompactionFence.requireCurrent(conn, original);
                }
            }
        }
    }

    private static boolean matchesAdmittedLease(ConnectorMaintenanceRun original, String holder, String epoch) {
        // Existing unqualified runs may have neither field. A recorded admission
        // is exact, and a partly recorded lease is never a matching admission.
        return holder == null && epoch == null
                || original.holder().equals(holder) && Long.toString(original.epoch()).equals(epoch);
    }

    private void requirePlan(CompactionPlanPage.Cursor cursor) {
        if (!plan.equals(cursor.plan())) {
            throw TableControlException.staleWrite("Prepared compaction page differs from its original plan");
        }
    }

    private static void requireSamePage(CompactionPlanPage expected, CompactionPlanPage actual) {
        if (!expected.equals(actual)) {
            throw TableControlException.staleWrite("Compaction preparation differs from its original durable page");
        }
    }

    private <T> T transaction(Operation<T> operation) {
        try (var conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                T result = operation.run(conn);
                conn.commit();
                return result;
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(conn, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new TableControlException("Original compaction plan metadata operation failed", failure);
        }
    }

    @FunctionalInterface
    private interface Operation<T> {
        T run(Connection conn) throws SQLException;
    }
}
