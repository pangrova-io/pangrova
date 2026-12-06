package org.pangrova.persistence.table.postgresql.maintenance;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
import org.pangrova.table.api.enums.MaintenanceRunState;
import org.pangrova.table.api.exception.TableControlException;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * PostgreSQL-backed compaction page authority. Each page and its group attempts are persisted
 * atomically within a single transaction. Settlement requires all attempts to be durably drained
 * with matching receipts before the page is marked complete.
 *
 * <p>The database schema enforces immutability of page content and attempt issuance through
 * triggers; this store only adds settlement fields after all workers are durably drained.</p>
 */
@ThreadSafe
public final class JdbcCompactionPageAuthority implements CompactionPageAuthority {

    private static final String LOAD_PAGE = """
            SELECT page_content, settled_at
            FROM compaction_pages WHERE run_id=? AND page_ordinal=?
            """;

    private static final String LOAD_ATTEMPTS = """
            SELECT group_ordinal, attempt_id, input_inventory_sha256, input_reference,
                   receipt_reference, output_inventory_sha256, output_file_count, output_bytes
            FROM compaction_group_attempts
            WHERE run_id=? AND page_ordinal=?
            ORDER BY group_ordinal
            """;

    private static final String INSERT_PAGE = """
            INSERT INTO compaction_pages (run_id, page_ordinal, plan_fingerprint, cursor_token,
                    page_content, group_count) VALUES (?,?,?,?,?,?)
            ON CONFLICT (run_id, page_ordinal) DO NOTHING
            """;

    private static final String INSERT_ATTEMPT = """
            INSERT INTO compaction_group_attempts (run_id, page_ordinal, group_ordinal, attempt_id,
                    worker_holder, worker_epoch, input_inventory_sha256, input_reference)
            VALUES (?,?,?,?,?,?,?,?)
            ON CONFLICT (run_id, page_ordinal, group_ordinal) DO NOTHING
            """;

    private static final String SETTLE_ATTEMPT = """
            UPDATE compaction_group_attempts
            SET receipt_reference=?, output_inventory_sha256=?, output_file_count=?,
                output_bytes=?, settled_at=clock_timestamp()
            WHERE run_id=? AND page_ordinal=? AND group_ordinal=?
              AND attempt_id=? AND settled_at IS NULL
            """;

    private static final String SETTLE_PAGE = """
            UPDATE compaction_pages SET settled_at=clock_timestamp()
            WHERE run_id=? AND page_ordinal=? AND settled_at IS NULL
            """;

    private static final String VERIFY_RUN_RUNNING = """
            SELECT state FROM table_control_maintenance_run WHERE run_id=? FOR UPDATE
            """;

    private final DataSource dataSource;

    public JdbcCompactionPageAuthority(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    @Override
    public Optional<State> load(CompactionPlanPage.Cursor cursor) {
        UUID runId = cursor.plan().run().runId();
        long pageOrdinal = cursor.ordinal();
        try (Connection conn = dataSource.getConnection()) {
            conn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            conn.setAutoCommit(false);
            try {
                var state = loadState(conn, runId, pageOrdinal);
                if (state.isPresent() && !cursor.equals(state.orElseThrow().issued().page().cursor())) {
                    throw TableControlException.staleWrite(
                            "Persisted compaction page cursor differs from the requested cursor");
                }
                conn.commit();
                return state;
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(conn, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new TableControlException("Failed to load compaction page run=" + runId
                    + " page=" + pageOrdinal, failure);
        }
    }

    @Override
    public State issue(CompactionPlanPage page) {
        UUID runId = page.cursor().plan().run().runId();
        long pageOrdinal = page.cursor().ordinal();
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                requireRunningRun(conn, runId);
                var previous = loadState(conn, runId, pageOrdinal);
                if (previous.isPresent()) {
                    State state = previous.orElseThrow();
                    if (!state.issued().page().equals(page)) {
                        throw TableControlException.staleWrite(
                                "Compaction page replay differs from persisted issuance");
                    }
                    conn.commit();
                    return state;
                }
                insertPage(conn, page);
                List<CompactionStage.Attempt> attempts = new ArrayList<>(page.groups().size());
                for (var group : page.groups()) {
                    UUID attemptId = UUID.randomUUID();
                    var attempt = new CompactionStage.Attempt(page.cursor().plan(), group, attemptId);
                    insertAttempt(conn, runId, pageOrdinal, attempt);
                    attempts.add(attempt);
                }
                conn.commit();
                var immutableAttempts = List.copyOf(attempts);
                return new State(new Issued(page, immutableAttempts), Optional.empty());
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(conn, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new TableControlException("Failed to issue compaction page run=" + runId
                    + " page=" + pageOrdinal, failure);
        }
    }

    @Override
    public State settleAfterDrains(Issued issued, List<CompactionStage.Receipt> receipts) {
        var page = issued.page();
        var attempts = issued.attempts();
        UUID runId = page.cursor().plan().run().runId();
        long pageOrdinal = page.cursor().ordinal();
        var canonical = page.verifyStaged(attempts, receipts);
        try (Connection conn = dataSource.getConnection()) {
            conn.setAutoCommit(false);
            try {
                requireRunningRun(conn, runId);
                State current = loadState(conn, runId, pageOrdinal).orElseThrow(() ->
                        TableControlException.staleWrite("Compaction page has not been issued"));
                if (!current.issued().equals(issued)) {
                    throw TableControlException.staleWrite("Compaction settlement differs from persisted issuance");
                }
                if (current.settled().isPresent()) {
                    if (!current.settled().orElseThrow().equals(canonical)) {
                        throw TableControlException.staleWrite(
                                "Compaction settlement replay differs from persisted receipts");
                    }
                    conn.commit();
                    return current;
                }
                for (int i = 0; i < attempts.size(); i++) {
                    var attempt = attempts.get(i);
                    var receipt = canonical.get(i);
                    settleAttempt(conn, runId, pageOrdinal, attempt, receipt);
                }
                settlePage(conn, runId, pageOrdinal);
                conn.commit();
                return new State(issued, Optional.of(canonical));
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(conn, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new TableControlException("Failed to settle compaction page run=" + runId
                    + " page=" + pageOrdinal, failure);
        }
    }

    private static void requireRunningRun(Connection conn, UUID runId) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(VERIFY_RUN_RUNNING)) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    throw TableControlException.staleWrite("Compaction run not found: " + runId);
                }
                if (!MaintenanceRunState.RUNNING.name().equals(rs.getString("state"))) {
                    throw TableControlException.staleWrite(
                            "Compaction page requires a running maintenance lease: " + runId);
                }
            }
        }
    }

    private record StoredPage(CompactionPlanPage page, boolean settled) {
    }

    private static Optional<State> loadState(Connection conn, UUID runId, long pageOrdinal) throws SQLException {
        var stored = loadPage(conn, runId, pageOrdinal);
        if (stored == null) {
            return Optional.empty();
        }
        List<CompactionStage.Attempt> attempts = loadAttempts(conn, stored.page());
        Optional<List<CompactionStage.Receipt>> settled = stored.settled()
                ? loadSettledReceipts(conn, stored.page(), attempts) : Optional.empty();
        if (stored.settled() && settled.isEmpty()) {
            throw new IllegalStateException("Settled page lacks its receipts");
        }
        return Optional.of(new State(new Issued(stored.page(), attempts), settled));
    }

    private static StoredPage loadPage(Connection conn, UUID runId, long pageOrdinal)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(LOAD_PAGE)) {
            ps.setObject(1, runId);
            ps.setLong(2, pageOrdinal);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new StoredPage(CompactionPlanPageCodec.fromJson(rs.getString("page_content")),
                        rs.getTimestamp("settled_at") != null);
            }
        }
    }

    private static List<CompactionStage.Attempt> loadAttempts(Connection conn, CompactionPlanPage page)
            throws SQLException {
        var plan = page.cursor().plan();
        try (PreparedStatement ps = conn.prepareStatement(LOAD_ATTEMPTS)) {
            ps.setObject(1, plan.run().runId());
            ps.setLong(2, page.cursor().ordinal());
            try (ResultSet rs = ps.executeQuery()) {
                var attempts = new ArrayList<CompactionStage.Attempt>();
                while (rs.next()) {
                    long groupOrdinal = rs.getLong("group_ordinal");
                    var group = findGroup(page, groupOrdinal);
                    UUID attemptId = rs.getObject("attempt_id", UUID.class);
                    attempts.add(CompactionPlanPageCodec.reconstructAttempt(plan, group, attemptId));
                }
                return attempts;
            }
        }
    }

    private static Optional<List<CompactionStage.Receipt>> loadSettledReceipts(Connection conn,
            CompactionPlanPage page, List<CompactionStage.Attempt> attempts) throws SQLException {
        if (attempts.isEmpty()) {
            return Optional.of(List.of());
        }
        var plan = page.cursor().plan();
        try (PreparedStatement ps = conn.prepareStatement(LOAD_ATTEMPTS)) {
            ps.setObject(1, plan.run().runId());
            ps.setLong(2, page.cursor().ordinal());
            try (ResultSet rs = ps.executeQuery()) {
                var receipts = new ArrayList<CompactionStage.Receipt>();
                while (rs.next()) {
                    String receiptRef = rs.getString("receipt_reference");
                    if (receiptRef == null) {
                        return Optional.empty();
                    }
                    long groupOrdinal = rs.getLong("group_ordinal");
                    var group = findGroup(page, groupOrdinal);
                    UUID attemptId = rs.getObject("attempt_id", UUID.class);
                    var attempt = CompactionPlanPageCodec.reconstructAttempt(plan, group, attemptId);
                    receipts.add(CompactionPlanPageCodec.reconstructReceipt(attempt,
                            rs.getString("output_inventory_sha256"), receiptRef,
                            rs.getInt("output_file_count"), rs.getLong("output_bytes")));
                }
                return Optional.of(receipts);
            }
        }
    }

    private static void insertPage(Connection conn, CompactionPlanPage page) throws SQLException {
        String json = CompactionPlanPageCodec.toJson(page);
        var plan = page.cursor().plan();
        try (PreparedStatement ps = conn.prepareStatement(INSERT_PAGE)) {
            ps.setObject(1, plan.run().runId());
            ps.setLong(2, page.cursor().ordinal());
            ps.setString(3, plan.fingerprint());
            // The first ordinal has no provider continuation token; page_content retains that absence.
            // The non-empty SQL diagnostic column encodes the start separately from continuations.
            ps.setString(4, page.cursor().token().orElse("<start>"));
            JdbcOperations.setJson(ps, 5, json);
            ps.setInt(6, page.groups().size());
            if (ps.executeUpdate() != 1) {
                throw TableControlException.staleWrite("Compaction page already exists: run="
                        + plan.run().runId() + " page=" + page.cursor().ordinal());
            }
        }
    }

    private static void insertAttempt(Connection conn, UUID runId, long pageOrdinal,
            CompactionStage.Attempt attempt) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(INSERT_ATTEMPT)) {
            ps.setObject(1, runId);
            ps.setLong(2, pageOrdinal);
            ps.setLong(3, attempt.group().ordinal());
            ps.setObject(4, attempt.attemptId());
            ps.setString(5, attempt.plan().run().holder());
            ps.setLong(6, attempt.plan().run().epoch());
            ps.setString(7, attempt.group().inputInventorySha256());
            ps.setString(8, attempt.group().inputReference());
            if (ps.executeUpdate() != 1) {
                throw TableControlException.staleWrite("Compaction group attempt already exists: run="
                        + runId + " page=" + pageOrdinal + " group=" + attempt.group().ordinal());
            }
        }
    }

    private static void settleAttempt(Connection conn, UUID runId, long pageOrdinal,
            CompactionStage.Attempt attempt, CompactionStage.Receipt receipt) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SETTLE_ATTEMPT)) {
            ps.setString(1, receipt.receiptReference());
            ps.setString(2, receipt.outputInventorySha256());
            ps.setInt(3, receipt.outputFiles());
            ps.setLong(4, receipt.outputBytes());
            ps.setObject(5, runId);
            ps.setLong(6, pageOrdinal);
            ps.setLong(7, attempt.group().ordinal());
            ps.setObject(8, attempt.attemptId());
            if (ps.executeUpdate() != 1) {
                throw TableControlException.staleWrite("Compaction attempt settlement differs: run="
                        + runId + " page=" + pageOrdinal + " group=" + attempt.group().ordinal());
            }
        }
    }

    private static void settlePage(Connection conn, UUID runId, long pageOrdinal) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(SETTLE_PAGE)) {
            ps.setObject(1, runId);
            ps.setLong(2, pageOrdinal);
            if (ps.executeUpdate() != 1) {
                throw TableControlException.staleWrite("Compaction page already settled: run="
                        + runId + " page=" + pageOrdinal);
            }
        }
    }

    private static CompactionPlan.Group findGroup(CompactionPlanPage page, long ordinal) {
        for (var group : page.groups()) {
            if (group.ordinal() == ordinal) {
                return group;
            }
        }
        throw new IllegalStateException("Persisted compaction group ordinal not found in page: " + ordinal);
    }
}
