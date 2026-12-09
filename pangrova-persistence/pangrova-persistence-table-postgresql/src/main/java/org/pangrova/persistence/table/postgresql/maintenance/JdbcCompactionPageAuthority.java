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

    // Transfer the potentially large page document exactly once, followed by its ordered bounded
    // group rows. A flat join would repeat the complete page document for every attempt.
    private static final String LOAD_STATE = """
            WITH target_page AS MATERIALIZED (
                SELECT run_id,page_ordinal,page_content,settled_at
                FROM compaction_pages WHERE run_id=? AND page_ordinal=?
            )
            SELECT 0 AS row_kind, p.page_content::text AS page_content,
                p.settled_at IS NOT NULL AS page_settled, NULL::bigint AS group_ordinal,
                NULL::uuid AS attempt_id, NULL::text AS receipt_reference,
                NULL::text AS output_inventory_sha256, NULL::int AS output_file_count,
                NULL::bigint AS output_bytes
            FROM target_page p
            UNION ALL
            SELECT 1, NULL::text, NULL::boolean, g.group_ordinal, g.attempt_id,
                g.receipt_reference, g.output_inventory_sha256::text, g.output_file_count, g.output_bytes
            FROM target_page p JOIN compaction_group_attempts g
                ON (g.run_id,g.page_ordinal)=(p.run_id,p.page_ordinal)
            ORDER BY row_kind, group_ordinal
            """;

    // The run row is locked before issuing or settling, so this bounded
    // index-backed tail observation cannot race a different page admission.
    private static final String LOAD_TAIL = """
            SELECT page_content::text AS page_content, settled_at IS NOT NULL AS settled
            FROM compaction_pages WHERE run_id=? ORDER BY page_ordinal DESC LIMIT 1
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
    public Optional<PlanPreparation> planPreparation(CompactionPlan plan) {
        return Optional.of(new JdbcCompactionPreparedPlan(dataSource, plan));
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
                requireSettledPredecessor(conn, runId, page.cursor());
                boolean prepared = JdbcCompactionPreparedPlan.requireIssuance(conn, page);
                insertPage(conn, page);
                List<CompactionStage.Attempt> attempts = new ArrayList<>(page.groups().size());
                for (var group : page.groups()) {
                    UUID attemptId = UUID.randomUUID();
                    var attempt = new CompactionStage.Attempt(page.cursor().plan(), group, attemptId);
                    insertAttempt(conn, runId, pageOrdinal, attempt);
                    attempts.add(attempt);
                }
                if (prepared) JdbcCompactionPreparedPlan.consume(conn, page);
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

    private static void requireSettledPredecessor(Connection conn, UUID runId,
            CompactionPlanPage.Cursor requested) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(LOAD_TAIL)) {
            ps.setObject(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    if (requested.ordinal() != 0) {
                        throw TableControlException.staleWrite("Compaction issuance must start at its original cursor");
                    }
                    return;
                }
                var predecessor = CompactionPlanPageCodec.fromJson(rs.getString("page_content"));
                if (!rs.getBoolean("settled")
                        || predecessor.next().filter(requested::equals).isEmpty()) {
                    throw TableControlException.staleWrite(
                            "Compaction issuance requires the exact settled predecessor cursor");
                }
            }
        }
    }

    private static Optional<State> loadState(Connection conn, UUID runId, long pageOrdinal) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(LOAD_STATE)) {
            ps.setObject(1, runId);
            ps.setLong(2, pageOrdinal);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                var page = CompactionPlanPageCodec.fromJson(rs.getString("page_content"));
                boolean settled = rs.getBoolean("page_settled");
                var groups = page.groups();
                var attempts = new ArrayList<CompactionStage.Attempt>(groups.size());
                var receipts = new ArrayList<CompactionStage.Receipt>(settled ? groups.size() : 0);
                while (rs.next()) {
                    long ordinal = rs.getLong("group_ordinal");
                    // The persisted page and SQL rows both use canonical group order. No per-group
                    // linear search or duplicate receipt/attempt query is needed on replay.
                    int index = attempts.size();
                    if (index >= groups.size() || groups.get(index).ordinal() != ordinal) {
                        throw new IllegalStateException("Persisted compaction group ordinal differs from page: "
                                + ordinal);
                    }
                    var attempt = CompactionPlanPageCodec.reconstructAttempt(page.cursor().plan(),
                            groups.get(index), rs.getObject("attempt_id", UUID.class));
                    attempts.add(attempt);
                    if (settled) receipts.add(readReceipt(rs, attempt));
                }
                return Optional.of(new State(new Issued(page, attempts),
                        settled ? Optional.of(receipts) : Optional.empty()));
            }
        }
    }

    private static CompactionStage.Receipt readReceipt(ResultSet rs, CompactionStage.Attempt attempt)
            throws SQLException {
        String reference = rs.getString("receipt_reference");
        if (reference == null) throw new IllegalStateException("Settled page lacks its receipts");
        return CompactionPlanPageCodec.reconstructReceipt(attempt,
                rs.getString("output_inventory_sha256"), reference,
                rs.getInt("output_file_count"), rs.getLong("output_bytes"));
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

}
