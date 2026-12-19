package org.pangrova.persistence.table.postgresql.maintenance;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.persistence.jdbc.operation.JdbcOperations;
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
    private static final String STATE_ROWS = """
            SELECT p.page_ordinal, 0 AS row_kind, p.page_content::text AS page_content,
                p.settled_at IS NOT NULL AS page_settled, NULL::bigint AS group_ordinal,
                NULL::uuid AS attempt_id, NULL::text AS receipt_reference,
                NULL::text AS output_inventory_sha256, NULL::int AS output_file_count,
                NULL::bigint AS output_bytes
            FROM target_pages p
            UNION ALL
            SELECT p.page_ordinal, 1, NULL::text, NULL::boolean, g.group_ordinal, g.attempt_id,
                g.receipt_reference, g.output_inventory_sha256::text, g.output_file_count, g.output_bytes
            FROM target_pages p JOIN compaction_group_attempts g
                ON (g.run_id,g.page_ordinal)=(p.run_id,p.page_ordinal)
            ORDER BY page_ordinal, row_kind, group_ordinal
            """;
    private static final String LOAD_STATE = """
            WITH target_pages AS MATERIALIZED (
                SELECT run_id,page_ordinal,page_content,settled_at
                FROM compaction_pages WHERE run_id=? AND page_ordinal=?
            )
            """ + STATE_ROWS;
    private static final String LOAD_WINDOW = """
            WITH target_pages AS MATERIALIZED (
                SELECT run_id,page_ordinal,page_content,settled_at
                FROM compaction_pages WHERE run_id=? AND page_ordinal>=?
                ORDER BY page_ordinal LIMIT ?
            )
            """ + STATE_ROWS;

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

    /** The connection and its consistent read snapshot are closed before any SDK publication callback. */
    @Override
    public List<State> loadWindow(CompactionPlanPage.Cursor first, int maxPages) {
        int limit = CompactionPageAuthority.windowPageLimit(first, maxPages);
        if (limit == 1) return load(first).map(List::of).orElseGet(List::of);
        UUID runId = first.plan().run().runId();
        try (Connection conn = dataSource.getConnection()) {
            conn.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            conn.setAutoCommit(false);
            try {
                var states = loadWindow(conn, runId, first.ordinal(), limit);
                var expected = Optional.of(first);
                for (var state : states) {
                    var page = state.issued().page();
                    if (!expected.equals(Optional.of(page.cursor()))) {
                        throw TableControlException.staleWrite(
                                "Persisted compaction page cursor differs from the requested cursor");
                    }
                    expected = page.next();
                }
                conn.commit();
                return states;
            } catch (SQLException | RuntimeException failure) {
                JdbcOperations.rollbackAfterFailure(conn, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new TableControlException("Failed to load compaction page window run=" + runId
                    + " page=" + first.ordinal(), failure);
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
                JdbcCompactionPreparedPlan.requireOriginalRunningRun(conn, page.cursor().plan().run());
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
                JdbcCompactionPreparedPlan.requireOriginalRunningRun(conn, page.cursor().plan().run());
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
                persistSettlement(conn, issued, canonical);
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

    private static void persistSettlement(Connection c, Issued issued, List<CompactionStage.Receipt> canonical)
            throws SQLException {
        var cursor = issued.page().cursor();
        var run = cursor.plan().run().runId();
        for (int i = 0; i < issued.attempts().size(); i++) {
            settleAttempt(c, run, cursor.ordinal(), issued.attempts().get(i), canonical.get(i));
        }
        settlePage(c, run, cursor.ordinal());
    }

    /** Resolves only durable original reports. A successor has no right to create or replace an attempt. */
    @FunctionalInterface
    public interface OriginalReport {
        CompactionStage.Receipt read(long page, CompactionStage.Attempt attempt);
    }

    /** The catalog admission has locked the run. Only an issued, completely drained final page may advance. */
    public static void settleIcebergTail(Connection c, ConnectorMaintenanceRun run, OriginalReport reports)
            throws SQLException {
        if (c.getAutoCommit()) throw new IllegalArgumentException("Recovery needs the publication transaction");
        try (var query = c.prepareStatement("""
                SELECT p.page_ordinal FROM compaction_pages p
                JOIN table_control_maintenance_run r ON r.run_id=p.run_id
                WHERE p.run_id=? AND p.settled_at IS NULL AND p.page_content->'next'='null'::jsonb
                  AND iceberg_compaction_successor_active(p.run_id)
                  AND NOT EXISTS (SELECT 1 FROM compaction_pages other WHERE other.run_id=p.run_id
                      AND other.page_ordinal<>p.page_ordinal AND other.settled_at IS NULL)
                  AND NOT EXISTS (SELECT 1 FROM compaction_group_attempts g
                      LEFT JOIN compaction_group_worker_issuances i USING (run_id,page_ordinal,group_ordinal)
                      WHERE g.run_id=p.run_id AND g.page_ordinal=p.page_ordinal AND (
                        i.drained_at IS NULL OR g.settled_at IS NOT NULL
                        OR i.issuance_event_id IS DISTINCT FROM g.attempt_id
                        OR i.coordinator_id IS DISTINCT FROM r.details->>'compaction_owner_id'
                        OR i.coordinator_incarnation IS DISTINCT FROM r.details->>'compaction_owner_incarnation'
                        OR i.coordinator_fencing_token::text IS DISTINCT FROM r.details->>'compaction_execution_fence'))
                FOR UPDATE OF p
                """)) {
            query.setObject(1, run.runId());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw TableControlException.staleWrite("Missing original drained Iceberg tail page");
                long ordinal = row.getLong(1);
                var state = loadState(c, run.runId(), ordinal).orElseThrow();
                var issued = state.issued();
                if (row.next() || state.settled().isPresent() || issued.attempts().isEmpty()
                        || !issued.page().cursor().plan().run().equals(run) || issued.page().next().isPresent()) {
                    throw TableControlException.staleWrite("Invalid original Iceberg final page");
                }
                var receipts = issued.attempts().stream().map(attempt -> reports.read(ordinal, attempt)).toList();
                persistSettlement(c, issued, issued.page().verifyStaged(issued.attempts(), receipts));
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
                var states = readStates(rs, 1);
                return states.isEmpty() ? Optional.empty() : Optional.of(states.get(0));
            }
        }
    }

    private static List<State> loadWindow(Connection conn, UUID runId, long pageOrdinal, int limit)
            throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(LOAD_WINDOW)) {
            ps.setObject(1, runId);
            ps.setLong(2, pageOrdinal);
            ps.setInt(3, limit);
            try (ResultSet rs = ps.executeQuery()) {
                return readStates(rs, limit);
            }
        }
    }

    /** Both point and window queries share the same ordered attempt/receipt reconstruction. */
    private static List<State> readStates(ResultSet rows, int limit) throws SQLException {
        var states = new ArrayList<State>(limit);
        LoadedPage current = null;
        while (rows.next()) {
            long ordinal = rows.getLong("page_ordinal");
            if (rows.getInt("row_kind") == 0) {
                if (current != null) states.add(current.state());
                if (states.size() >= limit) {
                    throw new IllegalStateException("Persisted compaction page count exceeds its read window");
                }
                current = new LoadedPage(CompactionPlanPageCodec.fromJson(rows.getString("page_content")),
                        rows.getBoolean("page_settled"));
                if (current.page.cursor().ordinal() != ordinal) {
                    throw new IllegalStateException("Persisted compaction page ordinal differs from its row");
                }
            } else {
                if (current == null || current.page.cursor().ordinal() != ordinal) {
                    throw new IllegalStateException("Persisted compaction group has no original page");
                }
                current.add(rows);
            }
        }
        if (current != null) states.add(current.state());
        return List.copyOf(states);
    }

    private static final class LoadedPage {
        private final CompactionPlanPage page;
        private final boolean settled;
        private final List<CompactionStage.Attempt> attempts;
        private final List<CompactionStage.Receipt> receipts;

        LoadedPage(CompactionPlanPage page, boolean settled) {
            this.page = page;
            this.settled = settled;
            attempts = new ArrayList<>(page.groups().size());
            receipts = new ArrayList<>(settled ? page.groups().size() : 0);
        }

        void add(ResultSet row) throws SQLException {
            long ordinal = row.getLong("group_ordinal");
            int index = attempts.size();
            var groups = page.groups();
            // The persisted page and SQL rows both use canonical group order.
            if (index >= groups.size() || groups.get(index).ordinal() != ordinal) {
                throw new IllegalStateException("Persisted compaction group ordinal differs from page: " + ordinal);
            }
            var attempt = CompactionPlanPageCodec.reconstructAttempt(page.cursor().plan(),
                    groups.get(index), row.getObject("attempt_id", UUID.class));
            attempts.add(attempt);
            if (settled) receipts.add(readReceipt(row, attempt));
        }

        State state() {
            return new State(new Issued(page, attempts), settled ? Optional.of(receipts) : Optional.empty());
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
