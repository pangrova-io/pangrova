package org.pangrova.persistence.materialization.postgresql;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.materialization.api.domain.GcLedgerEntry;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.enums.GcDecision;
import org.pangrova.materialization.api.enums.GcState;
import org.pangrova.materialization.api.enums.GenerationState;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.persistence.materialization.api.lifecycle.GenerationGcPage;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Durable metadata sweep for the existing generation garbage collector. */
final class JdbcMaterializationGenerationGc {

    private static final String SCAN_STATES = "state IN ('RETIRED','CANDIDATE','COMMITTED','QUARANTINED')";
    private final JdbcMaterializationSql jdbc;

    JdbcMaterializationGenerationGc(JdbcMaterializationSql jdbc) {
        this.jdbc = jdbc;
    }

    Optional<GcLedgerEntry> begin(Generation generation, GcLedgerEntry proposed) {
        if (!generation.id().equals(proposed.generation())
                || proposed.decision() != GcDecision.COLLECT || proposed.state() != GcState.PENDING
                || !generation.state().canTransitionTo(GenerationState.COLLECTED)) {
            throw new IllegalArgumentException("GC requires a pending collection for the observed generation");
        }
        return jdbc.inTransaction("beginGenerationGcDecision", connection -> {
            // Serialize admission on the existing generation row. Physical drop
            // still needs the repository's independent under-lock eligibility check.
            try (var lock = connection.prepareStatement("""
                    SELECT state FROM materialization.generations WHERE generation_id=? FOR UPDATE
                    """)) {
                lock.setObject(1, generation.id().value());
                try (var rows = lock.executeQuery()) {
                    if (!rows.next() || !generation.state().name().equals(rows.getString(1))) {
                        return Optional.empty();
                    }
                }
            }
            var original = findPending(connection, proposed);
            return original.isPresent() ? original : Optional.of(insertPending(connection, proposed));
        });
    }

    private static Optional<GcLedgerEntry> findPending(Connection connection, GcLedgerEntry proposed)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT entry_id, created_at, updated_at FROM materialization.gc_ledger
                WHERE generation_id=? AND decision='COLLECT' AND state='PENDING' AND evidence=?
                ORDER BY created_at, entry_id LIMIT 1
                """)) {
            statement.setObject(1, proposed.generation().value());
            statement.setString(2, proposed.evidence());
            try (var rows = statement.executeQuery()) {
                return rows.next() ? Optional.of(pending(proposed, rows)) : Optional.empty();
            }
        }
    }

    private static GcLedgerEntry insertPending(Connection connection, GcLedgerEntry proposed)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                INSERT INTO materialization.gc_ledger
                    (entry_id, generation_id, decision, evidence, state, created_at, updated_at)
                VALUES (?,?,'COLLECT',?,'PENDING',?,?)
                RETURNING entry_id, created_at, updated_at
                """)) {
            statement.setObject(1, proposed.entryId());
            statement.setObject(2, proposed.generation().value());
            statement.setString(3, proposed.evidence());
            setInstant(statement, 4, proposed.createdAt());
            setInstant(statement, 5, proposed.updatedAt());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new IllegalStateException("GC collection decision was not persisted");
                return pending(proposed, rows);
            }
        }
    }

    private static GcLedgerEntry pending(GcLedgerEntry proposed, ResultSet rows) throws SQLException {
        return new GcLedgerEntry(rows.getObject("entry_id", UUID.class), proposed.generation(),
                proposed.decision(), proposed.evidence(), GcState.PENDING,
                getInstant(rows, "created_at"), getInstant(rows, "updated_at"));
    }

    static boolean lockPending(Connection connection, GcLedgerEntry entry) throws SQLException {
        if (entry.state() != GcState.PENDING || entry.decision() != GcDecision.COLLECT) return false;
        try (var statement = connection.prepareStatement("""
                SELECT entry_id FROM materialization.gc_ledger
                WHERE entry_id=? AND generation_id=? AND decision='COLLECT' AND state='PENDING' AND evidence=?
                FOR UPDATE
                """)) {
            statement.setObject(1, entry.entryId());
            statement.setObject(2, entry.generation().value());
            statement.setString(3, entry.evidence());
            try (var rows = statement.executeQuery()) {
                return rows.next();
            }
        }
    }

    GenerationGcPage scan(Instant now, Instant eligibleBefore, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be positive");
        }
        var cursor = jdbc.queryOne("readGenerationGcCursor", """
                SELECT revision, last_generation_id, upper_generation_id
                FROM materialization.generation_gc_cursor WHERE singleton
                """, statement -> { }, result -> new Cursor(result.getLong(1),
                        optionalId(result, "last_generation_id"), optionalId(result, "upper_generation_id")))
                .orElseThrow(() -> new IllegalStateException("Generation GC cursor is missing"));
        Optional<GenerationId> upper = cursor.upper().or(() -> jdbc.queryOne("generationGcUpper", """
                SELECT generation_id FROM materialization.generations WHERE
                """ + SCAN_STATES + " ORDER BY generation_id DESC LIMIT 1", statement -> { }, result ->
                new GenerationId(result.getObject("generation_id", UUID.class))));
        if (upper.isEmpty()) {
            return new GenerationGcPage(cursor.revision(), upper, cursor.last(), 0, List.of(), true);
        }

        String lower = cursor.last().isPresent() ? " AND generation_id > ?" : "";
        String sql = """
                WITH scan AS MATERIALIZED (
                    SELECT generation_id FROM materialization.generations WHERE
                """ + SCAN_STATES + lower + """
                     AND generation_id <= ? ORDER BY generation_id LIMIT ?
                ), eligible AS MATERIALIZED (
                    SELECT
                """ + JdbcMaterializationRows.GENERATION_COLUMNS + """
                     FROM scan JOIN materialization.generations g USING (generation_id)
                     JOIN materialization.attempts a ON a.attempt_id=g.producing_attempt_id
                     LEFT JOIN materialization.commit_evidence e ON e.attempt_id=g.producing_attempt_id
                """ + JdbcMaterializationQueries.GENERATION_GC_ELIGIBILITY + """
                ) SELECT scan.generation_id AS scanned_generation_id, eligible.*
                FROM scan LEFT JOIN eligible USING (generation_id) ORDER BY scan.generation_id
                """;
        var rows = jdbc.queryList("scanGenerationGcPage", sql, statement -> {
            int parameter = 1;
            if (cursor.last().isPresent()) {
                statement.setObject(parameter++, cursor.last().orElseThrow().value());
            }
            statement.setObject(parameter++, upper.orElseThrow().value());
            statement.setInt(parameter++, limit);
            JdbcMaterializationQueries.bindGenerationGcEligibility(statement, parameter, now, eligibleBefore);
        }, result -> new Row(new GenerationId(result.getObject("scanned_generation_id", UUID.class)),
                optionalId(result, "generation_id").isPresent()
                        ? Optional.of(JdbcMaterializationRows.mapGeneration(result)) : Optional.empty()));
        var last = rows.isEmpty() ? cursor.last() : Optional.of(rows.get(rows.size() - 1).id());
        return new GenerationGcPage(cursor.revision(), upper, last, rows.size(),
                rows.stream().flatMap(row -> row.candidate().stream()).toList(),
                rows.size() < limit || last.equals(upper));
    }

    boolean complete(GenerationGcPage page) {
        return jdbc.inTransaction("completeGenerationGcPage", connection -> {
            try (var statement = connection.prepareStatement("""
                    UPDATE materialization.generation_gc_cursor
                    SET revision=revision+1, last_generation_id=?, upper_generation_id=?
                    WHERE singleton AND revision=?
                    """)) {
                statement.setObject(1, page.exhausted() ? null : page.lastVisited().orElseThrow().value());
                statement.setObject(2, page.exhausted() ? null : page.upper().orElseThrow().value());
                statement.setLong(3, page.revision());
                return statement.executeUpdate() == 1;
            }
        });
    }

    private static Optional<GenerationId> optionalId(ResultSet result, String column) throws SQLException {
        return Optional.ofNullable(result.getObject(column, UUID.class)).map(GenerationId::new);
    }

    private record Cursor(long revision, Optional<GenerationId> last, Optional<GenerationId> upper) { }

    private record Row(GenerationId id, Optional<Generation> candidate) { }
}
