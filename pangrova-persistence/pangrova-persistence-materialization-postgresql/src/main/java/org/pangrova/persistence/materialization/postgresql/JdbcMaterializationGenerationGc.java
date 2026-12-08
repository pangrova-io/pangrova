package org.pangrova.persistence.materialization.postgresql;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.persistence.materialization.api.lifecycle.GenerationGcPage;

/** Durable metadata sweep for the existing generation garbage collector. */
final class JdbcMaterializationGenerationGc {

    private static final String SCAN_STATES = "state IN ('RETIRED','CANDIDATE','COMMITTED','QUARANTINED')";
    private final JdbcMaterializationSql jdbc;

    JdbcMaterializationGenerationGc(JdbcMaterializationSql jdbc) {
        this.jdbc = jdbc;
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
