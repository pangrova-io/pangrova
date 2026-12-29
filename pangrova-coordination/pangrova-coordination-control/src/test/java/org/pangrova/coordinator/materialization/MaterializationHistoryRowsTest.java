package org.pangrova.coordinator.materialization;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.result.CoordinatorResultTestAccess;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.Dependency;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.DependencyKind;
import org.pangrova.materialization.api.enums.GcDecision;
import org.pangrova.materialization.api.enums.GcState;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.port.GcHistoryEntry;
import org.pangrova.materialization.api.port.RefreshHistoryEntry;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.types.enums.PangrovaType;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class MaterializationHistoryRowsTest {
    private static final long REVISION = 9_007_199_254_740_993L;
    private static final Instant CREATED = Instant.parse("2026-12-01T00:00:00Z");
    private static final Instant UPDATED = CREATED.plusSeconds(8);
    private static final MaterializationId UPSTREAM = MaterializationId.parse("tenant-a/lake.raw.input");
    private static final MaterializationId DOWNSTREAM = MaterializationId.parse("tenant-a/lake.raw.totals");

    private static final List<String> ATTEMPT_COLUMNS = List.of(
            "attempt_id", "object", "refresh_kind", "trigger", "state", "error_code",
            "definition_revision", "requesting", "definer", "created_at", "updated_at");
    private static final List<String> DEPENDENCY_COLUMNS = List.of(
            "downstream", "downstream_definition_revision", "upstream", "kind");
    private static final List<String> GC_COLUMNS = List.of(
            "object", "generation", "decision", "state", "evidence", "created_at", "updated_at");

    @Test
    void refreshHistoryKeepsItsBigintSchemaAcrossEmptyAndPopulatedResults() {
        var empty = MaterializationHistoryRows.attempts(List.of());
        assertSchema(empty, ATTEMPT_COLUMNS, "definition_revision");
        assertThat(empty.rows()).isEmpty();

        var preparing = attempt(new UUID(1, 2), AttemptState.PREPARING, Optional.empty());
        var failed = attempt(new UUID(1, 3), AttemptState.FAILED, Optional.of("FAILED_REFRESH"));
        var result = MaterializationHistoryRows.attempts(List.of(preparing, failed));
        assertSchema(result, ATTEMPT_COLUMNS, "definition_revision");
        assertThat(result.rows()).hasSize(2);
        for (var row : result.rows()) {
            assertThat(row.columnNames()).containsExactlyElementsOf(ATTEMPT_COLUMNS);
            assertThat(row.getRaw("definition_revision")).isExactlyInstanceOf(Long.class).isEqualTo(REVISION);
            assertThat(row.getString("object")).isEqualTo("lake.raw.totals");
            assertThat(row.getString("refresh_kind")).isEqualTo("FULL");
            assertThat(row.getString("trigger")).isEqualTo("MANUAL");
            assertThat(row.getString("requesting")).isEqualTo("bob");
            assertThat(row.getString("definer")).isEqualTo("alice");
            assertThat(row.getString("created_at")).isEqualTo(CREATED.toString());
            assertThat(row.getString("updated_at")).isEqualTo(UPDATED.toString());
        }
        assertThat(result.rows().get(0).getString("attempt_id")).isEqualTo(preparing.id().value().toString());
        assertThat(result.rows().get(0).getString("state")).isEqualTo("PREPARING");
        assertThat(result.rows().get(0).getRaw("error_code")).isEqualTo("");
        assertThat(result.rows().get(1).getString("attempt_id")).isEqualTo(failed.id().value().toString());
        assertThat(result.rows().get(1).getString("state")).isEqualTo("FAILED");
        assertThat(result.rows().get(1).getString("error_code")).isEqualTo("FAILED_REFRESH");
    }

    @Test
    void dependencyHistoryKeepsDirectionAndExactRevisionAcrossEmptyAndPopulatedResults() {
        var empty = MaterializationHistoryRows.dependencies(List.of());
        assertSchema(empty, DEPENDENCY_COLUMNS, "downstream_definition_revision");
        assertThat(empty.rows()).isEmpty();

        var result = MaterializationHistoryRows.dependencies(
                List.of(new Dependency(UPSTREAM, DOWNSTREAM, REVISION, DependencyKind.DIRECT)));
        assertSchema(result, DEPENDENCY_COLUMNS, "downstream_definition_revision");
        assertThat(result.rows()).singleElement().satisfies(row -> {
            assertThat(row.columnNames()).containsExactlyElementsOf(DEPENDENCY_COLUMNS);
            assertThat(row.getString("downstream")).isEqualTo("lake.raw.totals");
            assertThat(row.getRaw("downstream_definition_revision"))
                    .isExactlyInstanceOf(Long.class).isEqualTo(REVISION);
            assertThat(row.getString("upstream")).isEqualTo("lake.raw.input");
            assertThat(row.getString("kind")).isEqualTo("DIRECT");
        });
    }

    @Test
    void gcHistoryKeepsTextTypesAndOriginalEvidence() {
        var empty = MaterializationHistoryRows.gcHistory(List.of());
        assertSchema(empty, GC_COLUMNS, null);
        assertThat(empty.rows()).isEmpty();

        var generation = new GenerationId(new UUID(10, 20));
        var event = new GcHistoryEntry(DOWNSTREAM, new UUID(10, 30), generation, GcDecision.RETAIN,
                "still referenced", GcState.APPLIED, CREATED, UPDATED);
        var result = MaterializationHistoryRows.gcHistory(List.of(event));
        assertSchema(result, GC_COLUMNS, null);
        assertThat(result.rows()).singleElement().satisfies(row -> {
            assertThat(row.columnNames()).containsExactlyElementsOf(GC_COLUMNS);
            assertThat(row.getString("object")).isEqualTo("lake.raw.totals");
            assertThat(row.getString("generation")).isEqualTo(generation.value().toString());
            assertThat(row.getString("decision")).isEqualTo("RETAIN");
            assertThat(row.getString("state")).isEqualTo("APPLIED");
            assertThat(row.getString("evidence")).isEqualTo("still referenced");
            assertThat(row.getString("created_at")).isEqualTo(CREATED.toString());
            assertThat(row.getString("updated_at")).isEqualTo(UPDATED.toString());
        });
    }

    private static RefreshHistoryEntry attempt(UUID id, AttemptState state, Optional<String> error) {
        return new RefreshHistoryEntry(new AttemptId(id), DOWNSTREAM, RefreshKind.FULL,
                TriggerKind.MANUAL, state, error, REVISION, new Principal("bob"), new Principal("alice"),
                CREATED, UPDATED);
    }

    private static void assertSchema(StatementResult result, List<String> columns, String revisionColumn) {
        Map<String, PangrovaType> types = new LinkedHashMap<>();
        columns.forEach(column -> types.put(column,
                column.equals(revisionColumn) ? PangrovaType.BIGINT : PangrovaType.VARCHAR));
        assertThat(result.columnNames()).containsExactlyElementsOf(columns);
        assertThat(result.columnTypes()).containsExactlyInAnyOrderEntriesOf(types);
        assertThat(result.category()).isEqualTo(StatementCategory.SHOW);
        assertThat(result.mutatedTable()).isNull();
        CoordinatorResultTestAccess.withControlResult(result, root -> {
            assertThat(root.getSchema().getFields()).extracting(field -> field.getName())
                    .containsExactlyElementsOf(columns);
            assertThat(root.getSchema().getFields()).allSatisfy(field ->
                    assertThat(field.getType()).isEqualTo(field.getName().equals(revisionColumn)
                            ? new ArrowType.Int(64, true) : ArrowType.Utf8.INSTANCE));
            assertThat(root.getRowCount()).isEqualTo(result.rows().size());
            if (revisionColumn != null) {
                var revisions = (BigIntVector) root.getVector(revisionColumn);
                for (int index = 0; index < root.getRowCount(); index++) {
                    assertThat(revisions.get(index)).isEqualTo(REVISION);
                }
            }
        });
    }
}
