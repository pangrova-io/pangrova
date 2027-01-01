package org.pangrova.coordinator.materialization;

import org.pangrova.materialization.api.domain.Dependency;
import org.pangrova.materialization.api.port.GcHistoryEntry;
import org.pangrova.materialization.api.port.RefreshHistoryEntry;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Canonical SQL rows for materialization history facts already selected by the serving authority. */
public final class MaterializationHistoryRows {

    private static final List<String> ATTEMPT_COLUMNS = List.of(
            "attempt_id", "object", "refresh_kind", "trigger", "state", "error_code",
            "definition_revision", "requesting", "definer", "created_at", "updated_at");

    private static final List<String> DEPENDENCY_COLUMNS = List.of(
            "downstream", "downstream_definition_revision", "upstream", "kind");

    private static final List<String> GC_COLUMNS = List.of(
            "object", "generation", "decision", "state", "evidence",
            "created_at", "updated_at");

    private MaterializationHistoryRows() {}

    /** Render the authorized refresh events without altering their server-side order or bounds. */
    public static StatementResult attempts(List<RefreshHistoryEntry> entries) {
        return result(entries.stream().map(MaterializationHistoryRows::attemptRow).toList(), ATTEMPT_COLUMNS,
                Map.of("definition_revision", PangrovaType.BIGINT));
    }

    public static StatementResult dependencies(List<Dependency> entries) {
        return result(entries.stream().map(MaterializationHistoryRows::dependencyRow).toList(), DEPENDENCY_COLUMNS,
                Map.of("downstream_definition_revision", PangrovaType.BIGINT));
    }

    public static StatementResult gcHistory(List<GcHistoryEntry> entries) {
        return result(entries.stream().map(MaterializationHistoryRows::gcRow).toList(), GC_COLUMNS, Map.of());
    }

    private static StatementResult result(List<TypedRow> rows, List<String> columns,
            Map<String, PangrovaType> declared) {
        var types = new LinkedHashMap<String, PangrovaType>();
        for (String column : columns) {
            types.put(column, declared.getOrDefault(column, PangrovaType.VARCHAR));
        }
        return new StatementResult(rows, columns, null, StatementCategory.SHOW, types);
    }

    private static TypedRow attemptRow(RefreshHistoryEntry attempt) {
        return TypedRow.builder()
                .putString("attempt_id", attempt.id().value().toString())
                .putString("object", attempt.object().name().toString())
                .putString("refresh_kind", attempt.refreshKind().strategyId().value())
                .putString("trigger", attempt.trigger().name())
                .putString("state", attempt.state().stateName())
                .putString("error_code", attempt.errorCode().orElse(""))
                .putLong("definition_revision", attempt.definitionRevision())
                .putString("requesting", attempt.requesting().name())
                .putString("definer", attempt.definer().name())
                .putString("created_at", attempt.createdAt().toString())
                .putString("updated_at", attempt.updatedAt().toString())
                .build();
    }

    private static TypedRow dependencyRow(Dependency dependency) {
        return TypedRow.builder()
                .putString("downstream", dependency.downstream().name().toString())
                .putLong("downstream_definition_revision",
                        dependency.downstreamDefinitionRevision())
                .putString("upstream", dependency.upstream().name().toString())
                .putString("kind", dependency.kind().name())
                .build();
    }

    private static TypedRow gcRow(GcHistoryEntry entry) {
        return TypedRow.builder()
                .putString("object", entry.object().name().toString())
                .putString("generation", entry.generation().value().toString())
                .putString("decision", entry.decision().name())
                .putString("state", entry.state().name())
                .putString("evidence", entry.evidence())
                .putString("created_at", entry.createdAt().toString())
                .putString("updated_at", entry.updatedAt().toString())
                .build();
    }
}
