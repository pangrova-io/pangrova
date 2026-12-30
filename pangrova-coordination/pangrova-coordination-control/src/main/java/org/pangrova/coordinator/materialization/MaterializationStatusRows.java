package org.pangrova.coordinator.materialization;

import org.pangrova.coordinator.enums.MaterializationSourceFreshnessState;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.time.Instant;
import java.util.Optional;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.port.MaterializationStatus;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.value.TypedRow;

/** One explicit status result contract for SHOW and DESCRIBE across materialization kinds. */
final class MaterializationStatusRows {

    private static final List<String> COLUMNS = List.of(
            "tenant_id", "kind", "state", "object_revision", "definition_revision", "definer", "security_mode",
            "requested_refresh_mode", "requested_incremental_strategy",
            "active_attempt_id", "active_attempt_state", "active_attempt_trigger", "effective_refresh_kind",
            "active_attempt_definition_revision", "active_attempt_base_object_revision",
            "active_attempt_matches_current_revision",
            "published_generation", "published_definition_revision", "published_refresh_kind", "published_table",
            "published_at", "published_readable", "source_freshness", "source_observed_at",
            "schedule_state", "schedule_version", "target_lag",
            "next_due_at", "last_success_at", "consecutive_failures", "created_at", "updated_at");

    private static final Map<String, PangrovaType> TYPED_COLUMNS = Map.of(
            "object_revision", PangrovaType.BIGINT,
            "definition_revision", PangrovaType.BIGINT,
            "active_attempt_definition_revision", PangrovaType.BIGINT,
            "active_attempt_base_object_revision", PangrovaType.BIGINT,
            "active_attempt_matches_current_revision", PangrovaType.BOOLEAN,
            "published_definition_revision", PangrovaType.BIGINT,
            "published_readable", PangrovaType.BOOLEAN,
            "schedule_version", PangrovaType.BIGINT,
            "consecutive_failures", PangrovaType.INTEGER);

    private MaterializationStatusRows() { }

    static StatementResult result(String nameColumn, List<MaterializationStatus> statuses, StatementCategory category) {
        return result(nameColumn, statuses, category, MaterializationSourceFreshness.notObserved());
    }

    static StatementResult result(String nameColumn, List<MaterializationStatus> statuses, StatementCategory category,
            MaterializationSourceFreshness freshness) {
        return render(nameColumn, statuses.stream().map(View::of).toList(), category, freshness);
    }

    record Publication(GenerationId generation, long definitionRevision, RefreshKind kind,
            PhysicalTableRef table, Instant publishedAt) {}

    record View(MaterializationObject object, Schedule schedule,
            Optional<MaterializationStatus.ActiveRefresh> activeRefresh,
            boolean activeRefreshMatchesCurrentRevision, Optional<Publication> published, boolean readablePublication,String schedulePhase) {
        static View of(MaterializationStatus row) {
            var head = row.published().map(value -> new Publication(value.generation(), value.definitionRevision(),
                    value.kind(), value.table(), value.publishedAt()));
            return new View(row.object(), row.schedule(), row.activeRefresh(),
                    row.activeRefreshMatchesCurrentRevision(), head, row.readablePublication(),row.schedule().state().name());
        }
    }

    static StatementResult render(String nameColumn, List<View> statuses, StatementCategory category,
            MaterializationSourceFreshness freshness) {
        if (freshness.state() != MaterializationSourceFreshnessState.NOT_OBSERVED && statuses.size() != 1) {
            throw new IllegalArgumentException("Source observation belongs to one explicit materialization");
        }
        List<String> columns = new ArrayList<>(COLUMNS.size() + 1);
        columns.add(nameColumn);
        columns.addAll(COLUMNS);
        Map<String, PangrovaType> types = new HashMap<>();
        for (String column : columns) {
            types.put(column, TYPED_COLUMNS.getOrDefault(column, PangrovaType.VARCHAR));
        }
        return new StatementResult(statuses.stream().map(status -> row(nameColumn, status, freshness)).toList(),
                columns, null, category, types);
    }

    private static TypedRow row(String nameColumn, View status,
            MaterializationSourceFreshness freshness) {
        var object = status.object();
        var schedule = status.schedule();
        var active = status.activeRefresh();
        var published = status.published();
        return TypedRow.builder()
                .putString(nameColumn, object.id().name().toString())
                .putString("tenant_id", object.id().tenant().value())
                .putString("kind", object.kind().name())
                .putString("state", object.state().stateName())
                .putLong("object_revision", object.revision())
                .putLong("definition_revision", object.definitionRevision())
                .putString("definer", object.definer().name())
                .putString("security_mode", object.securityMode().name())
                .putString("requested_refresh_mode", object.refreshMode().name())
                .putString("requested_incremental_strategy", object.refreshMode() == RefreshMode.INCREMENTAL
                        ? object.incrementalStrategy().map(strategy -> strategy.value()).orElse("AUTO") : null)
                .putString("active_attempt_id", active.map(attempt -> attempt.id().value().toString()).orElse(null))
                .putString("active_attempt_state", active.map(attempt -> attempt.state().stateName()).orElse(null))
                .putString("active_attempt_trigger", active.map(attempt -> attempt.trigger().name()).orElse(null))
                .putString("effective_refresh_kind", active.map(attempt -> attempt.kind().name()).orElse(null))
                .putRaw("active_attempt_definition_revision",
                        active.map(attempt -> attempt.definitionRevision()).orElse(null))
                .putRaw("active_attempt_base_object_revision",
                        active.map(attempt -> attempt.baseObjectRevision()).orElse(null))
                .putRaw("active_attempt_matches_current_revision", active.isPresent()
                        ? status.activeRefreshMatchesCurrentRevision() : null)
                .putString("published_generation",
                        published.map(head -> head.generation().value().toString()).orElse(null))
                .putRaw("published_definition_revision", published.map(head -> head.definitionRevision()).orElse(null))
                .putString("published_refresh_kind", published.map(head -> head.kind().name()).orElse(null))
                .putString("published_table", published.map(head -> head.table().qualifiedName()).orElse(null))
                .putString("published_at", published.map(head -> head.publishedAt().toString()).orElse(null))
                .putRaw("published_readable", status.readablePublication())
                .putString("source_freshness", freshness.state().name())
                .putString("source_observed_at", freshness.observedAt().map(Object::toString).orElse(null))
                .putString("schedule_state", status.schedulePhase())
                .putLong("schedule_version", schedule.version())
                .putString("target_lag", schedule.targetLag().map(lag -> lag.value().toString()).orElse(null))
                .putString("next_due_at", schedule.nextDueAt().map(Object::toString).orElse(null))
                .putString("last_success_at", schedule.lastSuccessAt().map(Object::toString).orElse(null))
                .putInt("consecutive_failures", schedule.consecutiveFailures())
                .putString("created_at", object.createdAt().toString())
                .putString("updated_at", object.updatedAt().toString())
                .build();
    }
}
