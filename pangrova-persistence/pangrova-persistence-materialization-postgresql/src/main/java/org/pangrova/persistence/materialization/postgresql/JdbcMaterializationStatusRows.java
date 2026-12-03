package org.pangrova.persistence.materialization.postgresql;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.port.MaterializationStatus;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;

/** Metadata-only columns joined in one statement snapshot, never the cached planning catalog. */
final class JdbcMaterializationStatusRows {

    static final String SELECT = """
            SELECT o.tenant_id, o.object_name, o.object_kind, o.incarnation_id, o.definition_revision,
                o.revision, o.published_generation_id, o.state, o.definer_principal, o.security_mode,
                o.refresh_mode, o.incremental_strategy, o.created_at, o.updated_at,
                s.object_name AS schedule_object, s.target_lag_ms, s.next_due_at, s.last_success_at,
                s.consecutive_failures, s.state AS schedule_state, s.lease_owner, s.lease_expires_at, s.version,
                a.attempt_id AS active_attempt_id, a.state AS active_attempt_state,
                a.refresh_kind AS active_refresh_kind, a.trigger_kind AS active_trigger_kind,
                a.definition_revision AS active_definition_revision, a.base_object_revision AS active_base_revision,
                g.generation_id, g.definition_revision AS published_definition_revision,
                g.refresh_kind AS published_refresh_kind, g.physical_catalog, g.physical_schema, g.physical_table,
                g.published_at, g.source_vector, g.source_vector_hash, d.resolved AS published_definition_resolved
            FROM materialization.objects o
            LEFT JOIN materialization.schedules s
                ON s.tenant_id=o.tenant_id AND s.object_name=o.object_name
            LEFT JOIN materialization.attempts a
                ON a.tenant_id=o.tenant_id AND a.object_name=o.object_name AND a.incarnation_id=o.incarnation_id
                AND a.state IN ('PREPARING','BUILDING','COMMITTED','QUARANTINED')
            LEFT JOIN materialization.generations g
                ON g.generation_id=o.published_generation_id AND g.tenant_id=o.tenant_id
                AND g.object_name=o.object_name AND g.incarnation_id=o.incarnation_id AND g.state='PUBLISHED'
            LEFT JOIN materialization.definition_revisions d
                ON d.tenant_id=o.tenant_id AND d.object_name=o.object_name AND d.revision=g.definition_revision
            """;

    private JdbcMaterializationStatusRows() { }

    static MaterializationStatus map(ResultSet result) throws SQLException {
        if (result.getString("schedule_object") == null) {
            throw MaterializationJson.corrupt("materialization object has no durable schedule");
        }
        var object = JdbcMaterializationRows.mapObject(result);
        UUID attempt = result.getObject("active_attempt_id", UUID.class);
        UUID generation = result.getObject("generation_id", UUID.class);
        if (object.publishedGeneration().isPresent()
                && (generation == null || result.getObject("published_definition_resolved") == null)) {
            throw MaterializationJson.corrupt("published materialization has no exact generation or definition");
        }
        var active = attempt == null ? Optional.<MaterializationStatus.ActiveRefresh>empty()
                : Optional.of(new MaterializationStatus.ActiveRefresh(new AttemptId(attempt),
                        JdbcMaterializationRows.attemptState(result.getString("active_attempt_state")),
                        JdbcMaterializationRows.refreshKind(result.getString("active_refresh_kind")),
                        TriggerKind.valueOf(result.getString("active_trigger_kind")),
                        result.getLong("active_definition_revision"), result.getLong("active_base_revision")));
        var published = generation == null ? Optional.<MaterializationStatus.PublishedHead>empty()
                : Optional.of(new MaterializationStatus.PublishedHead(new GenerationId(generation),
                        result.getLong("published_definition_revision"),
                        JdbcMaterializationRows.refreshKind(result.getString("published_refresh_kind")),
                        new PhysicalTableRef(result.getString("physical_catalog"),
                                result.getString("physical_schema"), result.getString("physical_table")),
                        getInstant(result, "published_at"), result.getBoolean("published_definition_resolved"),
                        JdbcMaterializationRows.mapSourceVector(result)));
        return new MaterializationStatus(object, JdbcMaterializationRows.mapSchedule(result, "schedule_state"),
                active, published);
    }
}
