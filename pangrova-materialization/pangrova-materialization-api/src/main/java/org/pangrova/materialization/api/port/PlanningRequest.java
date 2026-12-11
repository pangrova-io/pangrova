package org.pangrova.materialization.api.port;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.enums.MaterializationKind;
import org.pangrova.materialization.api.enums.RefreshMode;
import org.pangrova.materialization.api.domain.Principal;

/**
 * Parses and binds a definition SQL into the materialable shape.
 *
 * <p>The adapter uses the production planner; the kernel receives only this
 * DTO and therefore never depends on Calcite or planner internals.</p>
 *
 * @param object object being planned
 * @param kind object kind
 * @param refreshMode configured refresh mode for this definition or mode transition
 * @param definitionSql definition SQL
 * @param definer principal the definition runs as
 * @param definerGroups identity groups bound to the definer
 * @param definitionRevision revision being planned
 * @param sessionProperties planning session properties
 * @param publishedAppendSources original published vector for an explicit append interval; not a session override
 */
public record PlanningRequest(
        MaterializationId object,
        MaterializationKind kind,
        RefreshMode refreshMode,
        String definitionSql,
        Principal definer,
        Set<String> definerGroups,
        long definitionRevision,
        Map<String, String> sessionProperties,
        Optional<SourceVector> publishedAppendSources) {

    /** Plans without an original published append base, including first creation and ordinary reads. */
    public PlanningRequest(MaterializationId object, MaterializationKind kind, RefreshMode refreshMode,
            String definitionSql, Principal definer, Set<String> definerGroups, long definitionRevision,
            Map<String, String> sessionProperties) {
        this(object, kind, refreshMode, definitionSql, definer, definerGroups, definitionRevision,
                sessionProperties, Optional.empty());
    }

    /** Creates a request whose definer carries no group identity. */
    public PlanningRequest(MaterializationId object, MaterializationKind kind, RefreshMode refreshMode,
            String definitionSql, Principal definer, long definitionRevision, Map<String, String> sessionProperties) {
        this(object, kind, refreshMode, definitionSql, definer, Set.of(), definitionRevision, sessionProperties);
    }

    public PlanningRequest {
        publishedAppendSources = java.util.Objects.requireNonNull(publishedAppendSources, "publishedAppendSources");
        if (publishedAppendSources.isPresent()
                && (kind != MaterializationKind.DYNAMIC_TABLE || refreshMode != RefreshMode.INCREMENTAL)) {
            throw new IllegalArgumentException("An append base requires an explicit incremental dynamic table");
        }
        if (object == null || kind == null || refreshMode == null || definer == null) {
            throw new IllegalArgumentException("object, kind, refresh mode and definer must not be null");
        }
        if (definitionSql == null || definitionSql.isBlank()) {
            throw new IllegalArgumentException("definitionSql must not be blank");
        }
        if (definitionRevision < 1) {
            throw new IllegalArgumentException("definitionRevision must be positive");
        }
        definerGroups = definerGroups == null ? Set.of() : Set.copyOf(definerGroups);
        sessionProperties = sessionProperties == null ? Map.of() : Map.copyOf(sessionProperties);
    }
}
