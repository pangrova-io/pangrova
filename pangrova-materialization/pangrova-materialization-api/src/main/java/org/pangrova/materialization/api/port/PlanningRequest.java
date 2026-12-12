package org.pangrova.materialization.api.port;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.identity.StrategyId;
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
 * @param publishedInterval original published vector and explicitly selected interval kind; not a session override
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
        Optional<PublishedInterval> publishedInterval) {

    /** Plans without an original published interval, including first creation and ordinary reads. */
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

    /** A published source interval is evidence only for its explicitly selected algorithm. */
    public record PublishedInterval(RefreshKind kind, SourceVector sources) {
        private static final Set<RefreshKind> SUPPORTED = Set.of(
                RefreshKind.INCREMENTAL_APPEND_ONLY, RefreshKind.INCREMENTAL_PARTITION_REPLACE);

        public PublishedInterval {
            if (kind == null || !SUPPORTED.contains(kind) || sources == null) {
                throw new IllegalArgumentException("An original interval requires a supported strategy and sources");
            }
        }

        /** Automatic, CDC and affected-key strategies cannot borrow this original interval. */
        public static Optional<RefreshKind> kindFor(StrategyId id) {
            return SUPPORTED.stream().filter(kind -> kind.strategyId().equals(id)).findFirst();
        }
    }

    public PlanningRequest {
        publishedInterval = java.util.Objects.requireNonNull(publishedInterval, "publishedInterval");
        if (publishedInterval.isPresent()
                && (kind != MaterializationKind.DYNAMIC_TABLE || refreshMode != RefreshMode.INCREMENTAL)) {
            throw new IllegalArgumentException("A published interval requires an explicit incremental dynamic table");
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
