package org.pangrova.materialization.api.port;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.enums.MaterializationKind;

import java.util.Optional;

/**
 * Plans and binds materialization definitions.
 *
 * <p>Implementations live in the coordinator and delegate to the production
 * planner. A definition that cannot be bound safely must be rejected here,
 * before any object or attempt is persisted.</p>
 */
@Experimental
public interface DefinitionPlanner {

    /**
     * Canonicalizes a parsed definition query without planning or accessing mutable catalog state.
     * @param sql submitted definition
     * @return canonical parser AST representation
     */
    String canonicalDefinitionSql(String sql);

    /**
     * Plans a definition revision.
     *
     * @param request planning request
     * @return bound definition
     */
    PlannedDefinition plan(PlanningRequest request);

    /**
     * Optionally observes the exact current source using the stored definition's authorized context.
     * Unknown or unqualified observations must never settle a no-work command.
     */
    default Optional<SourceVector> observeExactCurrent(
            DefinitionRevision definition, MaterializationKind kind, SourceVector published) {
        return Optional.empty();
    }
}
