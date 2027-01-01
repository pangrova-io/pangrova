package org.pangrova.coordinator.query.execution;

import org.pangrova.execution.stage.intent.RetrievalGenerationIntent;
import org.pangrova.planner.analysis.AuthorizedRelation;

import java.util.List;
import java.util.Objects;

/**
 * One authenticated compiled relation together with the exact retrieval generation intents
 * frozen by the same planner/execution owner for its non-exact retrieval hints.
 */
public record AuthorizedSourceCompilation(AuthorizedRelation relation,
        List<RetrievalGenerationIntent> frozenRetrievals) {
    public AuthorizedSourceCompilation {
        Objects.requireNonNull(relation, "relation");
        frozenRetrievals = List.copyOf(frozenRetrievals);
    }
}
