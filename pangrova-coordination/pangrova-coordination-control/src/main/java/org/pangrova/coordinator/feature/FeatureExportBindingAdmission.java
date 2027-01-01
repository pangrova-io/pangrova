package org.pangrova.coordinator.feature;

import org.pangrova.execution.stage.intent.RetrievalGenerationIntent;
import org.pangrova.planner.analysis.AuthorizedRelation;

import java.util.List;

/**
 * Resolves the exact owner-verified bindings of one freshly compiled export relation. The
 * admission borrows the original authenticated request identity; it never invents a model
 * deployment, a retrieval generation or an output type.
 */
@FunctionalInterface
public interface FeatureExportBindingAdmission {

    /** No model identity owner is assembled: every model/retrieval export stage stays fail-closed. */
    FeatureExportBindingAdmission NONE = compiled -> FeatureExportBindings.NONE;

    /** Resolves bindings of one compiled relation. */
    FeatureExportBindings resolve(AuthorizedRelation compiled);

    /**
     * Resolves bindings using the frozen retrieval intents of the same compiled relation. An
     * admission without an explicit frozen-intent path stays fail-closed for non-exact retrieval.
     */
    default FeatureExportBindings resolve(AuthorizedRelation compiled,
            List<RetrievalGenerationIntent> frozenRetrievals) {
        return resolve(compiled);
    }
}
