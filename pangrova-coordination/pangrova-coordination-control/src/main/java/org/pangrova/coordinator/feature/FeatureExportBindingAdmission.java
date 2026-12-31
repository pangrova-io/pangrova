package org.pangrova.coordinator.feature;

import org.pangrova.planner.analysis.AuthorizedRelation;

/**
 * Resolves the exact owner-verified bindings of one freshly compiled export relation. The
 * admission borrows the original authenticated request identity; it never invents a model
 * deployment, a retrieval generation or an output type.
 */
@FunctionalInterface
public interface FeatureExportBindingAdmission {

    /** No model identity owner is assembled: every model/retrieval export stage stays fail-closed. */
    FeatureExportBindingAdmission NONE = compiled -> FeatureExportBindings.NONE;

    FeatureExportBindings resolve(AuthorizedRelation compiled);
}
