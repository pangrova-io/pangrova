package org.pangrova.persistence.materialization.api.lifecycle;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.materialization.api.domain.MaterializationPlanAdmission;

/** Single-assignment evidence before any redo; a replay is historical observation, never permission to dispatch. */
@Internal
public interface MaterializationPlanAdmissionStore {
    enum Outcome { ADMITTED, REPLAYED }

    /** Inserts the original admission or observes the entire immutable identical receipt. */
    Outcome admit(MaterializationPlanAdmission admission);
}
