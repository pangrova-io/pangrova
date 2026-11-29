package org.pangrova.persistence.generation.postgresql.enums;

import org.pangrova.common.api.annotation.Internal;

/** Readiness of input evidence for a partition in a durable execution stage. */
@Internal
public enum StageInputs {
    SOURCE,
    FINALIZED,
    BLOCKED
}
