package org.pangrova.persistence.generation.api.job;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.api.identity.GenerationJobKey;

/** Publication recovery can only seal original, already drained Native reports for supported publication types. */
@Internal
public interface GenerationPublicationRecovery extends GenerationPageControl {
    void publishAccepted(GenerationJobKey key, ExecutionAnchor current);
}
