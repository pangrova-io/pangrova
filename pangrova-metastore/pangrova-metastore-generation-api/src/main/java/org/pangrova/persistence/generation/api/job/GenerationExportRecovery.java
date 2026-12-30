package org.pangrova.persistence.generation.api.job;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.api.identity.GenerationJobKey;

/** Publication recovery can only seal original, already drained export reports. */
@Internal
public interface GenerationExportRecovery extends GenerationPageControl {
    void publishAcceptedExport(GenerationJobKey key, ExecutionAnchor current);
}
