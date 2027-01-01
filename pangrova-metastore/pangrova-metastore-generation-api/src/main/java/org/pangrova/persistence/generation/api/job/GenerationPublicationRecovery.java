package org.pangrova.persistence.generation.api.job;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.api.constants.GenerationOutputTypeIds;
import org.pangrova.generation.api.enums.GenerationExecutionKind;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationJob;

/** Publication recovery can only seal original, already drained Native reports for supported publication types. */
@Internal
public interface GenerationPublicationRecovery extends GenerationPageControl {
    /**
     * Classify the immutable submission for both completion and restart. The owner must still
     * verify the registered index or pinned append, live grant and every accepted page at commit.
     */
    static boolean supports(GenerationJob job) {
        if (job.executionKind() == GenerationExecutionKind.EXPORT) {
            return GenerationOutputTypeIds.TABULAR_EXPORT.equals(job.artifactType());
        }
        if (job.executionKind() != GenerationExecutionKind.BUILD) return false;
        var source = job.sourceId();
        var snapshot = job.sourceSnapshot();
        var dependencies = job.dependencySet();
        boolean physical = dependencies.nativeSourceIdentity(source, snapshot).isPresent();
        return switch (job.artifactType()) {
            case GenerationOutputTypeIds.VECTOR_INDEX -> physical
                    || dependencies.nativeGeneratedVectorIdentity(source, snapshot).isPresent();
            case GenerationOutputTypeIds.TEXT_INDEX -> physical;
            case GenerationOutputTypeIds.GENERATED_COLUMN_VALUES -> physical
                    && job.idempotencyKey().matches("generated-append-v17:[0-9a-f]{64}");
            default -> false;
        };
    }

    void publishAccepted(GenerationJobKey key, ExecutionAnchor current);
}
