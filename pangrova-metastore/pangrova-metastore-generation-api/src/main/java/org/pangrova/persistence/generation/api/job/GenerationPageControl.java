package org.pangrova.persistence.generation.api.job;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationLease;

import java.time.Instant;

/** Page dispatch and its fenced failure transitions, without publication or retention ownership. */
@Internal
public interface GenerationPageControl extends GenerationPageLeases {
    /**
     * Nonterminal pre-claim source deferral of one exact observed runnable job.
     * Move the queue order and delay only still-pending pages; never claim,
     * increment attempts, revoke a lease or release a source pin.
     */
    boolean deferUnqualifiedRunnableJob(
            GenerationJob observed, Instant nextAvailableAt, String reason, Instant now);

    boolean retryPage(
            GenerationLease lease, Instant nextAvailableAt,
            String failureReason, Instant now);

    /** Cancels exactly one uncompleted job after its subject or observed policy loses authority. */
    boolean cancelJob(String tenantId, String jobId, String reason, Instant now);
}
