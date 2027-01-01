package org.pangrova.persistence.generation.api.job;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.generation.api.job.GenerationDispatchSpec;
import org.pangrova.generation.api.job.GenerationJob;
import org.pangrova.generation.api.page.GenerationLease;
import org.pangrova.generation.api.page.GenerationPageCompletion;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

/** A page can be issued once per attempt, and only the same live owner can extend its fence. */
@Internal
public interface GenerationPageLeases extends GenerationScheduling {
    Optional<GenerationLease> claimNextPage(String tenantId, String jobId, ExecutionAnchor anchor,
            long ownerEpoch, Duration duration, Instant now);

    /** Returns the current persisted expiry only after an exact, successful owner check. */
    Optional<Instant> renewPage(GenerationLease lease, Duration duration, Instant now);

    /** Persist the exact network admission seal and selected Worker before permitting a single send. */
    void recordDispatch(GenerationLease lease, String workerId, String host, int port, byte[] canonicalSeal);

    /** Accept a terminal Native report only against its exact pre-send identity and live lease. */
    boolean completePage(GenerationPageCompletion completion);

    Optional<GenerationJob> findJob(String tenantId, String jobId);

    /** Loads replayable work only after current subject, tenant, grants and observed policies are validated. */
    GenerationDispatchSpec loadAuthorizedDispatchSpec(String tenantId, String jobId);
}
