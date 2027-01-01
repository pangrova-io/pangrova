package org.pangrova.persistence.generation.api.job;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.job.GenerationDispatchSpec;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Discovery only. Every attempt, grant or publication still needs an authoritative conditional claim. */
@Internal
public interface GenerationScheduling {
    /** Immutable memory demand selected with the runnable job, before any attempt is claimed. */
    record RunnableJob(GenerationJobKey key, long maxMemoryBytes) {}

    /** Candidate identities in queue order, filtered by the largest currently available grant. */
    List<RunnableJob> listRunnableJobs(int limit, long availableMemoryBytes, Instant now);

    /** Candidates for a publication claim. A stale candidate conveys no publication authority. */
    List<GenerationJobKey> listReadyForPublication(int limit, Instant now);

    /** Finds one exact durable routing association, without granting execution authority. */
    Optional<GenerationJobKey> findExecutionJob(String executionId);

    /** Routing metadata for graph selection only. Does not authorize data access. */
    Optional<GenerationDispatchSpec> findDispatchSpec(String tenantId, String jobId);
}
