package org.pangrova.coordinator.testinfra;

import org.pangrova.coordinator.generation.GenerationExecutionOwnership;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.generation.api.identity.GenerationJobKey;
import org.pangrova.generation.api.execution.GenerationExecutionOwner;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;
import org.pangrova.execution.api.ownership.ExecutionAnchor;

import java.util.HashMap;
import java.util.Map;

/** Real HA processes sharing execution ownership for artifact tests. */
public final class CoordinatorGenerationExecutionFixtures implements AutoCloseable {
    private final ExecutionAnchorStore anchors;
    private final Map<String, HighAvailabilityCoordinationService> processes = new HashMap<>();
    private final Map<String, GenerationExecutionOwner> reportedOwners = new HashMap<>();

    public CoordinatorGenerationExecutionFixtures(ExecutionAnchorStore anchors) {
        this.anchors = java.util.Objects.requireNonNull(anchors);
    }

    public synchronized GenerationExecutionOwnership ownership(String owner) {
        var service = processes.computeIfAbsent(owner, id -> {
            var started = new HighAvailabilityCoordinationService(new InMemoryDistributedLease(),
                    HighAvailabilityCoordinationService.CoordinationConfig.defaults(), anchors);

            started.start(id);
            return started;
        });
        return new GenerationExecutionOwnership(service, owner);
    }

    /** Performs an explicit real backend yield/takeover and retains the original report evidence. */
    public synchronized ExecutionAnchor takeOwnership(String tenant, String job, String owner, long controlEpoch) {
        var key = new GenerationJobKey(tenant, job);
        var ownership = ownership(owner);
        anchors.current(key.executionId()).filter(current -> !current.ownerId().equals(owner)).ifPresent(anchors::yield);
        var anchor = ownership.acquire(key).orElseThrow();
        reportedOwners.put(key.executionId() + ":" + controlEpoch, GenerationExecutionOwner.from(anchor));
        return anchor;
    }

    public synchronized GenerationExecutionOwner reportedOwner(String tenant, String job, long controlEpoch) {
        var owner = reportedOwners.get(new GenerationJobKey(tenant, job).executionId() + ":" + controlEpoch);
        if (owner == null) {
            throw new IllegalStateException("fixture has no originally issued Native owner evidence");
        }
        return owner;
    }

    @Override
    public synchronized void close() {
        processes.values().forEach(HighAvailabilityCoordinationService::close);
    }
}
