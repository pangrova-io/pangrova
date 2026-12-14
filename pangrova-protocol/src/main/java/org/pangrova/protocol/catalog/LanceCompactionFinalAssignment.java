package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;

import java.net.URI;
import java.util.Objects;

/** Original immutable finalization roles, including exact endpoints and their pre-issued resource limits. */
@Internal
public record LanceCompactionFinalAssignment(LanceCompactionFinalWorkerLease producer, URI producerEndpoint,
        LanceCompactionFinalWorkerLease observer, URI observerEndpoint) {
    public LanceCompactionFinalAssignment {
        Objects.requireNonNull(producer);
        Objects.requireNonNull(observer);
        requireEndpoint(producerEndpoint);
        requireEndpoint(observerEndpoint);
        if (producer.role() != LanceFinalizationRole.PRODUCER || observer.role() != LanceFinalizationRole.OBSERVER
                || !producer.owner().equals(observer.owner())
                || producer.controlEpoch() != observer.controlEpoch()
                || producer.deadlineEpochMs() != observer.deadlineEpochMs()
                || !producer.producer().equals(observer.producer())
                || !producer.observer().equals(observer.observer())
                || producer.memoryBytes() != observer.memoryBytes()
                || producerEndpoint.equals(observerEndpoint)) {
            throw new IllegalArgumentException("Lance finalization must retain its exact distinct original roles");
        }
    }

    private static void requireEndpoint(URI endpoint) {
        if (endpoint == null || !"https".equals(endpoint.getScheme()) || endpoint.getHost() == null
                || endpoint.getPort() <= 0 || !LanceCompactionFinalCommand.PATH.equals(endpoint.getRawPath())
                || endpoint.getUserInfo() != null || endpoint.getQuery() != null || endpoint.getFragment() != null) {
            throw new IllegalArgumentException("Invalid original registered Lance finalization endpoint");
        }
    }

    /** Renewing the same anchor may extend its outer lifetime, never the already assigned role deadline. */
    public void requireOwner(ExecutionAnchor active) {
        var original = producer.owner();
        if (!original.executionId().equals(active.executionId())
                || !original.ownerId().equals(active.ownerId())
                || !original.ownerIncarnation().equals(active.ownerIncarnation())
                || original.fencingToken() != active.fencingToken()
                || !original.acquiredAt().equals(active.acquiredAt())
                || producer.deadlineEpochMs() > active.expiresAt().toEpochMilli()) {
            throw new IllegalArgumentException("Lance finalization changed its original execution owner");
        }
    }

    /** A retained assignment does not by itself permit contact; live Worker qualification is still required. */
    public void requireDispatch(LanceCompactionAuthority.FinalizationDispatch dispatch) {
        boolean producing = dispatch.lease().role() == LanceFinalizationRole.PRODUCER;
        if (!dispatch.lease().equals(producing ? producer : observer)
                || !dispatch.privateEndpoint().equals(producing ? producerEndpoint : observerEndpoint)
                || !dispatch.originalProducer().equals(producing
                        ? java.util.Optional.empty() : java.util.Optional.of(producer))) {
            throw new IllegalArgumentException("Lance finalization dispatch changed its original retained assignment");
        }
    }
}
