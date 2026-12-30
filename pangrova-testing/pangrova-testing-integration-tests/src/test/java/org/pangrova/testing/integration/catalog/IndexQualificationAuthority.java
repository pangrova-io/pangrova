package org.pangrova.testing.integration.catalog;

import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.persistence.query.api.coordination.ExecutionAnchorStore;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Function;

/** Uses the running deployment for grants, Worker registration and every owner-specific catalog operation. */
record IndexQualificationAuthority(ExecutionAnchorStore anchors, String ownerId, String incarnation,
        WorkerRegistry registry, Function<ExecutionAnchor, ManagedSourceCatalog> catalog, OrdinaryQualification ordinary) {
    IndexQualificationAuthority {
        Objects.requireNonNull(anchors);
        Objects.requireNonNull(registry);
        Objects.requireNonNull(catalog);
        Objects.requireNonNull(ordinary);
        if (ownerId.isBlank() || incarnation.isBlank()) {
            throw new IllegalArgumentException("A live Coordinator identity is required");
        }
    }

    ExecutionAnchor acquire(String execution, Duration lease) {
        return anchors.tryAcquire(execution, ownerId, incarnation, lease).orElseThrow();
    }

    ManagedSourceCatalog select(ExecutionAnchor owner) {
        if (!owner.ownerId().equals(ownerId) || !owner.ownerIncarnation().equals(incarnation)
                || !anchors.current(owner.executionId()).filter(owner::equals).isPresent()) {
            throw new IllegalStateException("Index qualification no longer owns the given execution");
        }
        return Objects.requireNonNull(catalog.apply(owner));
    }
}
