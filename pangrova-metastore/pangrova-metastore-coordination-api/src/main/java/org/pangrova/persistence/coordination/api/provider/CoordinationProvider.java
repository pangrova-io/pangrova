package org.pangrova.persistence.coordination.api.provider;

import org.pangrova.persistence.coordination.api.membership.CoordinatorRegistry;
import org.pangrova.persistence.coordination.api.lease.DistributedLease;

import org.pangrova.common.api.annotation.Internal;

/**
 * One control lease owner. Coordinator membership is a distinct capability
 * available only when the configured backend actually owns registration.
 */
@Internal
public interface CoordinationProvider extends AutoCloseable {

    DistributedLease lease();

    /** A non-Meta host explicitly selects this backend for both roles. */
    record WithRegistry(CoordinationProvider owner, CoordinatorRegistry registry) implements CoordinationProvider {
        public WithRegistry {
            java.util.Objects.requireNonNull(owner, "lease owner");
            java.util.Objects.requireNonNull(registry, "coordinator registry");
        }

        @Override
        public DistributedLease lease() {
            return owner.lease();
        }

        @Override
        public void close() {
            owner.close();
        }
    }

    @Override
    void close();
}
