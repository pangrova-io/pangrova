package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.query.task.write.WriteCommitFencer;

/** Binds SQL commits to the accepted Meta query and its live execution anchor. */
final class WriteCommitComponentFactory {

    /** Managed table commits always use the accepted query journal and source CAS. */
    static MetaWriteJournal managedJournal(MetaQueryJournalLifecycle.Authority authority) {
        return new MetaWriteJournal(java.util.Objects.requireNonNull(authority, "Meta journal").publisher());
    }

    private WriteCommitComponentFactory() {
    }

    /**
     * Builds the durable per-execution fence for the catalog-commit path.
     */
    static WriteCommitFencer createFencer(HighAvailabilityCoordinationService coordinationService) {
        return new ExecutionAnchorFencer(java.util.Objects.requireNonNull(coordinationService, "coordinationService"));
    }

    /**
     * Fences on the live durable execution anchor. The singleton control term is
     * intentionally not consulted here.
     */
    private static final class ExecutionAnchorFencer implements WriteCommitFencer {

        private final HighAvailabilityCoordinationService hac;

        ExecutionAnchorFencer(HighAvailabilityCoordinationService hac) {
            this.hac = hac;
        }

        @Override
        public org.pangrova.execution.api.ownership.ExecutionAnchor currentAnchor(
                String executionId) {
            return hac.requireExecutionAnchor(executionId);
        }

        @Override
        public boolean isCurrent(String executionId, long fencingToken) {
            return hac.validateDurableExecutionToken(executionId, fencingToken);
        }
    }
}
