package org.pangrova.coordinator.query.execution;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;

import static org.assertj.core.api.Assertions.assertThat;

class QueryOwnershipTrackerRecoveryTest {

    @Test
    void reusesOnlyTheLocallyAdoptedDurableClaim() {
        var store = new InMemoryExecutionAnchorStore();
        try (var oldOwner = new HighAvailabilityCoordinationService(new InMemoryDistributedLease(), store);
                var successor = new HighAvailabilityCoordinationService(new InMemoryDistributedLease(), store)) {
            oldOwner.start("predecessor");
            successor.start("successor");
            var tracker = new QueryOwnershipTracker(new CoordinatorTaskTracker(),
                    new WorkerManager(new InMemoryWorkerRegistry()), null, (query, task, host, port) -> { });
            tracker.setOwnershipTracking(successor, "successor");
            assertThat(oldOwner.acquireQueryOwnership("query", "predecessor")).isTrue();
            var old = oldOwner.requireExecutionAnchor("query");
            assertThat(tracker.liveLocalRecoveryClaim(old)).isEmpty();

            assertThat(oldOwner.yieldLocalExecutions()).isEqualTo(1);
            var claimed = successor.claimExpiredExecutions(10);
            assertThat(claimed).hasSize(1);
            var current = claimed.get(0);
            assertThat(tracker.liveLocalRecoveryClaim(current)).contains(current);
            var wrongIncarnation = new ExecutionAnchor(current.executionId(), current.ownerId(),
                    old.ownerIncarnation(), current.fencingToken(), current.acquiredAt(), current.expiresAt());
            assertThat(tracker.liveLocalRecoveryClaim(wrongIncarnation)).isEmpty();

            assertThat(store.yield(current)).isTrue();
            assertThat(tracker.liveLocalRecoveryClaim(current)).isEmpty();
        }
    }
}
