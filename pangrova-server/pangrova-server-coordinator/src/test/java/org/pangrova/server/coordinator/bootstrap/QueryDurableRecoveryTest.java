package org.pangrova.server.coordinator.bootstrap;

import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.pangrova.config.enums.ShuffleMode;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class QueryDurableRecoveryTest {

    @Test
    void unclaimedExecutionDoesNotEnterWriteOrShuffleRecovery() {
        var wiring = new QueryDurableRecovery(ShuffleMode.NATIVE, Optional.empty(), null);
        assertThatThrownBy(() -> wiring.cleanupJoinedResult(null, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("governed remote Shuffle");
        assertThatThrownBy(() -> wiring.resolveShuffleOwner("query-1"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not initialized");
    }

    @Test
    void remoteShuffleCannotStartWithoutDurableCleanupAuthority() {
        assertThatThrownBy(() -> new QueryDurableRecovery(ShuffleMode.REMOTE, Optional.empty(), null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Meta cleanup authority");
    }

    @Test
    void resolvesTheExactCurrentProcessGrantWithoutAShuffleScan() {
        String coordinatorId = "coordinator-1";
        try (var service = new HighAvailabilityCoordinationService(
                new InMemoryDistributedLease(), new InMemoryExecutionAnchorStore())) {
            var wiring = new QueryDurableRecovery(ShuffleMode.NATIVE, Optional.empty(), service);
            assertThat(service.acquireQueryOwnership("query-1", coordinatorId)).isTrue();
            var grant = service.requireExecutionAnchor("query-1");

            assertThat(wiring.resolveShuffleOwner("query-1")).satisfies(owner -> {
                assertThat(owner.ownerId()).isEqualTo(grant.ownerId());
                assertThat(owner.ownerIncarnation()).isEqualTo(grant.ownerIncarnation());
                assertThat(owner.fencingToken()).isEqualTo(grant.fencingToken());
            });
        }
    }
}
