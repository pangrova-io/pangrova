package org.pangrova.testing.integration.e2e.fixture;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.server.coordinator.bootstrap.MetaElectionFixture;
import org.pangrova.testing.testkit.E2ETest;

import java.nio.file.Path;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

@E2ETest
class MetaCoordinationIsolationTest {
    @Test
    void independentAuthoritiesFenceTheSameLeaseAndExecutionNamesSeparately(@TempDir Path work) throws Exception {
        try (var first = new MetaElectionFixture(work); var second = new MetaElectionFixture(work)) {
            var owner = new MaintenanceLeaderElection(first, "coordinator-1");
            var contender = new MaintenanceLeaderElection(first, "coordinator-2");
            var other = new MaintenanceLeaderElection(second, "coordinator-1");
            assertThat(owner.tryAcquireOrRenew()).isTrue();
            assertThat(contender.tryAcquireOrRenew()).isFalse();
            assertThat(other.tryAcquireOrRenew()).isTrue();
            long epoch = other.verifiedHeldEpoch().orElseThrow();
            assertThat(owner.release()).isTrue();
            assertThat(contender.tryAcquireOrRenew()).isTrue();
            assertThat(other.verifiedHeldEpoch()).hasValue(epoch);

            var key = "isolated-execution";
            var selected = first.anchors("coordinator-2");
            var original = selected.tryAcquire(key, "coordinator-2", "incarnation-2",
                    Duration.ofSeconds(30)).orElseThrow();
            assertThat(first.persisted("coordinator-3", key)).contains(original);
            assertThat(second.persisted("coordinator-3", key)).isEmpty();
            var peer = second.anchors("coordinator-1");
            var independent = peer.tryAcquire(key, "coordinator-1", "incarnation-1",
                    Duration.ofSeconds(30)).orElseThrow();
            assertThat(selected.release(original)).isTrue();
            assertThat(first.anchors("coordinator-3").isQueryRetired(key)).isTrue();
            assertThat(second.anchors("coordinator-3").current(key)).contains(independent);
            assertThat(peer.release(independent)).isTrue();
            assertThat(contender.release()).isTrue();
            assertThat(other.release()).isTrue();
        }
    }
}
