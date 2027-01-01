package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.coordinator.coordination.RecordingMetricsProvider;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;

import java.time.Duration;
import java.nio.file.Path;
import java.util.Optional;
import java.util.OptionalInt;

import static org.assertj.core.api.Assertions.assertThat;

final class MetaRetirementMetricsTest {
    @Test
    void countsOnlyAcknowledgedDurableRetirementByTheLocalOwnerOrSuccessor(@TempDir Path work) throws Exception {
        String metric = "pangrova.coordinator.queries.terminal_cleanup.durable_retirements";
        var metricsProvider = new RecordingMetricsProvider();
        var config = HighAvailabilityCoordinationService.CoordinationConfig.defaults();
        var lease = new InMemoryDistributedLease();
        try (var meta = new MetaElectionFixture(work);
             var first = new CoordinatorExecutionAuthority(meta.anchors("coordinator-1"), "coordinator-1",
                     "incarnation-1", Duration.ofSeconds(60));
             var next = new CoordinatorExecutionAuthority(meta.anchors("coordinator-2"), "coordinator-2",
                     "incarnation-2", Duration.ofSeconds(60));
             var owner = new HighAvailabilityCoordinationService(lease, config, first.backend(), metricsProvider);
             var successor = new HighAvailabilityCoordinationService(lease, config, next.backend(), metricsProvider)) {
            owner.bindExecutionAuthority(first);
            successor.bindExecutionAuthority(next);
            owner.start("coordinator-1");
            successor.start("coordinator-2");

            var local = owner.acquireQueryOwnership("local", "coordinator-1", "tenant-a", OptionalInt.of(1))
                    .orElseThrow().anchor();
            assertThat(successor.releaseLocallyDrainedQuery(local, Optional.empty())).isFalse();
            assertThat(metricsProvider.counter(metric)).isZero();
            assertThat(owner.releaseLocallyDrainedQuery(local, Optional.empty())).isTrue();
            assertThat(owner.isQueryRetired(local.executionId())).isTrue();
            assertThat(owner.releaseLocallyDrainedQuery(local, Optional.empty())).isFalse();
            assertThat(metricsProvider.counterWithAttr(metric, "path", "local")).isEqualTo(1);

            var predecessor = owner.acquireQueryOwnership("recovered", "coordinator-1", "tenant-a", OptionalInt.of(1))
                    .orElseThrow().anchor();
            assertThat(owner.yieldExecution(predecessor)).isTrue();
            var claims = successor.claimExpiredExecutions(1);
            assertThat(claims).hasSize(1);
            var claim = claims.get(0);
            assertThat(owner.releaseLocallyDrainedQuery(predecessor, Optional.empty())).isFalse();
            assertThat(successor.releaseDrainedRecoveryClaim(predecessor, false)).isFalse();
            assertThat(metricsProvider.counter(metric)).isEqualTo(1);
            assertThat(meta.persisted("coordinator-3", predecessor.executionId())).contains(claim);
            assertThat(metricsProvider.counter(metric)).isEqualTo(1);
            assertThat(successor.releaseDrainedRecoveryClaim(claim, false)).isTrue();
            assertThat(owner.isQueryRetired(predecessor.executionId())).isTrue();
            assertThat(successor.releaseDrainedRecoveryClaim(claim, false)).isFalse();
            assertThat(metricsProvider.counterWithAttr(metric, "path", "recovery")).isEqualTo(1);
            assertThat(metricsProvider.counter(metric)).isEqualTo(2);
        }
    }
}
