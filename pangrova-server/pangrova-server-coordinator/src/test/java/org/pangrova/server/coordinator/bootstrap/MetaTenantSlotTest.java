package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.exception.TenantCapacityExceededException;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Independent Coordinator owners charge a single durable tenant slot at Meta apply time. */
class MetaTenantSlotTest {
    @Test
    void onlyTheOriginalOwnerCanReturnTheContendedSlot(@TempDir Path directory) throws Exception {
        try (var cluster = new MetaElectionFixture(directory)) {
            var workers = Executors.newFixedThreadPool(2);
            var ready = new CountDownLatch(2);
            var start = new CountDownLatch(1);
            try {
                var left = workers.submit(() -> claim(cluster, 1, ready, start));
                var right = workers.submit(() -> claim(cluster, 2, ready, start));
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                var winners = List.of(left.get(20, TimeUnit.SECONDS), right.get(20, TimeUnit.SECONDS))
                        .stream().flatMap(Optional::stream).toList();
                assertThat(winners).hasSize(1);
                var owner = winners.get(0);
                var observer = "coordinator-3";
                assertThat(cluster.persisted(observer, owner.executionId())).contains(owner);
                assertThat(cluster.anchors(owner.ownerId()).releaseLocallyDrainedQuery(owner)).isTrue();
                var next = cluster.anchors(observer).tryAcquireLimitedQuery("slot-new", observer,
                        "incarnation-3", Duration.ofSeconds(60), "tenant-a", 1).orElseThrow().anchor();
                assertThat(cluster.persisted("coordinator-1", next.executionId())).contains(next);
                assertThat(cluster.anchors(observer).releaseLocallyDrainedQuery(next)).isTrue();
            } finally {
                start.countDown();
                workers.shutdownNow();
            }
        }
    }

    private static Optional<ExecutionAnchor> claim(MetaElectionFixture cluster, int index,
            CountDownLatch ready, CountDownLatch start) throws InterruptedException {
        String owner = "coordinator-" + index;
        ready.countDown();
        start.await();
        try {
            var result = cluster.anchors(owner).tryAcquireLimitedQuery("slot-" + index, owner,
                    "incarnation-" + index, Duration.ofSeconds(60), "tenant-a", 1);
            return Optional.of(result.orElseThrow().anchor());
        } catch (TenantCapacityExceededException full) {
            return Optional.empty();
        }
    }
}
