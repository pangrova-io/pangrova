package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.exception.TenantCapacityExceededException;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class MetaConcurrentQueryOwnershipTest {
    private static final int LIMIT = 4;
    private static final Duration LEASE = Duration.ofMinutes(1);

    @Test
    void concurrentOwnersReserveExactlyTheDurableTenantCapacity(@TempDir Path directory) throws Exception {
        try (var meta = new MetaElectionFixture(directory)) {
            var ready = new CountDownLatch(1);
            var pool = Executors.newFixedThreadPool(8);
            try {
                var admissions = new ArrayList<Future<Optional<ExecutionAnchor>>>();
                for (int index = 0; index < 24; index++) {
                    int member = index % 2 + 1;
                    String id = "concurrent-" + index;
                    admissions.add(pool.submit(() -> {
                        assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                        try {
                            return Optional.of(acquire(meta, member, id));
                        } catch (TenantCapacityExceededException expected) {
                            assertThat(meta.persisted("coordinator-3", id)).isEmpty();
                            return Optional.empty();
                        }
                    }));
                }
                ready.countDown();
                var acquired = new ArrayList<ExecutionAnchor>();
                for (var result : admissions) result.get(20, TimeUnit.SECONDS).ifPresent(acquired::add);
                assertThat(acquired).hasSize(LIMIT);
                for (var anchor : acquired) {
                    assertThat(meta.persisted("coordinator-3", anchor.executionId())).contains(anchor);
                }
                assertThatThrownBy(() -> acquire(meta, 3, "denied"))
                        .isInstanceOf(TenantCapacityExceededException.class);
                var releases = acquired.stream()
                        .map(grant -> pool.submit(() -> meta.anchors(grant.ownerId()).release(grant))).toList();
                for (var released : releases) assertThat(released.get(10, TimeUnit.SECONDS)).isTrue();

                // A third owner must be able to consume all four slots again.
                var replacement = new ArrayList<ExecutionAnchor>();
                for (int index = 0; index < LIMIT; index++) {
                    replacement.add(acquire(meta, 3, "next-" + index));
                }
                for (var grant : acquired) assertThat(meta.anchors(grant.ownerId()).release(grant)).isFalse();
                assertThatThrownBy(() -> acquire(meta, 2, "stale"))
                        .isInstanceOf(TenantCapacityExceededException.class);
                for (var grant : replacement) assertThat(meta.anchors("coordinator-3").release(grant)).isTrue();
            } finally {
                pool.shutdownNow();
            }
        }
    }

    private static ExecutionAnchor acquire(MetaElectionFixture meta, int member, String id) {
        var owner = "coordinator-" + member;
        var acquisition = meta.anchors(owner).tryAcquireLimitedQuery(
                id, owner, "incarnation-" + member, LEASE, "tenant-a", LIMIT).orElseThrow();
        assertThat(acquisition.publicationRevision()).hasValue(0L);
        return acquisition.anchor();
    }
}
