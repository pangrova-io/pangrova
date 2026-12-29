package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcCoordinatorRegistry;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@ResourceLock("SYSTEM_PROPERTIES")
class CoordinatorLeaseBootstrapTest {

    @Test
    void requiresExplicitMembershipEvenForCombinedHost() {
        var config = CoordinatorBootstrapConfig.withDefaults("coord", 0);
        assertThatThrownBy(() -> CoordinatorLeaseBootstrap.requireMeta(config, false))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("requires MetaServer");
        CoordinatorLeaseBootstrap.requireMeta(config, true);
    }

    @Test
    void querySchedulingCannotCreateASecondExecutionAuthority() {
        var config = CoordinatorBootstrapConfig.withDefaults("coord", 0);
        assertThatThrownBy(() -> new HighAvailabilityBootstrap(config, null, null, null))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Meta execution authority");
        try (var local = new CoordinatorExecutionAuthority(
                new InMemoryExecutionAnchorStore(), "coord", "process", Duration.ofSeconds(30))) {
            assertThatThrownBy(() -> new HighAvailabilityBootstrap(config, local, null, null))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("Meta execution authority");
        }
    }

    @Test
    void storageRejectsStaleProcessAndLeaseReleases() throws Exception {
        var dataSource = SharedPostgresContainer.migratedDataSource("bootstrap_lease_selection");
        var first = new JdbcDistributedLease(dataSource);
        var second = new JdbcDistributedLease(dataSource);
        var registration = new JdbcCoordinatorRegistry(dataSource);
        long now = System.currentTimeMillis();
        registration.register(new org.pangrova.coordination.api.membership.CoordinatorSnapshot(
                "one", "host", 8080, "LEADER", 3, now, now, -1, "process"));
        assertThat(registration.liveLeaderRegistration("one", 3)).isPresent();
        assertThat(registration.liveLeaderRegistration("one", 2)).isEmpty();
        assertThat(registration.unregister("one", "previous-process")).isFalse();
        assertThat(registration.unregister("one", "process")).isTrue();
        var acquired = first.tryAcquire("actual-lease", "owner-one", Duration.ofSeconds(30)).orElseThrow();
        assertThat(second.tryAcquire("actual-lease", "owner-two", Duration.ofSeconds(30))).isEmpty();
        assertThat(first.release(acquired.leaseKey(), acquired.holderId(), acquired.epoch())).isTrue();
        var replacement = second.tryAcquire("actual-lease", "owner-two", Duration.ofSeconds(30)).orElseThrow();
        assertThat(replacement.epoch()).isGreaterThan(acquired.epoch());
        assertThat(first.release(acquired.leaseKey(), acquired.holderId(), acquired.epoch())).isFalse();
        assertThat(second.release(replacement.leaseKey(), replacement.holderId(), replacement.epoch())).isTrue();
    }
}
