package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.pangrova.coordinator.coordination.CoordinatorExecutionAuthority;
import org.pangrova.coordination.api.enums.CoordinatorRole;
import org.pangrova.coordination.api.membership.CoordinatorSnapshot;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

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
    void selectedRegistrationCannotOutliveItsIncarnationOrLeaderTerm() {
        var lease = new InMemoryDistributedLease();
        var key = "coordinator_leader";
        var duration = Duration.ofSeconds(30);
        var first = new ExecutionProcess("owner", "previous");
        var next = new ExecutionProcess("owner", "current");
        var grant = lease.tryAcquire(key, first.leaseHolderId(), duration).orElseThrow();
        var registration = new AtomicReference<>(leader(first, grant.epoch()));
        try (var authority = new CoordinatorExecutionAuthority(
                    new InMemoryExecutionAnchorStore(), "observer", "process", duration);
                var observer = HighAvailabilityCoordinationService.withExternalMembership(
                        authority, Optional.of(lease), null)) {
            observer.setExternalLeaderLookup(target -> Optional.of(epoch -> Optional.ofNullable(registration.get())));
            assertThat(observer.currentLeaderRegistration()).contains(registration.get());
            registration.set(leader(first, grant.epoch() + 1));
            assertThat(observer.currentLeaderRegistration()).isEmpty();
            registration.set(leader(next, grant.epoch()));
            assertThat(observer.currentLeaderRegistration()).isEmpty();
            assertThat(lease.tryAcquire(key, next.leaseHolderId(), duration)).isEmpty();
            assertThat(lease.release(key, next.leaseHolderId(), grant.epoch())).isFalse();
            assertThat(lease.release(key, first.leaseHolderId(), grant.epoch())).isTrue();

            var replacement = lease.tryAcquire(key, next.leaseHolderId(), duration).orElseThrow();
            assertThat(replacement.epoch()).isGreaterThan(grant.epoch());
            assertThat(observer.currentLeaderRegistration()).isEmpty();
            registration.set(leader(next, replacement.epoch()));
            assertThat(lease.release(key, first.leaseHolderId(), grant.epoch())).isFalse();
            assertThat(observer.currentLeaderRegistration()).contains(registration.get());
            registration.set(null);
            assertThat(observer.currentLeaderRegistration()).isEmpty();
            assertThat(lease.release(key, next.leaseHolderId(), replacement.epoch())).isTrue();
        }
    }

    private static CoordinatorSnapshot leader(ExecutionProcess process, long epoch) {
        return new CoordinatorSnapshot(process.ownerId(), "peer.example", 8080, CoordinatorRole.LEADER.name(),
                epoch, 2000, 1000, -1, process.incarnation());
    }
}
