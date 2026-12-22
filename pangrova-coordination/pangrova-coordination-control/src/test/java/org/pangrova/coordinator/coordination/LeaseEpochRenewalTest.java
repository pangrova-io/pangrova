package org.pangrova.coordinator.coordination;

import org.junit.jupiter.api.Test;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;

import static org.assertj.core.api.Assertions.assertThat;

/** Verifies that the HA consumer retains the token issued by its independent lease provider. */
class LeaseEpochRenewalTest {
    private static final String HOLDER_A = "coordinator-A";

    @Test
    void restartingHolderRefreshesTheExistingEpochBeforePublishingLeadership() {
        var now = java.time.Instant.parse("2026-12-01T00:00:00Z");
        var lease = new InMemoryDistributedLease(java.time.Clock.fixed(now, java.time.ZoneOffset.UTC));
        var original = lease.tryAcquire("coordinator_leader", HOLDER_A, java.time.Duration.ofMillis(1)).orElseThrow();
        var service = new HighAvailabilityCoordinationService(lease,
                new HighAvailabilityCoordinationService.CoordinationConfig(30_000, 10_000),
                new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        var observed = new java.util.concurrent.atomic.AtomicReference<org.pangrova.coordination.api.lease.LeaseEntry>();
        service.onFailover(id -> observed.set(lease.currentHolder(original.leaseKey()).orElseThrow()));
        try {
            assertThat(service.tryBecomeLeader(HOLDER_A)).isTrue();
            assertThat(observed.get().epoch()).isEqualTo(original.epoch());
            assertThat(observed.get().expiresAt()).isEqualTo(now.plusSeconds(30));
        } finally {
            service.close();
        }
    }

    @Test
    void highAvailabilityServiceUsesIssuedEpoch() {
        InMemoryDistributedLease lease = new InMemoryDistributedLease();
        var service = new HighAvailabilityCoordinationService(
                lease,
                new HighAvailabilityCoordinationService.CoordinationConfig(
                        30_000, 10_000), new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        try {
            assertThat(service.tryBecomeLeader(HOLDER_A)).isTrue();
            assertThat(service.getCurrentEpoch()).isEqualTo(1);
            assertThat(service.renewLease(HOLDER_A)).isTrue();
            assertThat(service.getCurrentEpoch()).isEqualTo(1);
        } finally {
            service.close();
        }
    }
}
