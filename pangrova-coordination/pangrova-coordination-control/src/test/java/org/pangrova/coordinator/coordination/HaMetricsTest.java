package org.pangrova.coordinator.coordination;

import org.pangrova.coordination.api.enums.CoordinatorRole;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.function.Supplier;

import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * Verifies that HA critical-path metrics emit correct values.
 * Fixes finding F-COORD-HA-08: HA key path had no observability.
 */
class HaMetricsTest {

    private RecordingMetricsProvider metricsProvider;
    private HighAvailabilityCoordinationService haService;
    private HaMetrics haMetrics;

    @BeforeEach
    void setUp() {
        metricsProvider = new RecordingMetricsProvider();
        InMemoryDistributedLease lease = new InMemoryDistributedLease();
        var config = new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000);
        haService = new HighAvailabilityCoordinationService(lease, config, new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        haMetrics = new HaMetrics(
                metricsProvider,
                () -> haService.getRole() == CoordinatorRole.LEADER ? 1.0 : 0.0,
                () -> (double) haService.getCurrentEpoch());
    }

    @Test
    @DisplayName("role gauge returns 1.0 when leader")
    void roleGauge_leader() {
        haService.tryBecomeLeader("node-1");
        Supplier<Double> roleSupplier = metricsProvider.gaugeSupplier("pangrova.coordinator.ha.role");
        assertThat(roleSupplier).isNotNull();
        assertThat(roleSupplier.get()).isEqualTo(1.0);
    }

    @Test
    @DisplayName("role gauge returns 0.0 when standby")
    void roleGauge_standby() {
        // Before becoming leader, role is STOPPED (gauge = 0.0)
        Supplier<Double> roleSupplier = metricsProvider.gaugeSupplier("pangrova.coordinator.ha.role");
        assertThat(roleSupplier).isNotNull();
        assertThat(roleSupplier.get()).isEqualTo(0.0);
    }

    @Test
    @DisplayName("role gauge transitions from 1.0 to 0.0 on step-down")
    void roleGauge_transitionOnStepDown() {
        haService.tryBecomeLeader("node-1");
        Supplier<Double> roleSupplier = metricsProvider.gaugeSupplier("pangrova.coordinator.ha.role");
        assertThat(roleSupplier.get()).isEqualTo(1.0);

        haService.stepDown("node-1");
        assertThat(roleSupplier.get()).isEqualTo(0.0);
    }

    @Test
    @DisplayName("epoch gauge reflects current epoch value")
    void epochGauge_reflectsCurrentEpoch() {
        Supplier<Double> epochSupplier = metricsProvider.gaugeSupplier("pangrova.coordinator.ha.epoch");
        assertThat(epochSupplier).isNotNull();
        double epochBefore = epochSupplier.get();

        haService.tryBecomeLeader("node-1");
        double epochAfter = epochSupplier.get();
        assertThat(epochAfter).isGreaterThan(epochBefore);
    }

    @Test
    @DisplayName("failover counter increments via recordFailover")
    void failoverCounter_incrementsOnRecord() {
        assertThat(metricsProvider.counter("pangrova.coordinator.ha.failovers")).isEqualTo(0);

        haMetrics.recordFailover();
        assertThat(metricsProvider.counter("pangrova.coordinator.ha.failovers")).isEqualTo(1);
    }

    @Test
    @DisplayName("multiple failover recordings accumulate")
    void failoverCounter_accumulates() {
        haMetrics.recordFailover();
        haMetrics.recordFailover();
        assertThat(metricsProvider.counter("pangrova.coordinator.ha.failovers")).isEqualTo(2);
    }

    @Test
    @DisplayName("renewal failure counter increments via recordRenewalFailure")
    void renewalFailureCounter_increments() {
        haMetrics.recordRenewalFailure();
        assertThat(metricsProvider.counter("pangrova.coordinator.ha.renewal.failures")).isEqualTo(1);
    }

    @Test
    @DisplayName("recovery success metric increments via recordRecoverySuccess")
    void recoverySuccess_recorded() {
        haMetrics.recordRecoverySuccess();
        assertThat(metricsProvider.counterWithAttr(
                "pangrova.coordinator.ha.recovery", "result", "success")).isEqualTo(1);
    }

    @Test
    @DisplayName("recovery failure metric increments via recordRecoveryFailure")
    void recoveryFailure_recorded() {
        haMetrics.recordRecoveryFailure();
        assertThat(metricsProvider.counterWithAttr(
                "pangrova.coordinator.ha.recovery", "result", "failure")).isEqualTo(1);
    }

    @Test
    @DisplayName("multiple recovery attempts track independently")
    void recoveryMetrics_trackIndependently() {
        haMetrics.recordRecoverySuccess();
        haMetrics.recordRecoverySuccess();
        haMetrics.recordRecoveryFailure();

        assertThat(metricsProvider.counterWithAttr(
                "pangrova.coordinator.ha.recovery", "result", "success")).isEqualTo(2);
        assertThat(metricsProvider.counterWithAttr(
                "pangrova.coordinator.ha.recovery", "result", "failure")).isEqualTo(1);
    }

    @Test
    @DisplayName("null HaMetrics does not cause NPE on HA service state transitions")
    void nullMetrics_noNpe() {
        InMemoryDistributedLease lease = new InMemoryDistributedLease();
        var config = new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000);
        var svc = new HighAvailabilityCoordinationService(lease, config, new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        // No HaMetrics set — verifying service still works without metrics
        try {
            svc.tryBecomeLeader("node-1");
            svc.stepDown("node-1");
            // No exception = pass
        } finally {
            svc.close();
        }
    }
}
