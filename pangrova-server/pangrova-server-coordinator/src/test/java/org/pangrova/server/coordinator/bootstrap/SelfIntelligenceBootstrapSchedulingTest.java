package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;

import java.util.concurrent.ScheduledThreadPoolExecutor;

import static org.assertj.core.api.Assertions.assertThat;

/** Workload advice must not install a second index-maintenance scheduler. */
class SelfIntelligenceBootstrapSchedulingTest {

    @Test
    void schedulesOnlyWorkloadAdviceAndStopsItDuringShutdown() {
        var scheduler = new ScheduledThreadPoolExecutor(1);
        scheduler.setRemoveOnCancelPolicy(true);
        var bootstrap = new SelfIntelligenceBootstrap(null, scheduler, null);
        try {
            bootstrap.initialize(null);
            assertThat(scheduler.getQueue()).hasSize(1);
            bootstrap.stopScheduling();
            assertThat(scheduler.getQueue()).isEmpty();
            // Shutdown is idempotent.
            bootstrap.stopScheduling();
            assertThat(scheduler.getQueue()).isEmpty();
        } finally {
            scheduler.shutdownNow();
        }
    }
}
