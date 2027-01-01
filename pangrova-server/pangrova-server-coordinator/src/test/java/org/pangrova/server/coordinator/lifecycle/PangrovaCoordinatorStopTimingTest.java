package org.pangrova.server.coordinator.lifecycle;

import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.QueryManagerTestContexts;
import org.pangrova.coordinator.testinfra.SourceFreeQueryFixture;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.observability.noop.NoOpTracingProvider;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.query.runtime.QueryManager;

import org.pangrova.coordination.api.enums.CoordinatorRole;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/** The query facade owns physical drain. The HA service owns relinquishing grants after drain. */
class PangrovaCoordinatorStopTimingTest {
    @Test
    void stopDrainsLocalQueriesWithoutASecondHaOwner() {
        var tracing = new NoOpTracingProvider();
        try (var transport = new RemoteTaskDispatcher(CircuitBreakerPolicy.noOp(), tracing,
                java.util.UUID.randomUUID().toString())) {
            var workers = new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());
            var scheduler = new TaskScheduler(new LoadBalancedStrategy(), tenant -> java.util.Optional.empty());
            var context = QueryDispatcherContext.withDefaults(new SqlCompiler(), null, null, null,
                    transport, scheduler, workers, new CoordinatorTaskTracker(), null, null, null, 0L);
            var dispatcher = new QueryDispatcher(SourceFreeQueryFixture.withPolicies(context), null);
            var queries = new QueryManager(QueryManagerTestContexts.minimal(dispatcher, tracing));
            var facade = new PangrovaCoordinator("node-1", queries, workers);
            facade.start();
            assertThat(facade.isRunning()).isTrue();
            facade.stop();
            facade.stop();
            assertThat(facade.isRunning()).isFalse();
            assertThat(queries.getActiveQueryIds()).isEmpty();
        }
    }

    @Test
    void haShutdownIsIdempotent() {
        var haService = new HighAvailabilityCoordinationService(
                new org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease(),
                new HighAvailabilityCoordinationService.CoordinationConfig(5000, 1000),
                new org.pangrova.persistence.query.memory.coordination.InMemoryExecutionAnchorStore());
        haService.tryBecomeLeader("node-1");
        haService.close();
        haService.close(); // idempotent
        assertThat(haService.getRole())
                .isEqualTo(CoordinatorRole.STOPPED);
    }
}
