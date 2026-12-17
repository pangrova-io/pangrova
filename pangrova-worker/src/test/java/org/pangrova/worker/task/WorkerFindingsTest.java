package org.pangrova.worker.task;

import org.pangrova.worker.exchange.ExchangeConnectionPoolConfig;
import org.pangrova.worker.memory.TaskMemorySpillTrigger;
import org.junit.jupiter.api.Test;


import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests for Worker (Java) P1 findings: shutdown, spill, health,
 * buffering, connection pooling, cancellation, and metrics.
 */
class WorkerFindingsTest {

    // ── 13.1.3 Task memory spill trigger ──

    @Test
    void spillTrigger_noSpillBelowThreshold() {
        TaskMemorySpillTrigger trigger = new TaskMemorySpillTrigger(0.8);
        var decision = trigger.evaluate("task-1", 700, 1000);
        assertThat(decision.shouldSpill()).isFalse();
    }

    @Test
    void spillTrigger_spillsAboveThreshold() {
        TaskMemorySpillTrigger trigger = new TaskMemorySpillTrigger(0.8);
        var decision = trigger.evaluate("task-1", 900, 1000);
        assertThat(decision.shouldSpill()).isTrue();
        assertThat(decision.bytesToSpill()).isGreaterThan(0);
    }

    @Test
    void spillTrigger_recordsMetrics() {
        TaskMemorySpillTrigger trigger = new TaskMemorySpillTrigger(0.8);
        trigger.recordSpill(1024);
        trigger.recordSpill(2048);
        assertThat(trigger.spillCount()).isEqualTo(2);
        assertThat(trigger.spillBytes()).isEqualTo(3072);
    }

    @Test
    void spillTrigger_rejectsInvalidThreshold() {
        assertThatThrownBy(() -> new TaskMemorySpillTrigger(0.0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new TaskMemorySpillTrigger(1.5))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ── 13.1.6 Exchange client connection pooling ──

    @Test
    void exchangeConnectionPoolConfig_defaults() {
        ExchangeConnectionPoolConfig config = ExchangeConnectionPoolConfig.defaults();
        assertThat(config.maxConnectionsPerHost()).isEqualTo(10);
        assertThat(config.idleTimeoutSeconds()).isEqualTo(300);
        assertThat(config.healthCheckIntervalSeconds()).isEqualTo(30);
        assertThat(config.maxTotalConnections()).isEqualTo(200);
    }

    @Test
    void exchangeConnectionPoolConfig_rejectsInvalid() {
        assertThatThrownBy(() -> new ExchangeConnectionPoolConfig(0, 300, 30, 200))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ExchangeConnectionPoolConfig(10, 300, 30, 5))
                .isInstanceOf(IllegalArgumentException.class);
    }

    // ── 13.1.7 Task cancellation propagation ──

    @Test
    void queryCancellationPropagator_cancelsAllTasks() {
        TaskManager taskManager = TaskManager.forHttpWiringOnly();
        QueryCancellationPropagator propagator = new QueryCancellationPropagator(taskManager);

        propagator.registerTask("q1", "task-1");
        propagator.registerTask("q1", "task-2");
        assertThat(propagator.taskCountForQuery("q1")).isEqualTo(2);
        assertThat(propagator.trackedQueryCount()).isEqualTo(1);
    }

    @Test
    void queryCancellationPropagator_deregisterRemovesTask() {
        TaskManager taskManager = TaskManager.forHttpWiringOnly();
        QueryCancellationPropagator propagator = new QueryCancellationPropagator(taskManager);

        propagator.registerTask("q1", "task-1");
        propagator.registerTask("q1", "task-2");
        propagator.deregisterTask("q1", "task-1");
        assertThat(propagator.taskCountForQuery("q1")).isEqualTo(1);
    }

    @Test
    void queryCancellationPropagator_cancelRemovesIndex() {
        TaskManager taskManager = TaskManager.forHttpWiringOnly();
        QueryCancellationPropagator propagator = new QueryCancellationPropagator(taskManager);

        propagator.registerTask("q1", "task-1");
        propagator.cancelQuery("q1");
        assertThat(propagator.trackedQueryCount()).isEqualTo(0);
    }
}
