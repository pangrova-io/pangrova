package org.pangrova.coordinator.task;

import java.util.List;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.worker.PreparedWorkerGrants;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.TaskAttemptId;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerPlacementLoadTest {
    private static final WorkerExecutionIdentity WORKER = new WorkerExecutionIdentity(
            "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002");
    private static final PreparedWorkerGrants.Attempt PREPARED = PreparedWorkerGrants.Attempt.observe(
            TaskAttemptId.newBuilder().setTaskId("prepared").setWorkerExecutionIdentity(WORKER.toProto()).build(),
            WORKER);
    private static final PreparedWorkerGrants.Attempt ENTERED = PreparedWorkerGrants.Attempt.observe(
            TaskAttemptId.newBuilder().setTaskId("entered").setWorkerExecutionIdentity(WORKER.toProto()).build(),
            WORKER);

    @Test
    void totalGrantAcceptsSignedMaximumAcrossBothStates() {
        var load = new WorkerPlacementLoad(1, 1, Long.MAX_VALUE - 1, 1, List.of(PREPARED));
        assertThat(load.enter(Long.MAX_VALUE - 1, PREPARED))
                .isEqualTo(new WorkerPlacementLoad(0, 2, 0, Long.MAX_VALUE, List.of()));
        assertThat(load.release(true, 1, ENTERED))
                .isEqualTo(new WorkerPlacementLoad(1, 0, Long.MAX_VALUE - 1, 0, List.of(PREPARED)));
    }

    @Test
    void rejectsCombinedGrantOverflowEvenWhenBothComponentsFit() {
        assertThatThrownBy(() -> new WorkerPlacementLoad(1, 1, Long.MAX_VALUE, 1, List.of(PREPARED)))
                .isInstanceOf(ArithmeticException.class);
        assertThatThrownBy(() -> new WorkerPlacementLoad(0, 1, 0, Long.MAX_VALUE, List.of()).prepare(1, PREPARED))
                .isInstanceOf(ArithmeticException.class);
    }

    @Test
    void rejectsInvalidNegativeGrantBeforeCheckingTotal() {
        assertThatThrownBy(() -> new WorkerPlacementLoad(1, 1, -1, Long.MAX_VALUE, List.of(PREPARED)))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void onlySamePreparedAttemptCanMoveToEnteredOrDiscard() {
        var load = WorkerPlacementLoad.EMPTY.prepare(64, PREPARED);
        assertThatThrownBy(() -> load.enter(64, ENTERED)).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> load.release(false, 64, ENTERED)).isInstanceOf(IllegalStateException.class);
        assertThat(load.release(false, 64, PREPARED)).isEqualTo(WorkerPlacementLoad.EMPTY);
    }
}
