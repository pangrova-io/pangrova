package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.v2.OperatorStats;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit checks of the evidence assertion only; the actual reports are supplied by the existing Native E2Es. */
class TemporalMatchWorkerProofTest {
    @Test
    void exactDifferentOriginalPartitionsAndRetransmissions() {
        var one = report(0, 1, 4);
        var two = report(1, 2, 8);
        var admitted = List.of(admission(one), admission(two));
        TemporalMatchWorkerProof.verify("query", 1, 12, List.of(one, two, one), admitted);
        assertThatThrownBy(() -> TemporalMatchWorkerProof.verify("query", 1, 13, List.of(one, two), admitted))
                .isInstanceOf(AssertionError.class);
        var inconsistent = new TemporalMatchWorkerProof.Accepted(one.workerId(), one.report().toBuilder()
                .setNativeTaskStats(one.report().getNativeTaskStats().toBuilder().setOperatorStats(0,
                        one.report().getNativeTaskStats().getOperatorStats(0).toBuilder().setOutputRows(5))).build());
        assertThatThrownBy(() -> TemporalMatchWorkerProof.verify("query", 1, 12,
                List.of(one, two, inconsistent), admitted)).isInstanceOf(AssertionError.class);
        assertThatThrownBy(() -> TemporalMatchWorkerProof.verify("query", 1, 12, List.of(one), admitted))
                .isInstanceOf(AssertionError.class);
        var samePartition = report(0, 2, 8);
        assertThatThrownBy(() -> TemporalMatchWorkerProof.verify("query", 1, 12, List.of(one, samePartition),
                List.of(admission(one), admission(samePartition)))).isInstanceOf(AssertionError.class);
        var sameWorker = report(1, 1, 8);
        assertThatThrownBy(() -> TemporalMatchWorkerProof.verify("query", 1, 12, List.of(one, sameWorker),
                List.of(admission(one), admission(sameWorker)))).isInstanceOf(AssertionError.class);
    }

    @Test
    void wrongIncarnationFenceOrNonNativeReportCannotQualify() {
        var one = report(0, 1, 4);
        var two = report(1, 2, 8);
        var admitted = List.of(admission(one), admission(two));
        var attempt = two.report().getAttempt();
        var changed = new TemporalMatchWorkerProof.Accepted(two.workerId(), two.report().toBuilder()
                .setAttempt(attempt.toBuilder().setWorkerExecutionIdentity(attempt.getWorkerExecutionIdentity().toBuilder()
                        .setIncarnationId("wrong"))).build());
        assertThatThrownBy(() -> TemporalMatchWorkerProof.verify("query", 1, 12, List.of(one, changed), admitted))
                .isInstanceOf(AssertionError.class);
        var wrongFence = new TemporalMatchWorkerProof.Accepted(two.workerId(), two.report().toBuilder()
                .setAttempt(attempt.toBuilder().setExecutionOwner(attempt.getExecutionOwner().toBuilder()
                        .setFencingToken(8))).build());
        assertThatThrownBy(() -> TemporalMatchWorkerProof.verify("query", 1, 12, List.of(one, wrongFence), admitted))
                .isInstanceOf(AssertionError.class);
        var wrongControlEpoch = new TemporalMatchWorkerProof.Accepted(two.workerId(), two.report().toBuilder()
                .setAttempt(attempt.toBuilder().setControlEpoch(19)).build());
        assertThatThrownBy(() -> TemporalMatchWorkerProof.verify("query", 1, 12,
                List.of(one, wrongControlEpoch), admitted)).isInstanceOf(AssertionError.class);
        var notNative = new TemporalMatchWorkerProof.Accepted(two.workerId(), two.report().toBuilder()
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_UNSPECIFIED).build());
        assertThatThrownBy(() -> TemporalMatchWorkerProof.verify("query", 1, 12, List.of(one, notNative), admitted))
                .isInstanceOf(AssertionError.class);
    }

    private static TemporalMatchWorkerProof.Accepted report(int partition, int worker, long rows) {
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId("query").setStageId(1).setPartitionId(partition)
                .setTaskId("task-" + partition + "-" + worker).setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId("coordinator").setOwnerIncarnation("owner").setFencingToken(7))
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder().setAdmissionDomainId("domain-" + worker)
                        .setIncarnationId("worker-" + worker));
        return new TemporalMatchWorkerProof.Accepted("local-worker-" + worker, TaskReport.newBuilder().setAttempt(attempt)
                .setState(TaskState.TASK_STATE_FINISHED).setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setNativeTaskStats(NativeTaskStats.newBuilder().setShufflePayloadBytes(100)
                        .addOperatorStats(OperatorStats.newBuilder().setOperatorType("TemporalMatch").setOutputRows(rows)))
                .build());
    }

    private static OriginalStageIssuanceBarrier.Issuance admission(TemporalMatchWorkerProof.Accepted report) {
        var attempt = report.report().getAttempt();
        return new OriginalStageIssuanceBarrier.Issuance(attempt.getTaskId(), attempt.getStageId(), attempt.getPartitionId(),
                attempt.getExecutionOwner().getFencingToken(), report.workerId(),
                attempt.getWorkerExecutionIdentity().getAdmissionDomainId(),
                attempt.getWorkerExecutionIdentity().getIncarnationId(), "a".repeat(64),
                Sha256Digests.sha256Hex(attempt.toByteArray()));
    }
}
