package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Test-only evidence from actual accepted terminal Native reports and the original durable task-admission journal. */
final class TemporalMatchWorkerProof {
    private TemporalMatchWorkerProof() {}

    record Accepted(String workerId, TaskReport report) {}

    private record Partition(TaskAttemptId attempt, String workerId, long referenceRows) {}

    static void require(IndependentLocalProcesses processes, String queryId, Integer expectedStage,
            long expectedReferenceRows, List<OriginalStageIssuanceBarrier.Issuance> originalAdmissions) throws Exception {
        var accepted = new ArrayList<Accepted>();
        for (var delivery : processes.reports().deliveries()) {
            var wire = delivery.report();
            var response = delivery.response().get();
            if (!queryId.equals(wire.queryId()) || wire.canonicalTaskReport() == null
                    || response == null || response.statusCode() != 200) continue;
            accepted.add(new Accepted(wire.workerId(), TaskReport.parseFrom(wire.canonicalTaskReport())));
        }
        // Read admissions before retirement removes the journal; terminal evidence is observed after drain.
        verify(queryId, expectedStage, expectedReferenceRows, accepted, originalAdmissions);
    }

    /** The published left-match output has exactly one row per original reference across disjoint admitted partitions. */
    static void verify(String queryId, Integer expectedStage, long expectedReferenceRows, List<Accepted> accepted,
            List<OriginalStageIssuanceBarrier.Issuance> admissions) {
        assertThat(expectedReferenceRows).isPositive();
        Map<Integer, Partition> partitions = new HashMap<>();
        Set<Integer> stages = new HashSet<>();
        for (var delivery : accepted) {
            var report = delivery.report();
            if (report.getState() != TaskState.TASK_STATE_FINISHED
                    || report.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE
                    || report.getExecutionDrainState() != ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                continue;
            }
            var attempt = report.getAttempt();
            if (!queryId.equals(attempt.getQueryOrJobId())) continue;
            long rows = matchRows(report);
            if (rows == 0) continue;
            assertThat(report.getNativeTaskStats().getShufflePayloadBytes()).isPositive();
            assertThat(attempt.hasWorkerExecutionIdentity()).isTrue();
            if (expectedStage != null) assertThat(attempt.getStageId()).isEqualTo(expectedStage);
            stages.add(attempt.getStageId());
            assertThat(admissions.stream().filter(admission -> admission.taskId().equals(attempt.getTaskId())).toList())
                    .singleElement().satisfies(admission -> requireOriginal(admission, delivery));
            var actual = new Partition(attempt, delivery.workerId(), rows);
            var previous = partitions.putIfAbsent(attempt.getPartitionId(), actual);
            if (previous != null) assertThat(actual).as("Only exact terminal retransmissions may repeat").isEqualTo(previous);
        }
        assertThat(stages).as("One original TemporalMatch producer stage").hasSize(1);
        assertThat(partitions.values()).extracting(Partition::workerId).contains("local-worker-1", "local-worker-2");
        var incarnations = partitions.values().stream().collect(java.util.stream.Collectors.groupingBy(
                Partition::workerId, java.util.stream.Collectors.mapping(
                        partition -> partition.attempt().getWorkerExecutionIdentity(), java.util.stream.Collectors.toSet())));
        assertThat(incarnations.values()).allSatisfy(identities -> assertThat(identities).hasSize(1));
        assertThat(partitions.values().stream().map(partition ->
                partition.attempt().getWorkerExecutionIdentity().getIncarnationId()).distinct().count())
                .isGreaterThanOrEqualTo(2);
        assertThat(partitions.values().stream().mapToLong(Partition::referenceRows).reduce(0, Math::addExact))
                .as("Exact union of positive output across distinct original admitted partitions")
                .isEqualTo(expectedReferenceRows);
    }

    static long matchRows(TaskReport report) {
        return report.getNativeTaskStats().getOperatorStatsList().stream()
                .filter(stat -> "TemporalMatch".equals(stat.getOperatorType())).mapToLong(stat -> {
                    assertThat(stat.getOutputRows()).isNotNegative();
                    return stat.getOutputRows();
                }).reduce(0, Math::addExact);
    }

    private static void requireOriginal(OriginalStageIssuanceBarrier.Issuance admission, Accepted delivery) {
        var attempt = delivery.report().getAttempt();
        assertThat(admission.workerId()).isEqualTo(delivery.workerId());
        assertThat(admission.stageId()).isEqualTo(attempt.getStageId());
        assertThat(admission.partitionId()).isEqualTo(attempt.getPartitionId());
        assertThat(admission.ownerFence()).isEqualTo(attempt.getExecutionOwner().getFencingToken());
        assertThat(admission.workerAdmissionDomain()).isEqualTo(attempt.getWorkerExecutionIdentity().getAdmissionDomainId());
        assertThat(admission.workerIncarnation()).isEqualTo(attempt.getWorkerExecutionIdentity().getIncarnationId());
        assertThat(admission.canonicalSealSha256()).matches("[0-9a-f]{64}");
        assertThat(Sha256Digests.sha256Hex(attempt.toByteArray())).isEqualTo(admission.canonicalAttemptSha256());
    }
}
