package org.pangrova.coordinator.query.task;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.rest.task.TaskAttemptDescriptor;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.v2.OperatorStats;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.query.profiling.OperatorStatsSource.Attempt;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class QueryOperatorStatsRegistryTest {

    @Test
    void aLateOlderReportCannotOverwriteTheFullLatestAttempt() {
        var registry = new QueryOperatorStatsRegistry();
        var attempt = attempt(2, 3, 4, "first");
        registry.record(attempt, report(attempt, 3, "FINISHED", stats(40)), null);
        registry.record(attempt, report(attempt, 2, "RUNNING", stats(10)), null);
        registry.record(attempt, report(attempt, 4, "FINISHED", NativeTaskStats.getDefaultInstance()), null);

        assertThat(registry.attemptStats("query")).singleElement().satisfies(sample -> {
            assertThat(sample.stageId()).isEqualTo(2);
            assertThat(sample.partitionId()).isEqualTo(3);
            assertThat(sample.attemptId()).isEqualTo(4);
            assertThat(sample.planEpoch()).isEqualTo(1);
            assertThat(sample.reportSequence()).isEqualTo(3);
            assertThat(sample.reportState()).isEqualTo("FINISHED");
            assertThat(sample.backpressureWaitMs()).isEqualTo(5);
            assertThat(sample.operators()).singleElement().satisfies(metric ->
                    assertThat(metric.outputRows()).isEqualTo(40));
        });
    }

    @Test
    void sameNamedOperatorsAndRetriedAttemptsRemainDistinct() {
        var registry = new QueryOperatorStatsRegistry();
        var original = attempt(0, 2, 0, "original");
        var retry = attempt(0, 2, 1, "retry");
        var downstream = attempt(1, 2, 0, "downstream");
        var twoOperators = stats(8).toBuilder().addOperatorStats(OperatorStats.newBuilder()
                .setPlanNodeId("node-1").setOperatorType("Project").setOutputRows(7)).build();
        registry.record(downstream, report(downstream, 1, "FINISHED", stats(11)), null);
        registry.record(original, report(original, 3, "CANCELLED", stats(6)), null);
        registry.record(retry, report(retry, 3, "FINISHED", twoOperators), null);

        assertThat(registry.attemptStats("query")).extracting(Attempt::taskId)
                .containsExactly("original", "retry", "downstream");
        assertThat(registry.attemptStats("query").get(1).operators()).hasSize(2);
    }

    @Test
    void onlyMeasuredCallbackCostsReachTheExactAttempt() {
        var registry = new QueryOperatorStatsRegistry();
        var id = attempt(0, 0, 0, "udf");
        var cost = org.pangrova.protocol.v2.JvmFunctionStats.newBuilder()
                .setKind(org.pangrova.protocol.v2.JvmFunctionStats.Kind.GOVERNED)
                .setRows(7).setBatches(2).setTransportNanos(59).setCopiedBytes(24);
        var measured = stats(1).toBuilder().addOperatorStats(OperatorStats.newBuilder()
                .setOperatorType("Project").setPlanNodeId("ai").addJvmFunctions(cost)).build();
        registry.record(id, report(id, 1, "FINISHED", measured), null);
        var ops = registry.attemptStats("query").get(0).operators();
        assertThat(ops.get(0).jvmFunctions()).isEmpty();
        assertThat(ops.get(1).jvmFunctions()).singleElement().satisfies(value -> {
            assertThat(value.kind()).isEqualTo("GOVERNED");
            assertThat(value.rows()).isEqualTo(7);
            assertThat(value.transportNanos()).isEqualTo(59);
            assertThat(value.copiedBytes()).isEqualTo(24);
            assertThat(value.allocatedBytes()).isNull();
        });
    }

    @Test
    void absentAndEmptyReportsProvideNoTelemetry() {
        var registry = new QueryOperatorStatsRegistry();
        var attempt = attempt(0, 0, 0, "empty");
        registry.record(attempt, report(attempt, 1, "RUNNING", NativeTaskStats.getDefaultInstance()), null);
        assertThat(registry.attemptStats("absent")).isEmpty();
        assertThat(registry.attemptStats("query")).isEmpty();
    }

    @Test
    void failedAttemptCanReportObjectReadsBeforeVeloxProducesOperatorStats() {
        var registry = new QueryOperatorStatsRegistry();
        var issued = attempt(1, 2, 0, "failed-open");
        var evidence = org.pangrova.protocol.v2.TaskReport.newBuilder()
                .setAttempt(issued).setState(org.pangrova.protocol.v2.TaskState.TASK_STATE_FAILED)
                .setNativeObjectReads(org.pangrova.protocol.v2.NativeObjectReadStats.newBuilder()
                        .setMetadataCalls(1).setFailedCalls(1))
                .build();
        registry.record(issued, report(issued, 2, "FAILED", null), evidence);
        registry.record(issued, report(issued, 1, "RUNNING", stats(22)), null);

        assertThat(registry.attemptStats("query")).singleElement().satisfies(sample -> {
            assertThat(sample.reportSequence()).isEqualTo(2L);
            assertThat(sample.operators()).isEmpty();
            assertThat(sample.nativeArtifactCache()).isNull();
            assertThat(sample.nativeObjectReads().metadataCalls()).isOne();
            assertThat(sample.nativeObjectReads().failedCalls()).isOne();
        });
    }

    @Test
    void nativeFlightPhasesSurviveTheBinaryReportWithNoOperatorCounters() throws Exception {
        var registry = new QueryOperatorStatsRegistry();
        var issued = attempt(1, 0, 0, "output");
        var report = org.pangrova.protocol.v2.TaskReport.newBuilder().setAttempt(issued)
                .setState(org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED)
                .setNativeResultDelivery(org.pangrova.protocol.v2.NativeResultDeliveryStats.newBuilder()
                        .setPayloadBatches(2).setFirstPayloadNanos(10).setProducerEofNanos(30)
                        .setTransportCompleteNanos(40)).build();
        var original = TaskStatusReport.fromEvidence(issued, "OUTPUT", "worker", "FINISHED",
                null, null, null, 2, 1000, org.pangrova.protocol.rest.task.TaskReportEvidence.encode(report));
        var decoded = org.pangrova.protocol.rest.task.TaskStatusWire.decode(
                org.pangrova.protocol.rest.task.TaskStatusWire.encode(original));

        registry.record(issued, decoded, decoded.canonicalStatus());

        assertThat(registry.attemptStats("query")).singleElement().satisfies(sample -> {
            assertThat(sample.taskId()).isEqualTo("output");
            assertThat(sample.nativeResultDelivery()).isEqualTo(
                    new org.pangrova.query.profiling.OperatorStatsSource.ResultDelivery(2, 10L, 30, 40));
        });
    }

    @Test
    void acceptedCanonicalStatisticsProjectToTheSameAttemptProfile() throws Exception {
        var registry = new QueryOperatorStatsRegistry();
        var issued = attempt(1, 2, 0, "native");
        var report = org.pangrova.protocol.v2.TaskReport.newBuilder().setAttempt(issued)
                .setState(org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED)
                .setNativeTaskStats(stats(22).toBuilder().setElapsedTimeMs(21).setCpuTimeMs(7)).build();
        var original = TaskStatusReport.fromEvidence(issued, "COMPUTE", "worker", "FINISHED",
                null, null, null, 2, 1000, org.pangrova.protocol.rest.task.TaskReportEvidence.encode(report));
        var decoded = org.pangrova.protocol.rest.task.TaskStatusWire.decode(
                org.pangrova.protocol.rest.task.TaskStatusWire.encode(original));
        assertThat(decoded.supplementalStats()).isNull();

        registry.record(issued, decoded, decoded.canonicalStatus());

        assertThat(registry.attemptStats("query")).singleElement().satisfies(sample -> {
            assertThat(sample.reportSequence()).isEqualTo(2L);
            assertThat(sample.elapsedTimeMs()).isEqualTo(21L);
            assertThat(sample.cpuTimeMs()).isEqualTo(7L);
            assertThat(sample.backpressureWaitMs()).isEqualTo(5L);
            assertThat(sample.operators()).singleElement().satisfies(metric -> {
                assertThat(metric.operatorType()).isEqualTo("TableScan");
                assertThat(metric.planNodeId()).isEqualTo("node-1");
                assertThat(metric.outputRows()).isEqualTo(22L);
                assertThat(metric.blockedNanos()).isEqualTo(97_000_000L);
                assertThat(metric.waitForProducerNanos()).isEqualTo(74_000_000L);
                assertThat(metric.waitForConsumerNanos()).isEqualTo(5_000_000L);
                assertThat(metric.waitForSplitNanos()).isEqualTo(7_000_000L);
                assertThat(metric.waitForConnectorNanos()).isEqualTo(2_000_000L);
            });
        });
    }

    @Test
    void cacheActivitySurvivesEmptyOperatorsAndStaleSupplementalReports() {
        var registry = new QueryOperatorStatsRegistry();
        var issued = attempt(1, 2, 0, "reader");
        var sample = NativeTaskStats.newBuilder().setCacheHitCount(2).setCacheMissCount(1)
                .setCacheHitBytes(128).setCacheMissBytes(64).setCacheEvictionCount(3)
                .setCacheAdmissionRejectionCount(4).build();
        var canonical = org.pangrova.protocol.v2.TaskReport.newBuilder().setAttempt(issued)
                .setNativeTaskStats(sample).build();
        registry.record(issued, report(issued, 2, "FINISHED", null), canonical);
        registry.record(issued, report(issued, 1, "RUNNING", stats(9)), null);
        assertThat(registry.attemptStats("query")).singleElement().satisfies(profile -> {
            assertThat(profile.operators()).isEmpty();
            assertThat(profile.reportSequence()).isEqualTo(2);
            assertThat(profile.elapsedTimeMs()).isNull();
            assertThat(profile.cpuTimeMs()).isNull();
            assertThat(profile.backpressureWaitMs()).isNull();
            var cache = profile.nativeArtifactCache();
            assertThat(cache.hitCount()).isEqualTo(2);
            assertThat(cache.missCount()).isOne();
            assertThat(cache.hitBytes()).isEqualTo(128);
            assertThat(cache.missBytes()).isEqualTo(64);
            assertThat(cache.evictions()).isEqualTo(3);
            assertThat(cache.admissionRejections()).isEqualTo(4);
        });
    }

    private static TaskAttemptId attempt(int stage, int partition, int number, String taskId) {
        return TaskAttemptId.newBuilder().setQueryOrJobId("query").setStageId(stage).setPartitionId(partition)
                .setPlanEpoch(1).setAttemptId(number).setFencingToken(1).setTaskId(taskId).build();
    }

    private static TaskStatusReport report(TaskAttemptId attempt, long sequence, String state, NativeTaskStats stats) {
        return new TaskStatusReport(attempt.getTaskId(), attempt.getQueryOrJobId(), attempt.getStageId(),
                attempt.getPartitionId(), "COMPUTE", "worker", state, stats,
                null, null, sequence, 1L, null, Map.of(),
                new TaskAttemptDescriptor(attempt.getPlanEpoch(), attempt.getAttemptId(), attempt.getFencingToken()));
    }

    private static NativeTaskStats stats(long rows) {
        return NativeTaskStats.newBuilder().setBackpressureWaitMs(5)
                .addOperatorStats(OperatorStats.newBuilder().setPlanNodeId("node-1")
                        .setOperatorType("TableScan").setOutputRows(rows)
                        .setBlockedNanos(97_000_000).setWaitForProducerNanos(74_000_000)
                        .setWaitForConsumerNanos(5_000_000).setWaitForSplitNanos(7_000_000)
                        .setWaitForConnectorNanos(2_000_000)).build();
    }
}
