package org.pangrova.protocol.write;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.v2.CoverageReport;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThatCode;

class NativeWriteMetadataReceiptsTest {
    @Test
    void joinsActualClosedManifestShapeAndOrdinaryAbsentChecksumPaths() throws Exception {
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId("query").setTaskId("task")
                .setPlanEpoch(1).setFencingToken(1).build();
        var request = TaskRequest.newBuilder().setAttempt(attempt).setTaskKind(TaskKind.TASK_KIND_WRITE).build();
        byte[] manifest = "[]".getBytes(StandardCharsets.UTF_8);
        var report = TaskReport.newBuilder().setAttempt(attempt).setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setCoverage(CoverageReport.newBuilder().setCompletionState(CompletionState.COMPLETION_STATE_COMPLETE))
                .setNativeTaskStats(NativeTaskStats.newBuilder())
                .setOutputManifestChecksum(ProtocolChecksums.sha256(manifest)).build();
        var reopened = TaskReport.parseFrom(report.toByteArray());
        assertThatCode(() -> NativeWriteMetadataReceipts.require(request, reopened, manifest))
                .doesNotThrowAnyException();
        assertThatCode(() -> NativeWriteMetadataReceipts.requireIfPresent(request,
                reopened.toBuilder().clearOutputManifestChecksum().build(), manifest)).doesNotThrowAnyException();
    }
}
