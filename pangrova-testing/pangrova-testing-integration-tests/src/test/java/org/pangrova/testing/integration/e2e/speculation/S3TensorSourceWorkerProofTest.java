package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.v2.CoverageReport;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.NativeTaskStats;
import org.pangrova.protocol.v2.SourceSnapshotReport;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit checks of correlation, not actual S3 or Native execution qualification. */
class S3TensorSourceWorkerProofTest {
    @Test
    void exactTwoWorkerSourceRangesAndTerminalAttemptIdentity() {
        var first = issued(1, "one", "object-1", "version");
        var second = issued(2, "two", "object-2", "version");
        var terminals = List.of(terminal(first, 1), terminal(second, 1));
        var result = S3TensorSourceWorkerProof.verify("query", "source", "version", List.of(first, second, first), terminals);
        assertThat(result.splits()).hasSize(2);
        assertThat(result.identities()).hasSize(2);
        assertThatThrownBy(() -> S3TensorSourceWorkerProof.verify("query", "source", "version", List.of(first), terminals))
                .isInstanceOf(AssertionError.class);
        var duplicate = issued(2, "two", "object-1", "version");
        assertThatThrownBy(() -> S3TensorSourceWorkerProof.verify("query", "source", "version", List.of(first, duplicate),
                List.of(terminal(first, 1), terminal(duplicate, 1)))).isInstanceOf(AssertionError.class);
        var foreign = issued(2, "two", "object-2", "successor");
        assertThatThrownBy(() -> S3TensorSourceWorkerProof.verify("query", "source", "version", List.of(first, foreign),
                List.of(terminal(first, 1), terminal(foreign, 1)))).isInstanceOf(AssertionError.class);
    }

    @Test
    void sameImmutableFileAdjacentByteOrRowIntervalsQualifyButOverlapsNeverDo() {
        var first = issued(1, "one", "object", "version");
        var adjacent = interval(issued(2, "two", "object", "version"), 100, false);
        verifyBoth(first, adjacent);
        var overlap = interval(issued(2, "two", "object", "version"), 99, false);
        assertThatThrownBy(() -> verifyBoth(first, overlap)).isInstanceOf(AssertionError.class);
        var versionedFirst = versioned(first, 200);
        var versionedAdjacent = versioned(interval(issued(2, "two", "alias", "version"), 100, false), 200);
        verifyBoth(versionedFirst, versionedAdjacent);
        var versionedOverlap = versioned(interval(issued(2, "two", "alias", "version"), 99, false), 200);
        assertThatThrownBy(() -> verifyBoth(versionedFirst, versionedOverlap)).isInstanceOf(AssertionError.class);
        var wrongSize = versioned(interval(issued(2, "two", "alias", "version"), 100, false), 201);
        assertThatThrownBy(() -> verifyBoth(versionedFirst, wrongSize)).isInstanceOf(AssertionError.class);
        var firstRows = interval(first, 0, true);
        var nextRows = interval(issued(2, "two", "object", "version"), 100, true);
        verifyBoth(firstRows, nextRows);
        var overlapRows = interval(issued(2, "two", "object", "version"), 99, true);
        assertThatThrownBy(() -> verifyBoth(firstRows, overlapRows)).isInstanceOf(AssertionError.class);
        // A format-owned manifest partition is a logical unit, not a byte interval of the shared dataset URI.
        var onePartition = partition(first, 1);
        var otherPartition = partition(issued(2, "two", "object", "version"), 2);
        verifyBoth(onePartition, otherPartition);
        var duplicatePartition = partition(interval(issued(2, "two", "object", "version"), 100, false), 1);
        assertThatThrownBy(() -> verifyBoth(onePartition, duplicatePartition)).isInstanceOf(AssertionError.class);
    }

    @Test
    void missingIncompleteOrDifferentIncarnationTerminalCannotCount() {
        var first = issued(1, "one", "object-1", "version");
        var second = issued(2, "two", "object-2", "version");
        var accepted = List.of(first, second);
        assertThatThrownBy(() -> S3TensorSourceWorkerProof.verify("query", "source", "version", accepted,
                List.of(terminal(first, 1), terminal(second, 0)))).isInstanceOf(AssertionError.class);
        var wrong = terminal(second, 1);
        var changed = new S3TensorSourceWorkerProof.Terminal(second.workerId(), wrong.report().toBuilder()
                .setAttempt(wrong.report().getAttempt().toBuilder().setWorkerExecutionIdentity(
                        wrong.report().getAttempt().getWorkerExecutionIdentity().toBuilder().setIncarnationId("wrong")))
                .build());
        assertThatThrownBy(() -> S3TensorSourceWorkerProof.verify("query", "source", "version", accepted,
                List.of(terminal(first, 1), changed))).isInstanceOf(AssertionError.class);
        var empty = new S3TensorSourceWorkerProof.Terminal(second.workerId(), wrong.report().toBuilder()
                .setNativeTaskStats(NativeTaskStats.getDefaultInstance()).build());
        assertThatThrownBy(() -> S3TensorSourceWorkerProof.verify("query", "source", "version", accepted,
                List.of(terminal(first, 1), empty))).isInstanceOf(AssertionError.class);
    }

    private static void verifyBoth(S3TensorSourceWorkerProof.Issued first, S3TensorSourceWorkerProof.Issued second) {
        S3TensorSourceWorkerProof.verify("query", "source", "version", List.of(first, second),
                List.of(terminal(first, 1), terminal(second, 1)));
    }

    private static S3TensorSourceWorkerProof.Issued interval(S3TensorSourceWorkerProof.Issued issued,
            long start, boolean rows) {
        var split = issued.task().getSplits(0).toBuilder();
        if (rows) {
            split.setFileDetail(org.pangrova.protocol.v2.FileSplitDetail.newBuilder().setPhysicalFileScan(
                    org.pangrova.protocol.v2.PhysicalFileScanDetail.newBuilder().setPhysicalRows(200)
                            .setRowStart(start).setRowEnd(start + 100)));
        } else {
            split.setStartOffset(start);
        }
        return new S3TensorSourceWorkerProof.Issued(issued.workerId(),
                issued.task().toBuilder().setSplits(0, split).build());
    }

    private static S3TensorSourceWorkerProof.Issued versioned(S3TensorSourceWorkerProof.Issued issued, long size) {
        var split = issued.task().getSplits(0).toBuilder().setExactSourceRevision(
                org.pangrova.protocol.v2.ExactObjectRevisionRef.newBuilder()
                        .setProvider(org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_S3)
                        .setObjectKey("object").setVersionId("exact")
                        .setScopeSha256(com.google.protobuf.ByteString.copyFrom(new byte[32])).setSizeBytes(size));
        return new S3TensorSourceWorkerProof.Issued(issued.workerId(),
                issued.task().toBuilder().setSplits(0, split).build());
    }

    private static S3TensorSourceWorkerProof.Issued partition(S3TensorSourceWorkerProof.Issued issued, long id) {
        var split = issued.task().getSplits(0).toBuilder().setFileDetail(
                org.pangrova.protocol.v2.FileSplitDetail.newBuilder().setScanPartition(
                        org.pangrova.protocol.v2.ScanPartitionDetail.newBuilder().setPartitionId(id)
                                .setManifestSha256(org.pangrova.protocol.checksum.ProtocolChecksums.sha256(new byte[]{1}))));
        return new S3TensorSourceWorkerProof.Issued(issued.workerId(),
                issued.task().toBuilder().setSplits(0, split).build());
    }

    private static S3TensorSourceWorkerProof.Issued issued(int worker, String split, String object, String snapshot) {
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId("query").setTaskId("task-" + worker)
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder().setAdmissionDomainId("domain-" + worker)
                        .setIncarnationId("incarnation-" + worker));
        return new S3TensorSourceWorkerProof.Issued("local-worker-" + worker,
                TaskRequest.newBuilder().setAttempt(attempt).addSplits(DataSplit.newBuilder().setSplitId(split)
                        .setDataObjectId(object).setOpaqueLocation("s3://bucket/" + object).setLength(100)
                        .setSourceId("source").setSourceSnapshot(snapshot)).build());
    }

    private static S3TensorSourceWorkerProof.Terminal terminal(S3TensorSourceWorkerProof.Issued issued, long completed) {
        return new S3TensorSourceWorkerProof.Terminal(issued.workerId(),
                TaskReport.newBuilder().setAttempt(issued.task().getAttempt()).setState(TaskState.TASK_STATE_FINISHED)
                        .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                        .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                        .setCoverage(CoverageReport.newBuilder().setCompletionState(CompletionState.COMPLETION_STATE_COMPLETE)
                                .setExpectedWorkUnits(1).setCompletedWorkUnits(completed)
                                .addSourceSnapshots(SourceSnapshotReport.newBuilder().setSourceId("source")
                                        .setSnapshotId("version").setExpectedWorkUnits(1).setCompletedWorkUnits(completed)))
                        .setNativeTaskStats(NativeTaskStats.newBuilder().setRowsRead(1)).build());
    }
}
