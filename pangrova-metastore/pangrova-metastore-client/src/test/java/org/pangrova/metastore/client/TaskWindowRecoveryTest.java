package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.metastore.client.task.ExternalWriteReservation;
import org.pangrova.metastore.client.task.TaskWindowChecks;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.RealtimeEventAdmission;
import org.pangrova.protocol.catalog.WorkerTerminalTaskReports;
import org.pangrova.protocol.v2.CdcEventTimeReport;
import org.pangrova.protocol.v2.CdcRangeEventTime;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadTaskWindowRequest;
import org.pangrova.protocol.meta.v1.ReadTaskWindowResponse;
import org.pangrova.protocol.meta.v1.ResolveTaskWindowRequest;
import org.pangrova.protocol.meta.v1.ResolveTaskWindowResponse;
import org.pangrova.protocol.meta.v1.TaskWindowAttemptState;
import org.pangrova.protocol.meta.v1.TaskWindowCloseEmptyAction;
import org.pangrova.protocol.meta.v1.TaskWindowClosedEmptyOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowDispatchAction;
import org.pangrova.protocol.meta.v1.TaskWindowWorker;
import org.pangrova.protocol.meta.v1.TaskWindowMissing;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowMutationResponse;
import org.pangrova.protocol.meta.v1.TaskWindowObservation;
import org.pangrova.protocol.meta.v1.TaskWindowOpenAction;
import org.pangrova.protocol.meta.v1.TaskWindowOwnerFence;
import org.pangrova.protocol.meta.v1.TaskWindowReplaceAction;
import org.pangrova.protocol.meta.v1.TaskWindowReplacedOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowReserveAction;
import org.pangrova.protocol.meta.v1.TaskWindowScopeFence;
import org.pangrova.protocol.meta.v1.TaskWindowServiceGrpc;
import org.pangrova.protocol.meta.v1.TaskWindowSinkContract;
import org.pangrova.protocol.meta.v1.TaskWindowSlotObservation;
import org.pangrova.protocol.meta.v1.TaskWindowState;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.source.DataSplitProtoCodec;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.CoverageReport;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.FileFormat;
import org.pangrova.protocol.v2.FileSplitDetail;
import org.pangrova.protocol.v2.IcebergReadMode;
import org.pangrova.protocol.v2.IcebergSplitDetail;
import org.pangrova.protocol.v2.SourceSnapshotReport;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.ExecutionError;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.HexFormat;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class TaskWindowRecoveryTest {
    private static final MetaRoute ROUTE = new MetaRoute(new byte[]{1}, new byte[]{2},
            LiveTaskWindowRecovery.SCOPE.toByteArray(), 1, 1, 1);
    private static final CoordinatorProcessFence OWNER = CoordinatorProcessFence.newBuilder()
            .setIdentity(CoordinatorProcessIdentity.newBuilder().setCoordinatorId("coord").setIncarnation("inc"))
            .setGeneration(4).setToken(7).build();
    private static final ExternalWriteReservation EXPECTED = new ExternalWriteReservation("query",
            ByteString.copyFromUtf8("window"), 1, 8, ByteString.copyFromUtf8("A".repeat(32)), 0, "task-0", 1,
            ByteString.copyFromUtf8("a".repeat(16)));
    private static final ByteString NEXT = ByteString.copyFromUtf8("b".repeat(16));
    private static final ByteString OP = ByteString.copyFromUtf8("replace");
    private static final RaftLogId APPLIED = RaftLogId.newBuilder().setTerm(1).setNodeId(0).setIndex(8).build();

    private static Instant now() { return Instant.now().truncatedTo(ChronoUnit.MICROS); }

    private static TaskAdmissionSealRequest originalSeal(Instant deadline) {
        var attempt = TaskAttemptId.newBuilder().setTaskId("task").setQueryOrJobId("query")
                .setPlanEpoch(1).setControlEpoch(1).setFencingToken(4_294_967_297L)
                .setWorkerExecutionIdentity(WorkerExecutionIdentity.newBuilder()
                        .setAdmissionDomainId("12345678-1234-4234-9234-123456789000")
                        .setIncarnationId("12345678-1234-4234-9234-123456789001"))
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder()
                        .setOwnerId("coord").setOwnerIncarnation("inc").setFencingToken(8));
        return TaskAdmissionSealRequest.newBuilder().setAttempt(attempt)
                .setDeadlineEpochMs(deadline.toEpochMilli()).setProtocol(CanonicalProtocolIdentity.current())
                .setCanonicalRequestChecksum(Checksum.newBuilder()
                        .setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(ByteString.copyFromUtf8("x".repeat(32)))).build();
    }

    private static ExactObjectRevision object(String key, int size) {
        return new ExactObjectRevision(StorageType.S3, "ab".repeat(32), "private/" + key, "v1", size);
    }

    private static TaskReport finished(TaskAdmissionSealRequest seal) {
        return TaskReport.newBuilder().setAttempt(seal.getAttempt()).setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE)
                .setExecutionDrainState(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED)
                .setCoverage(CoverageReport.newBuilder().setCompletionState(CompletionState.COMPLETION_STATE_COMPLETE)
                        .setExpectedWorkUnits(1).setCompletedWorkUnits(1).setCoverageRatio(1.0)).build();
    }

    private static ReadTaskWindow output(Fixture f, TaskAdmissionSealRequest seal) {
        return f.recovery.readOutput(ReadTaskWindow.Source.TABLE_FREE, seal, object("roster", seal.getSerializedSize()),
                Sha256Digests.sha256Hex(seal.toByteArray()), Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
    }

    private static DataSplit physicalRead() {
        var original = object("data/a.parquet", 380);
        String location = "s3://bucket/" + original.objectKey();
        var file = FileSplitDetail.newBuilder().setFileFormat(FileFormat.FILE_FORMAT_PARQUET)
                .setIceberg(IcebergSplitDetail.newBuilder().setReadMode(IcebergReadMode.ICEBERG_READ_MODE_SNAPSHOT)
                        .setSnapshotId(91).setDataFileSizeBytes(380));
        var input = new DataSplitProtoCodec.FileSplitInput("iceberg", "lake.raw.events", "91", location, location,
                0, 380, java.util.Map.of(), file.build());
        var catalog = CatalogExecutionBinding.newBuilder().setCatalogName("lake").setConnectorProvider("iceberg")
                .setCatalogIncarnationId("iceberg-inc").setCatalogRevision(1)
                .setConfigurationFingerprint(ProtocolChecksums.sha256(new byte[32]));
        var raw = DataSplitProtoCodec.buildFileSplit(input).toBuilder().setCatalog(catalog).build();
        return ExactSourceReadContract.attachIceberg(raw, original, "s3://bucket/private");
    }

    @Test
    void eventWindowBindsOneExternalRequestAndItsWorkerOnlyDrain() throws Exception {
        try (var f = new Fixture()) {
            var deadline = now().plusSeconds(5);
            var request = RealtimeEventWindowFixture.request(originalSeal(deadline));
            assertTrue(RealtimeEventAdmission.projection(request, 1).length > 0);
            var cdc = request.getCdcIngest();
            assertThrows(IllegalArgumentException.class, () -> RealtimeEventAdmission.projection(
                    request.toBuilder().setCdcIngest(cdc.toBuilder().setCommitIntentId("different")).build(), 1));
            var unnamed = cdc.getRealtimeOutput().toBuilder()
                    .setCheckpointId(cdc.getRealtimeOutput().getCheckpointId().substring("stream:".length()));
            assertThrows(IllegalArgumentException.class, () -> RealtimeEventAdmission.projection(
                    request.toBuilder().setCdcIngest(cdc.toBuilder().setRealtimeOutput(unnamed)).build(), 1));
            var seal = CanonicalTaskAdmissionSeals.create(request);
            var source = ReadTaskWindow.Source.realtimeEvent(request);
            var roster = object("roster", seal.getSerializedSize());
            var hash = Sha256Digests.sha256Hex(seal.toByteArray());
            var expiry = Instant.ofEpochMilli(seal.getDeadlineEpochMs());
            var window = f.recovery.readOutput(source, seal, roster, hash, expiry);
            var reservation = window.reserve(OP, deadline).original();
            assertEquals(ByteString.copyFromUtf8("realtime-event/v1/").concat(
                    ProtocolChecksums.sha256(seal.toByteArray()).getDigest()), reservation.getWindowId());
            assertEquals(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES,
                    reservation.getReserve().getSink());
            var changed = request.toBuilder().setDeadlineEpochMs(request.getDeadlineEpochMs() + 1).build();
            assertThrows(IllegalArgumentException.class, () -> f.recovery.readOutput(
                    ReadTaskWindow.Source.realtimeEvent(changed), seal, roster, hash, expiry));
            var evidence = CdcEventTimeReport.newBuilder().setSourceProvider("kafka")
                    .setSourceIncarnation("source-incarnation").setFormatId("canal-json")
                    .addRanges(CdcRangeEventTime.newBuilder().setRange(request.getCdcIngest().getRanges(0))).build();
            var report = TaskReport.parseFrom(WorkerTerminalTaskReports.workerExecuted(request, evidence));
            window.validateTerminal(seal, report);
            assertThrows(IllegalArgumentException.class, () -> output(f, seal).validateTerminal(seal, report));
            assertThrows(IllegalArgumentException.class, () -> window.validateTerminal(seal, finished(seal)));
            assertThrows(IllegalArgumentException.class, () -> window.validateTerminal(seal, report.toBuilder()
                    .setCdcEventTime(evidence.toBuilder().setSourceIncarnation("replacement")).build()));
            assertThrows(IllegalArgumentException.class, () -> window.validateTerminal(seal, report.toBuilder()
                    .setOutputManifestChecksum(ProtocolChecksums.sha256(new byte[]{1})).build()));
            var error = ExecutionError.newBuilder().setErrorClass(ErrorClass.ERROR_CLASS_INTERNAL)
                    .setCode("FAILED").setFailedComponent("worker").setMessage("Failed to read offsets").build();
            var failure = TaskReport.parseFrom(WorkerTerminalTaskReports.workerExecutedFailure(
                    request, TaskState.TASK_STATE_FAILED, error));
            window.validateTerminal(seal, failure);
            assertThrows(IllegalArgumentException.class, () -> window.complete(OP, deadline, seal, failure,
                    object("result", failure.getSerializedSize()), Sha256Digests.sha256Hex(failure.toByteArray())));
        }
    }

    @Test
    void insertReservesAnExternalWriteAndCannotBorrowAReadWindow() throws Exception {
        try (var f = new Fixture()) {
            var deadline = now().plusSeconds(5);
            var seal = originalSeal(deadline);
            var window = f.recovery.readOutput(ReadTaskWindow.Source.icebergInsert(), seal,
                    object("roster", seal.getSerializedSize()), Sha256Digests.sha256Hex(seal.toByteArray()),
                    Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
            var write = window.reserve(OP, deadline).original();
            var report = finished(seal).toBuilder()
                    .setNativeTaskStats(org.pangrova.protocol.v2.NativeTaskStats.getDefaultInstance())
                    .setOutputManifestChecksum(ProtocolChecksums.sha256(ByteString.copyFromUtf8("manifest"))).build();
            window.validateTerminal(seal, report);
            assertThrows(IllegalArgumentException.class, () -> output(f, seal).validateTerminal(seal, report));
            assertThrows(IllegalArgumentException.class, () -> window.validateTerminal(seal, finished(seal)));
            assertThrows(IllegalArgumentException.class, () -> window.validateTerminal(seal,
                    report.toBuilder().clearOutputManifestChecksum().build()));
            assertThrows(IllegalArgumentException.class, () -> window.validateTerminal(seal,
                    report.toBuilder().setOutputManifestChecksum(report.getOutputManifestChecksum().toBuilder()
                            .setDigest(ByteString.copyFrom(new byte[32]))).build()));
            var paimon = f.recovery.readOutput(ReadTaskWindow.Source.paimonInsert(), seal,
                    object("roster", seal.getSerializedSize()), Sha256Digests.sha256Hex(seal.toByteArray()),
                    Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
            paimon.validateTerminal(seal, report);
            assertThrows(IllegalArgumentException.class, () -> paimon.validateTerminal(seal, finished(seal)));
            var append = paimon.reserve(OP, deadline).original();
            assertEquals("paimon-insert-output/v1", append.getWindowId().toStringUtf8());
            assertEquals(write.getReserve().getSink(), append.getReserve().getSink());
            assertEquals("iceberg-insert-output/v1", write.getWindowId().toStringUtf8());
            assertEquals(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES,
                    write.getReserve().getSink());
            assertEquals(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_PURE_IDEMPOTENT,
                    output(f, seal).reserve(OP, deadline).original().getReserve().getSink());
        }
    }

    @Test
    void qualityWindowIsExclusiveToTheSignedReadPurpose() {
        var split = physicalRead();
        var counts = ReadTaskWindow.Source.quality(split, 1);
        var samples = ReadTaskWindow.Source.quality(split, 2);
        assertEquals("quality-counts-output/v1", counts.id().toStringUtf8());
        assertEquals("quality-samples-output/v1", samples.id().toStringUtf8());
        assertEquals("iceberg-read-output/v1", ReadTaskWindow.Source.iceberg(split).id().toStringUtf8());
        assertThrows(IllegalArgumentException.class, () -> ReadTaskWindow.Source.quality(split, 0));
        assertThrows(IllegalArgumentException.class, () -> ReadTaskWindow.Source.quality(split, 3));
        assertThrows(IllegalArgumentException.class, () -> ReadTaskWindow.Source.quality(
                split.toBuilder().clearIcebergExactTableRoot().build(), 1));
    }

    @Test
    void managedReadMustDrainItsSingleSelectedSourceAndSnapshot() throws Exception {
        try (var f = new Fixture()) {
            var deadline = now().plusSeconds(5);
            var seal = originalSeal(deadline);
            var split = physicalRead();
            var source = ReadTaskWindow.Source.iceberg(split);
            var window = f.recovery.readOutput(source, seal, object("roster", seal.getSerializedSize()),
                    Sha256Digests.sha256Hex(seal.toByteArray()), Instant.ofEpochMilli(seal.getDeadlineEpochMs()));
            var scope = SourceSnapshotReport.newBuilder().setSourceId(split.getSourceId())
                    .setSnapshotId(split.getSourceSnapshot()).setExpectedWorkUnits(1).setCompletedWorkUnits(1).build();
            var success = finished(seal);
            var coverage = success.getCoverage().toBuilder().addSourceSnapshots(scope);
            var completed = success.toBuilder().setCoverage(coverage).build();
            var original = window.complete(OP, deadline, seal, completed, object("output", completed.getSerializedSize()),
                    Sha256Digests.sha256Hex(completed.toByteArray())).original();
            assertEquals(ByteString.copyFromUtf8("iceberg-read-output/v1"), original.getWindowId());
            assertThrows(IllegalArgumentException.class, () -> output(f, seal).complete(OP, deadline, seal, completed,
                    object("output", completed.getSerializedSize()), Sha256Digests.sha256Hex(completed.toByteArray())));
            for (var changed : java.util.List.of(coverage.clone().clearSourceSnapshots(), coverage.clone()
                    .addSourceSnapshots(scope), coverage.clone().setSourceSnapshots(0, scope.toBuilder()
                            .setSourceId("lake.raw.other")), coverage.clone().setSourceSnapshots(0, scope.toBuilder()
                            .setSnapshotId("92")), coverage.clone().setSourceSnapshots(0, scope.toBuilder()
                            .setCompletedWorkUnits(0)))) {
                var other = success.toBuilder().setCoverage(changed).build();
                assertThrows(IllegalArgumentException.class, () -> window.complete(OP, deadline, seal, other,
                        object("output", other.getSerializedSize()), Sha256Digests.sha256Hex(other.toByteArray())));
            }
            var failed = CoverageReport.newBuilder().setExpectedWorkUnits(1).addFailedWorkUnitIds(split.getSplitId())
                    .setCompletionState(CompletionState.COMPLETION_STATE_PARTIAL)
                    .addSourceSnapshots(scope.toBuilder().setCompletedWorkUnits(0));
            var error = ExecutionError.newBuilder().setErrorClass(ErrorClass.ERROR_CLASS_INTERNAL)
                    .setMessage("Scan failed").setCode("FAILED").setFailedComponent("read");
            var report = success.toBuilder().setState(TaskState.TASK_STATE_FAILED).setCoverage(failed)
                    .setError(error).build();
            var cancel = window.cancel(OP, deadline, seal, report).original().getCancel();
            assertEquals(WorkerRegistryIntentCodec.sha256(report.toByteString()), cancel.getDrainProofSha256());
            failed.setFailedWorkUnitIds(0, "task");
            assertThrows(IllegalArgumentException.class, () -> window.cancel(OP, deadline, seal,
                    report.toBuilder().setCoverage(failed).build()));
        }
    }

    @Test
    void completeRequiresOriginalNativeReportWithExactObjectAndWinner() throws Exception {
        try (var f = new Fixture()) {
            var deadline = now().plusSeconds(5);
            var seal = originalSeal(deadline);
            var window = output(f, seal);
            var report = finished(seal);
            var revision = object("output", report.getSerializedSize());
            var digest = Sha256Digests.sha256Hex(report.toByteArray());
            var request = window.complete(OP, deadline, seal, report, revision, digest).original();
            TaskWindowCompletion.requireReport(request, seal.getAttempt().getTaskId());
            var action = request.getComplete();
            assertEquals(1, action.getWinningAttemptNumber());
            assertEquals(1, action.getCoverageCount());
            assertEquals(0, action.getCoverage(0).getStart());
            assertEquals(0, action.getCoverage(0).getEnd());
            assertEquals(seal.getCanonicalRequestChecksum().getDigest(), action.getRequestChecksum());
            assertEquals(window.dispatch(NEXT, deadline, "worker", "worker.example", 8090)
                    .original().getDispatch().getAttemptId(), action.getAttemptId());
            assertThrows(IllegalArgumentException.class, () -> window.cancel(OP, deadline, seal, report));
            assertThrows(IllegalArgumentException.class, () -> window.complete(OP, deadline, seal, report, revision,
                    "ab".repeat(32)));
            assertThrows(IllegalArgumentException.class, () -> window.complete(OP, deadline, seal, report,
                    object("output", report.getSerializedSize() + 1), digest));
            var other = seal.toBuilder().setDeadlineEpochMs(seal.getDeadlineEpochMs() - 1).build();
            assertThrows(IllegalArgumentException.class, () -> window.complete(OP, deadline, other, report,
                    revision, digest));
        }
    }

    @Test
    void unknownDrainConflictingAttemptAndPartialCoverageNeverReleaseOutput() throws Exception {
        try (var f = new Fixture()) {
            var deadline = now().plusSeconds(5);
            var seal = originalSeal(deadline);
            var window = output(f, seal);
            var good = finished(seal);
            for (var bad : java.util.List.of(
                    good.toBuilder().clearExecutionDrainState().build(),
                    good.toBuilder().setState(TaskState.TASK_STATE_RUNNING).build(),
                    good.toBuilder().setAttempt(seal.getAttempt().toBuilder().setAttemptId(1)).build(),
                    good.toBuilder().setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_RECONCILED).build(),
                    good.toBuilder().clearCoverage().build(),
                    good.toBuilder().setCoverage(good.getCoverage().toBuilder().setCompletedWorkUnits(0)).build(),
                    good.toBuilder().setCoverage(good.getCoverage().toBuilder().setCoverageRatio(Double.NaN)).build(),
                    good.toBuilder().setCoverage(good.getCoverage().toBuilder()
                            .setCompletionState(CompletionState.COMPLETION_STATE_PARTIAL)).build())) {
                assertThrows(IllegalArgumentException.class, () -> window.complete(OP, deadline, seal, bad,
                        object("output", bad.getSerializedSize()), Sha256Digests.sha256Hex(bad.toByteArray())));
                assertThrows(IllegalArgumentException.class, () -> window.cancel(OP, deadline, seal, bad));
            }
            var exit = CanonicalTaskAdmissionSeals.closedWithoutOwner(seal);
            var cancelled = window.cancel(OP, deadline, seal, exit).original().getCancel();
            assertTrue(cancelled.getProvenDrain());
            assertTrue(cancelled.getCancelWindow());
            assertEquals(WorkerRegistryIntentCodec.sha256(exit.toByteString()), cancelled.getDrainProofSha256());
            assertThrows(IllegalArgumentException.class, () -> window.cancel(OP, deadline, seal,
                    exit.toBuilder().clearExecutionDrainState().build()));
            assertThrows(IllegalArgumentException.class, () -> window.cancel(OP, deadline, seal,
                    exit.toBuilder().setAttempt(seal.getAttempt().toBuilder().setPlanEpoch(3)).build()));
            assertThrows(IllegalArgumentException.class, () -> window.complete(OP, deadline, seal, exit,
                    object("output", exit.getSerializedSize()), Sha256Digests.sha256Hex(exit.toByteArray())));
        }
    }

    @Test
    void failedOutputRequiresTheDrainedAttemptAndNoSuccessfulCoverage() throws Exception {
        try (var f = new Fixture()) {
            var deadline = now().plusSeconds(5);
            var seal = originalSeal(deadline);
            var window = output(f, seal);
            var failure = finished(seal).toBuilder().setState(TaskState.TASK_STATE_FAILED)
                    .setCoverage(CoverageReport.newBuilder().setExpectedWorkUnits(1).addFailedWorkUnitIds("task")
                            .setCompletionState(CompletionState.COMPLETION_STATE_PARTIAL))
                    .setError(ExecutionError.newBuilder().setErrorClass(ErrorClass.ERROR_CLASS_INTERNAL)
                            .setMessage("Read failed").setCode("FAILED").setFailedComponent("output")).build();
            var cancelled = window.cancel(OP, deadline, seal, failure).original().getCancel();
            assertEquals(WorkerRegistryIntentCodec.sha256(failure.toByteString()), cancelled.getDrainProofSha256());
            for (var invalid : java.util.List.of(failure.toBuilder().clearError().build(),
                    failure.toBuilder().setCoverage(finished(seal).getCoverage()).build(),
                    failure.toBuilder().setCoverage(failure.getCoverage().toBuilder()
                            .setFailedWorkUnitIds(0, "foreign")).build(),
                    failure.toBuilder().clearExecutionDrainState().build())) {
                assertThrows(IllegalArgumentException.class, () -> window.cancel(OP, deadline, seal, invalid));
            }
        }
    }

    @Test
    void closeEmptyHasTheSameCanonicalCommitmentAsRust() {
        var owner = CoordinatorProcessFence.newBuilder().setIdentity(CoordinatorProcessIdentity.newBuilder()
                .setCoordinatorId("coordinator-a").setIncarnation("coord-inc")).setGeneration(1).setToken(3).build();
        var fence = TaskWindowOwnerFence.newBuilder().setExecutionId("execution-a").setOwnerId("coordinator-a")
                .setOwnerIncarnation("coord-inc").setFencingToken(9);
        var draft = TaskWindowMutationRequest.newBuilder().setRoute(MetaWireCodec.encodeRoute(ROUTE)).setOwner(owner)
                .setOperationId(ByteString.copyFromUtf8("op-empty")).setExecutionId("execution-a")
                .setWindowId(ByteString.copyFromUtf8("window-a")).setWindowAttemptNumber(2)
                .setAbsoluteDeadline(AnchorInstant.newBuilder().setEpochSecond(100).setNano(0))
                .setCloseEmpty(TaskWindowCloseEmptyAction.newBuilder().setOwnerFence(fence).setOpenedRevision(21))
                .build();
        assertEquals("73a8c86d78a3d8233cd485d01954684d966ebe132168e53742489989e33517d8",
                HexFormat.of().formatHex(TaskWindowIntentCodec.digest(draft, draft.getRoute(), owner).toByteArray()));
    }

    @Test
    void closeEmptyRejectsUnboundOrChangedOpeningsBeforeAnyCall() throws Exception {
        try (var f = new Fixture()) {
            var open = f.open();
            var fence = open.getOpen().getOwnerFence();
            var action = TaskWindowCloseEmptyAction.newBuilder().setOwnerFence(fence).setOpenedRevision(7).build();
            var draft = f.draft("close").setCloseEmpty(action).build();
            assertThrows(IllegalArgumentException.class, () -> f.recovery.begin(draft));
            assertThrows(IllegalArgumentException.class, () -> f.recovery.cancel(draft));
            assertThrows(IllegalArgumentException.class, () -> f.recovery.closeEmpty(open));
            for (var invalid : new TaskWindowCloseEmptyAction.Builder[] {
                    action.toBuilder().clearOwnerFence(),
                    action.toBuilder().setOwnerFence(fence.toBuilder().setOwnerIncarnation("other")),
                    action.toBuilder().clearOpenedRevision(), action.toBuilder().setOpenedRevision(0)}) {
                var bad = draft.toBuilder().setCloseEmpty(invalid).build();
                assertThrows(IllegalArgumentException.class, () -> f.recovery.closeEmpty(bad));
            }
            var original = f.recovery.closeEmpty(draft).original();
            assertThrows(IllegalArgumentException.class, () -> f.recovery.closeEmpty(original));
            var different = original.toBuilder().setCloseEmpty(action.toBuilder().setOpenedRevision(8)).build();
            assertThrows(IllegalArgumentException.class, () -> f.recovery.resolve(different, now().plusSeconds(4)));
            f.requireNoCalls();
        }
    }

    @Test
    void closeEmptyOnlyAcceptsAReleasedZeroSlotReceiptAtANewerRevision() throws Exception {
        try (var f = new Fixture()) {
            var fence = f.open().getOpen().getOwnerFence();
            var draft = f.draft("close").setCloseEmpty(TaskWindowCloseEmptyAction.newBuilder()
                    .setOwnerFence(fence).setOpenedRevision(7)).build();
            var pending = f.recovery.closeEmpty(draft);
            var original = pending.original();
            var outcome = TaskWindowClosedEmptyOutcome.newBuilder().setOwnerFence(fence).setOpenedRevision(7).build();
            var result = TaskWindowMutationReceipt.newBuilder().setOperationId(original.getOperationId())
                    .setIntentSha256(original.getIntentSha256()).setOriginalDeadline(original.getAbsoluteDeadline())
                    .setOwner(OWNER).setExecutionId(EXPECTED.executionId()).setWindowId(EXPECTED.windowId())
                    .setWindowAttemptNumber(1).setAppliedRevision(9).setState(TaskWindowState.TASK_WINDOW_STATE_CANCELLED)
                    .setCoverageBitmap(ByteString.copyFrom(new byte[8])).setConfirmedFrontier(0)
                    .setSlotsReserved(0).setCreditsUsed(0).setReleased(true).setClosedEmpty(outcome).build();
            for (var bad : new TaskWindowMutationReceipt.Builder[] {
                    result.toBuilder().clearClosedEmpty(),
                    result.toBuilder().setClosedEmpty(outcome.toBuilder().clearOpenedRevision()),
                    result.toBuilder().setClosedEmpty(outcome.toBuilder().setOpenedRevision(8)),
                    result.toBuilder().setClosedEmpty(outcome.toBuilder().setOwnerFence(fence.toBuilder()
                            .setFencingToken(9))),
                    result.toBuilder().setAppliedRevision(7), result.toBuilder().setAppliedRevision(6),
                    result.toBuilder().setState(TaskWindowState.TASK_WINDOW_STATE_COMPLETE),
                    result.toBuilder().setReleased(false), result.toBuilder().setCreditsUsed(1),
                    result.toBuilder().setSlotsReserved(1), result.toBuilder().clearSlotsReserved(),
                    result.toBuilder().setCoverageBitmap(ByteString.copyFrom(ByteBuffer.allocate(8).putLong(0, 2)))}) {
                var malformed = bad.build();
                assertThrows(IllegalArgumentException.class, () -> TaskWindowChecks.requireReceipt(original, malformed));
            }
            f.service.reply.set(result);
            assertEquals(result, pending.submit().getReceipt());
            assertThrows(IllegalStateException.class, pending::submit);
            assertEquals(result, f.recovery.resolve(original, now().plusSeconds(4)).getReceipt());
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void onlyExplicitAbsenceAllowsInitialSelection() throws Exception {
        try (var f = new Fixture()) {
            var id = EXPECTED.windowId();
            var deadline = now().plusSeconds(4);
            assertThrows(IllegalArgumentException.class,
                    () -> f.recovery.requireUnopened("query", id, 0, deadline));
            assertThrows(IllegalArgumentException.class,
                    () -> f.recovery.requireUnopened("query", ByteString.EMPTY, 1, deadline));
            assertEquals(0, f.service.reads.get());
            assertThrows(IllegalStateException.class,
                    () -> f.recovery.requireUnopened("query", id, 1, deadline));
            f.service.view.updateAndGet(view -> view.toBuilder().setReleased(true).build());
            assertThrows(IllegalStateException.class,
                    () -> f.recovery.requireUnopened("query", id, 1, deadline));
            f.service.selection.set(ReadTaskWindowResponse.getDefaultInstance());
            assertThrows(IllegalStateException.class,
                    () -> f.recovery.requireUnopened("query", id, 1, deadline));
            f.service.selection.set(ReadTaskWindowResponse.newBuilder().setAbsent(
                    org.pangrova.protocol.meta.v1.TaskWindowKnownAbsent.getDefaultInstance()).build());
            f.recovery.requireUnopened("query", id, 1, deadline);
            var selected = f.service.selected.get();
            assertEquals("query", selected.getExecutionId());
            assertEquals(id, selected.getWindowId());
            assertEquals(1, selected.getWindowAttemptNumber());
            assertEquals(MetaWireCodec.encodeRoute(ROUTE), selected.getRoute());
            assertEquals(MetaWireCodec.encodeInstant(deadline), selected.getAbsoluteDeadline());
            assertEquals(4, f.service.reads.get());
            assertEquals(0, f.service.mutations.get());
        }
    }

    @Test
    void dispatchRejectsForeignOrIncompleteAttemptsBeforeAnyCall() throws Exception {
        try (var f = new Fixture()) {
            var draft = f.dispatch();
            assertThrows(IllegalArgumentException.class, () -> f.recovery.begin(draft));
            assertThrows(IllegalArgumentException.class, () -> f.recovery.dispatch(f.open()));
            assertThrows(IllegalArgumentException.class, () -> f.recovery.dispatch(f.reserve()));
            var action = draft.getDispatch();
            for (var invalid : new TaskWindowDispatchAction[] {
                    action.toBuilder().setOwnerFence(action.getOwnerFence().toBuilder().setOwnerId("other")).build(),
                    action.toBuilder().clearSlotIndex().build(), action.toBuilder().setSlotIndex(64).build(),
                    action.toBuilder().clearAttemptNumber().build(), action.toBuilder().setAttemptNumber(0).build(),
                    action.toBuilder().setAttemptId(NEXT.substring(1)).build(),
                    action.toBuilder().setAttemptId(ByteString.copyFrom(new byte[16])).build(),
                    action.toBuilder().clearTaskId().build(), action.toBuilder().clearPlanRosterSha256().build(),
                    action.toBuilder().setRequestChecksum(ByteString.copyFrom(new byte[32])).build(),
                    action.toBuilder().setWorkerIncarnationSha256(NEXT).build()}) {
                assertThrows(IllegalArgumentException.class,
                        () -> f.recovery.dispatch(draft.toBuilder().setDispatch(invalid).build()));
            }
            f.requireNoCalls();
        }
    }

    @Test
    void networkDispatchSealsTheOriginalWorkerEndpointBeforeSubmittingOrResolving() throws Exception {
        try (var f = new Fixture()) {
            var draft = f.dispatch();
            var worker = TaskWindowWorker.newBuilder().setWorkerId("alpha").setHost("alpha.worker.example")
                    .setHttpPort(8090).build();
            var action = draft.getDispatch().toBuilder();
            for (var invalid : new TaskWindowWorker[] {
                    worker.toBuilder().clearWorkerId().build(), worker.toBuilder().setWorkerId("x".repeat(129)).build(),
                    worker.toBuilder().setHost("https://worker").build(), worker.toBuilder().setHttpPort(0).build(),
                    worker.toBuilder().setHttpPort(65536).build()}) {
                var request = draft.toBuilder().setDispatch(action.setWorker(invalid)).build();
                assertThrows(IllegalArgumentException.class, () -> f.recovery.dispatch(request));
            }
            var request = draft.toBuilder().setDispatch(action.setWorker(worker)).build();
            var original = f.recovery.dispatch(request).original();
            for (var changed : new TaskWindowDispatchAction[] {
                    action.clearWorker().build(),
                    action.setWorker(worker.toBuilder().setWorkerId("beta")).build(),
                    action.setWorker(worker.toBuilder().setHost("beta.worker.example")).build(),
                    action.setWorker(worker.toBuilder().setHttpPort(8091)).build()}) {
                var altered = original.toBuilder().setDispatch(changed).build();
                assertThrows(IllegalArgumentException.class, () -> f.recovery.resolve(altered, now().plusSeconds(4)));
            }
            f.requireNoCalls();
        }
    }

    @Test
    void dispatchResolutionBindsTheTaskWorkerRosterAttemptAndChecksumWithoutSubmitting() throws Exception {
        try (var f = new Fixture()) {
            var draft = f.dispatch();
            var signed = f.recovery.dispatch(draft).original();
            assertThrows(IllegalArgumentException.class, () -> f.recovery.dispatch(signed));
            var action = draft.getDispatch();
            var other = ByteString.copyFromUtf8("c".repeat(32));
            for (var changed : new TaskWindowDispatchAction[] {
                    action.toBuilder().setAttemptId(NEXT).build(), action.toBuilder().setAttemptNumber(2).build(),
                    action.toBuilder().setTaskId("task-1").build(), action.toBuilder().setSlotIndex(1).build(),
                    action.toBuilder().setPlanRosterSha256(other).build(),
                    action.toBuilder().setWorkerIncarnationSha256(other).build(),
                    action.toBuilder().setRequestChecksum(other).build()}) {
                var altered = signed.toBuilder().setDispatch(changed).build();
                assertThrows(IllegalArgumentException.class, () -> f.recovery.resolve(altered, now().plusSeconds(4)));
            }
            f.requireNoCalls();
        }
    }

    @Test
    void compactionGroupRejectsAnotherExecutionOrSubstitutedAttemptBeforeAnyCall() throws Exception {
        try (var f = new Fixture()) {
            var run = java.util.UUID.fromString("02020202-0202-0202-0202-020202020202");
            var table = java.util.UUID.fromString("01010101-0101-0101-0101-010101010101");
            var key = new CompactionWindow(table, run, 7, 3, 4);
            var planning = CompactionWindow.planning(table, run, 7);
            var planningBytes = ByteString.copyFromUtf8("lance-planning/v1\0").concat(ByteString.copyFrom(
                    java.util.HexFormat.of().parseHex("01".repeat(16) + "02".repeat(16)
                            + "000000000000000700000000000000000000000000000000")));
            assertEquals(planningBytes, planning.id());
            org.junit.jupiter.api.Assertions.assertNotEquals(planning.id(), new CompactionWindow(table, run, 7, 0, 0).id());
            assertThrows(IllegalArgumentException.class,
                    () -> new CompactionWindow(table, run, 7, 0, 1, CompactionWindow.Kind.PLANNING));
            var producer = CompactionWindow.finalization(table, run, 7, 1);
            var observer = CompactionWindow.finalization(table, run, 7, 2);
            var producerTask = "lance-finalization-" + run + "-1-" + "a".repeat(32);
            assertEquals(true, producer.matchesControl(producerTask));
            assertEquals(false, observer.matchesControl(producerTask));
            assertEquals(false, planning.matchesControl(producerTask));
            assertEquals(false, producer.matchesControl("lance-recorded-planning-" + run));
            assertThrows(IllegalArgumentException.class, () -> CompactionWindow.finalization(table, run, 7, 0));
            assertThrows(IllegalArgumentException.class, () -> CompactionWindow.finalization(table, run, 7, 3));
            assertEquals(4, java.util.Set.of(planning.id(), producer.id(), observer.id(),
                    new CompactionWindow(table, run, 7, 0, 1).id()).size());
            assertThrows(IllegalArgumentException.class, () -> new CompactionWindow(table, run, 7, 3, 2));
            var encoded = ByteString.copyFromUtf8("table-compaction/v1\0").concat(ByteString.copyFrom(
                    java.util.HexFormat.of().parseHex("01".repeat(16) + "02".repeat(16)
                            + "000000000000000700000000000000030000000000000004")));
            assertEquals(encoded, key.id());
            var draft = f.open().toBuilder().setExecutionId(run.toString()).setWindowId(key.id());
            draft.getOpenBuilder().setSlotCount(1).setExpectedSlots(1).setReservedCredits(1)
                    .getOwnerFenceBuilder().setExecutionId(run.toString());
            var request = draft.build();
            assertEquals(key.id(), f.recovery.begin(request).original().getWindowId());
            assertThrows(IllegalArgumentException.class, () -> f.recovery.begin(
                    request.toBuilder().setExecutionId(table.toString()).build()));
            assertThrows(IllegalArgumentException.class, () -> f.recovery.begin(
                    request.toBuilder().setWindowAttemptNumber(2).build()));
            assertThrows(IllegalArgumentException.class, () -> f.recovery.begin(
                    request.toBuilder().setWindowId(encoded.substring(0, encoded.size() - 1)).build()));
            var dispatch = f.dispatch().toBuilder().setExecutionId(run.toString()).setWindowId(key.id());
            dispatch.getDispatchBuilder().getOwnerFenceBuilder().setExecutionId(run.toString());
            assertThrows(IllegalArgumentException.class, () -> f.recovery.dispatch(dispatch.build()));
            assertEquals(0, f.service.mutations.get());
        }
    }

    @Test
    void compactionDispatchRequiresOriginalOwnerAndLiveWorker() throws Exception {
        try (var f = new Fixture()) {
            var group = new CompactionWindow(java.util.UUID.randomUUID(), java.util.UUID.randomUUID(), 7, 3, 4);
            var snapshot = f.service.view.get().toBuilder().setExecutionId(group.runId().toString())
                    .setWindowId(group.id()).setOpenedRevision(5).setReservedCredits(1)
                    .setSlotCount(1).setExpectedSlots(1);
            snapshot.getOwnerFenceBuilder().setExecutionId(group.runId().toString());
            var digest = ByteString.copyFromUtf8("B".repeat(32));
            snapshot.setPlanRosterSha256(digest);
            var endpoint = TaskWindowWorker.newBuilder().setWorkerId("alpha").setHost("worker.example")
                    .setHttpPort(8123).build();
            var task = "compact-" + java.util.UUID.randomUUID();
            snapshot.getSlotsBuilder(0).setWorker(endpoint).setTaskId(task)
                    .setState(TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_DISPATCHED)
                    .setWorkerIncarnationSha256(snapshot.getParticipantSetSha256()).setPlanRosterSha256(digest)
                    .setRequestChecksum(ByteString.copyFromUtf8("Q".repeat(32)));
            f.service.view.set(snapshot.build());
            var deadline = now().plusSeconds(5);
            var issued = f.recovery.dispatched(group, task, deadline);
            assertEquals(endpoint, issued.worker());
            assertEquals("42".repeat(32), issued.rosterSha256());
            assertEquals(5, issued.revision());
            assertEquals(snapshot.getOwnerFence(), issued.owner());
            assertThrows(IllegalStateException.class, () -> f.recovery.dispatched(group, "changed", deadline));
            f.service.view.set(snapshot.clone().setReleased(true).build());
            assertThrows(IllegalStateException.class, () -> f.recovery.dispatched(group, task, deadline));
            var slot = snapshot.getSlots(0);
            for (var invalid : new TaskWindowObservation[] {
                    snapshot.clone().clearOpenedRevision().build(),
                    snapshot.clone().setOpenedRevision(APPLIED.getIndex() + 1).build(),
                    snapshot.clone().setWindowId(EXPECTED.windowId()).build(),
                    snapshot.clone().setOwnerFence(snapshot.getOwnerFence().toBuilder().setOwnerId("other")).build(),
                    snapshot.clone().setSlots(0, slot.toBuilder().clearWorker()).build(),
                    snapshot.clone().setSlots(0, slot.toBuilder().clearWorkerIncarnationSha256()).build(),
                    snapshot.clone().setSlots(0, slot.toBuilder().clearPlanRosterSha256()).build(),
                    snapshot.clone().setSlots(0, slot.toBuilder().setAttemptNumber(2)).build()}) {
                f.service.view.set(invalid);
                var failure = assertThrows(io.grpc.StatusRuntimeException.class,
                        () -> f.recovery.dispatched(group, task, deadline));
                assertEquals(Status.Code.DATA_LOSS, failure.getStatus().getCode());
            }
            assertEquals(0, f.service.mutations.get());
        }
    }

    @Test
    void openAndReserveFreezeTheOriginalBeforeTheOnlySubmission() throws Exception {
        try (var f = new Fixture()) {
            for (var draft : new TaskWindowMutationRequest[] {f.open(), f.reserve()}) {
                var pending = f.recovery.begin(draft);
                var original = pending.original();
                assertEquals(draft, original.toBuilder().clearIntentSha256().build());
                assertEquals(32, original.getIntentSha256().size());
                assertEquals(Status.Code.UNAVAILABLE,
                        assertThrows(StatusRuntimeException.class, pending::submit).getStatus().getCode());
                assertEquals(original, f.service.entered.get());
                assertTrue(f.recovery.resolve(original, now().plusSeconds(4)).hasMissing());
                assertThrows(IllegalStateException.class, pending::submit);
            }
            assertEquals(0, f.service.reads.get());
            assertEquals(2, f.service.mutations.get());
            assertEquals(2, f.service.resolutions.get());
        }
    }

    @Test
    void draftsRequireTheSelectedRouteOwnerAndCanonicalDeadlineAndCannotReplace() throws Exception {
        try (var f = new Fixture()) {
            var draft = f.open();
            var replace = TaskWindowReplaceAction.newBuilder().setOwnerFence(draft.getOpen().getOwnerFence())
                    .setSlotIndex(0).setSupersededAttemptNumber(1).setSupersededAttemptId(EXPECTED.attemptId())
                    .setNewAttemptNumber(2).setNewAttemptId(NEXT).setCreditCost(1);
            var signed = f.recovery.begin(draft).original();
            for (var invalid : new TaskWindowMutationRequest[] {
                    signed, draft.toBuilder().setReplace(replace).build(), draft.toBuilder().clearOpen().build(),
                    draft.toBuilder().setRoute(draft.getRoute().toBuilder().setDirectoryRevision(2)).build(),
                    draft.toBuilder().setOwner(OWNER.toBuilder().setToken(9)).build(),
                    draft.toBuilder().clearAbsoluteDeadline().build(),
                    draft.toBuilder().setAbsoluteDeadline(draft.getAbsoluteDeadline().toBuilder().setNano(1)).build(),
                    draft.toBuilder().setWindowAttemptNumber(0).build()}) {
                assertThrows(IllegalArgumentException.class, () -> f.recovery.begin(invalid));
            }
            f.requireNoCalls();
        }
    }

    @Test
    void openRequiresExactScopeBoundedSlotsAndCanonicalManifestBeforeAnyCall() throws Exception {
        try (var f = new Fixture()) {
            var draft = f.open();
            var open = draft.getOpen();
            var manifest = open.getCanonicalRosterManifestRef();
            for (var invalid : new TaskWindowOpenAction[] {
                    open.toBuilder().setOwnerFence(open.getOwnerFence().toBuilder().setOwnerId("other")).build(),
                    open.toBuilder().setScopeFence(open.getScopeFence().toBuilder().setAuthorityEpoch(2)).build(),
                    open.toBuilder().setSlotCount(65).build(), open.toBuilder().setExpectedSlots(3).build(),
                    open.toBuilder().clearExpectedSlots().build(), open.toBuilder().clearReservedCredits().build(),
                    open.toBuilder().setPlanRosterSha256(ByteString.copyFrom(new byte[32])).build(),
                    open.toBuilder().clearParticipantSetSha256().build(),
                    open.toBuilder().setCanonicalRosterManifestRef(manifest.substring(1)).build(),
                    open.toBuilder().setCanonicalRosterManifestRef(manifest.concat(OP)).build()}) {
                assertThrows(IllegalArgumentException.class,
                        () -> f.recovery.begin(draft.toBuilder().setOpen(invalid).build()));
            }
            f.requireNoCalls();
        }
    }

    @Test
    void reservationRequiresAnExactExternalWriteAttemptBeforeAnyCall() throws Exception {
        try (var f = new Fixture()) {
            var draft = f.reserve();
            var reserve = draft.getReserve();
            for (var invalid : new TaskWindowReserveAction[] {
                    reserve.toBuilder().setOwnerFence(reserve.getOwnerFence().toBuilder().setExecutionId("x")).build(),
                    reserve.toBuilder().clearSlotIndex().build(), reserve.toBuilder().setSlotIndex(64).build(),
                    reserve.toBuilder().setAttemptId(ByteString.copyFrom(new byte[16])).build(),
                    reserve.toBuilder().setAttemptId(NEXT.substring(1)).build(),
                    reserve.toBuilder().setCreditCost(0).build(), reserve.toBuilder().clearRosterEntrySha256().build(),
                    reserve.toBuilder().setSink(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_PURE_IDEMPOTENT)
                            .build()}) {
                assertThrows(IllegalArgumentException.class,
                        () -> f.recovery.begin(draft.toBuilder().setReserve(invalid).build()));
            }
            f.requireNoCalls();
        }
    }

    @Test
    void resolutionRejectsChangesToTheOriginalDeadlineOwnerScopeAndActionsWithoutSubmitting() throws Exception {
        try (var f = new Fixture()) {
            var open = f.recovery.begin(f.open()).original();
            var reserve = f.recovery.begin(f.reserve()).original();
            var changedDeadline = MetaWireCodec.decodeInstant(open.getAbsoluteDeadline()).plusSeconds(1);
            for (var altered : new TaskWindowMutationRequest[] {
                    open.toBuilder().setRoute(open.getRoute().toBuilder().setDirectoryRevision(2)).build(),
                    open.toBuilder().setOwner(OWNER.toBuilder().setToken(9)).build(),
                    open.toBuilder().setAbsoluteDeadline(MetaWireCodec.encodeInstant(changedDeadline)).build(),
                    open.toBuilder().setOpen(open.getOpen().toBuilder().setReservedCredits(4)).build(),
                    reserve.toBuilder().setReserve(reserve.getReserve().toBuilder().setAttemptId(NEXT)).build(),
                    reserve.toBuilder().setReserve(reserve.getReserve().toBuilder().setCreditCost(2)).build()}) {
                assertThrows(IllegalArgumentException.class, () -> f.recovery.resolve(altered, now().plusSeconds(4)));
            }
            f.requireNoCalls();
        }
    }

    @Test
    void lostReadWindowMutationsOnlyResolveTheirExactSavedOriginal() throws Exception {
        try (var f = new Fixture()) {
            var deadline = now().plusSeconds(5);
            var seal = originalSeal(deadline);
            var window = output(f, seal);
            var success = finished(seal);
            var output = object("output", success.getSerializedSize());
            var cancelled = CanonicalTaskAdmissionSeals.closedWithoutOwner(seal);
            int count = 0;
            for (var pending : java.util.List.of(
                    window.open(ByteString.copyFromUtf8("open"), deadline),
                    window.reserve(ByteString.copyFromUtf8("reserve"), deadline),
                    window.dispatch(ByteString.copyFromUtf8("dispatch"), deadline, "worker", "worker.example", 8090),
                    window.complete(ByteString.copyFromUtf8("complete"), deadline, seal, success, output,
                            Sha256Digests.sha256Hex(success.toByteArray())),
                    window.cancel(ByteString.copyFromUtf8("cancel"), deadline, seal, cancelled))) {
                byte[] saved = pending.original().toByteArray();
                assertEquals(Status.Code.UNAVAILABLE,
                        assertThrows(StatusRuntimeException.class, pending::submit).getStatus().getCode());
                var exact = TaskWindowMutationRequest.parseFrom(saved);
                assertEquals(exact, f.service.entered.get());
                assertTrue(f.recovery.resolve(exact, now().plusSeconds(4)).hasMissing());
                assertThrows(IllegalStateException.class, pending::submit);
                var changed = exact.toBuilder().setOperationId(ByteString.copyFromUtf8("resend")).build();
                assertThrows(IllegalArgumentException.class, () -> f.recovery.resolve(changed, deadline));
                count++;
                assertEquals(count, f.service.mutations.get());
                assertEquals(count, f.service.resolutions.get());
            }
            assertEquals(0, f.service.reads.get());
        }
    }

    @Test
    void lossAndKnownMissingLeaveTheSingleEntryConsumed() throws Exception {
        try (var f = new Fixture()) {
            var pending = assertInstanceOf(TaskWindowRecovery.Replacement.class, f.prepare());
            assertEquals(Status.Code.UNAVAILABLE,
                    assertThrows(StatusRuntimeException.class, pending::submit).getStatus().getCode());
            assertEquals(pending.original(), f.service.entered.get());
            assertTrue(f.recovery.resolve(pending.original(), now().plusSeconds(4)).hasMissing());
            assertThrows(IllegalStateException.class, pending::submit);
            assertEquals(1, f.service.reads.get());
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
            var altered = pending.original().toBuilder().setWindowId(OP).build();
            assertThrows(IllegalArgumentException.class, () -> f.recovery.resolve(altered, now().plusSeconds(4)));
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void changedOrUncertainAttemptNeverProducesAReplacement() throws Exception {
        try (var f = new Fixture()) {
            var original = f.service.view.get();
            var selected = original.getSlots(0);
            for (var slot : new TaskWindowSlotObservation[] {
                    selected.toBuilder().setState(TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_UNKNOWN).build(),
                    selected.toBuilder().setState(TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_DISPATCHED).build(),
                    selected.toBuilder().setCreditReleased(true).build(),
                    selected.toBuilder().setRequestChecksum(EXPECTED.planRosterSha256()).build(),
                    selected.toBuilder().setSink(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_PURE_IDEMPOTENT).build(),
                    selected.toBuilder().setAttemptId(NEXT).build()}) {
                f.service.view.set(original.toBuilder().setSlots(0, slot).build());
                assertInstanceOf(TaskWindowRecovery.Changed.class, f.prepare());
            }
            f.service.view.set(original.toBuilder().addSlots(selected).setSlotsReserved(2).build());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, f::prepare)
                    .getStatus().getCode());
            f.service.view.set(original.toBuilder().setSlots(0, selected.toBuilder().setSlotIndex(2)).build());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, f::prepare)
                    .getStatus().getCode());
            f.service.view.set(original.toBuilder().setApplied(APPLIED.toBuilder().setIndex(0)).build());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, f::prepare)
                    .getStatus().getCode());
            assertEquals(9, f.service.reads.get());
            assertEquals(0, f.service.mutations.get());
            assertEquals(0, f.service.resolutions.get());
        }
    }

    @Test
    void everyVisibleAttemptHasAnIdentityAndEachUnreleasedAttemptCostsAtLeastOneCredit() throws Exception {
        try (var f = new Fixture()) {
            var original = f.service.view.get();
            var other = original.getSlots(0).toBuilder().setSlotIndex(1).setTaskId("task-1")
                    .setAttemptId(ByteString.copyFromUtf8("c".repeat(16))).setAttemptNumber(4).build();
            var both = original.toBuilder().addSlots(other).setSlotsReserved(2).setCreditsUsed(3).build();
            for (var invalid : new TaskWindowObservation[] {
                    original.toBuilder().setCreditsUsed(0).build(),
                    both.toBuilder().setCreditsUsed(1).build(),
                    both.toBuilder().setSlots(1, other.toBuilder().clearCreditReleased()).build(),
                    both.toBuilder().setSlots(1, other.toBuilder().clearAttemptNumber()).build(),
                    both.toBuilder().setSlots(1, other.toBuilder().setAttemptNumber(5)).build(),
                    both.toBuilder().setSlots(1, other.toBuilder().setAttemptId(ByteString.EMPTY)).build(),
                    both.toBuilder().setSlots(1, other.toBuilder().setAttemptId(ByteString.copyFrom(new byte[16])))
                            .build()}) {
                f.service.view.set(invalid);
                assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, f::prepare)
                        .getStatus().getCode());
            }
            f.service.view.set(both);
            assertInstanceOf(TaskWindowRecovery.Replacement.class, f.prepare());
            assertEquals(8, f.service.reads.get());
            assertEquals(0, f.service.mutations.get());
            assertEquals(0, f.service.resolutions.get());
        }
    }

    @Test
    void aSuccessfulReplacementUsesOneObservationAndOneMutation() throws Exception {
        try (var f = new Fixture()) {
            var pending = assertInstanceOf(TaskWindowRecovery.Replacement.class, f.prepare());
            var receipt = receipt(pending.original(), APPLIED.getIndex() + 1);
            f.service.reply.set(receipt);
            assertEquals(receipt, pending.submit().getReceipt());
            assertEquals(1, f.service.reads.get());
            assertEquals(1, f.service.mutations.get());
            assertEquals(0, f.service.resolutions.get());
            assertEquals(receipt, f.recovery.resolve(pending.original(), now().plusSeconds(4)).getReceipt());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    @Test
    void anotherSlotMayFinishAnOverlappingRangeBeforeReplacementApplies() throws Exception {
        try (var f = new Fixture()) {
            var initial = f.service.view.get();
            var other = initial.getSlots(0).toBuilder().setSlotIndex(1).setTaskId("task-1")
                    .setAttemptId(ByteString.copyFromUtf8("c".repeat(16)))
                    .setState(TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_DISPATCHED)
                    .setPlanRosterSha256(EXPECTED.planRosterSha256()).setRequestChecksum(EXPECTED.planRosterSha256())
                    .setWorkerIncarnationSha256(EXPECTED.planRosterSha256());
            var before = initial.toBuilder().setSlotCount(3).setExpectedSlots(3).setSlotsReserved(2)
                    .setCreditsUsed(2).addSlots(other).build();
            f.service.view.set(before);
            var pending = assertInstanceOf(TaskWindowRecovery.Replacement.class, f.prepare());
            // Slot 1 finishes coverage [0,1] before the slot 0 CAS. Slot 2 is still outstanding.
            var covered = ByteString.copyFrom(ByteBuffer.allocate(Long.BYTES).putLong(3).array());
            var committed = receipt(pending.original(), APPLIED.getIndex() + 2).toBuilder().setSlotsReserved(2)
                    .setCoverageBitmap(covered).setConfirmedFrontier(2).build();
            f.service.reply.set(committed);
            assertEquals(committed, pending.submit().getReceipt());
            assertEquals(committed, f.recovery.resolve(pending.original(), now().plusSeconds(4)).getReceipt());
            f.service.reply.set(committed.toBuilder().setConfirmedFrontier(1).build());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> f.recovery.resolve(pending.original(), now().plusSeconds(4))).getStatus().getCode());
            f.service.view.set(before.toBuilder().setCoverageBitmap(covered).setConfirmedFrontier(2).build());
            assertInstanceOf(TaskWindowRecovery.Changed.class, f.prepare());
            assertEquals(2, f.service.reads.get());
            assertEquals(1, f.service.mutations.get());
            assertEquals(2, f.service.resolutions.get());
        }
    }

    @Test
    void receiptMustFollowTheReadAndResolveMustBindTheOriginalAttempt() throws Exception {
        try (var f = new Fixture()) {
            var pending = assertInstanceOf(TaskWindowRecovery.Replacement.class, f.prepare());
            var original = pending.original();
            var stale = receipt(original, APPLIED.getIndex());
            f.service.reply.set(stale);
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, pending::submit)
                    .getStatus().getCode());
            assertThrows(IllegalStateException.class, pending::submit);
            f.service.reply.set(stale.toBuilder().setAppliedRevision(APPLIED.getIndex() + 1)
                    .setReplaced(stale.getReplaced().toBuilder().setNewAttemptId(EXPECTED.attemptId())).build());
            assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                    () -> f.recovery.resolve(original, now().plusSeconds(4))).getStatus().getCode());
            assertEquals(1, f.service.reads.get());
            assertEquals(1, f.service.mutations.get());
            assertEquals(1, f.service.resolutions.get());
        }
    }

    private static TaskWindowMutationReceipt receipt(TaskWindowMutationRequest original, long revision) {
        return TaskWindowMutationReceipt.newBuilder().setOperationId(OP).setIntentSha256(original.getIntentSha256())
                .setOriginalDeadline(original.getAbsoluteDeadline()).setAppliedRevision(revision).setOwner(OWNER)
                .setExecutionId(EXPECTED.executionId()).setWindowId(EXPECTED.windowId()).setWindowAttemptNumber(1)
                .setState(TaskWindowState.TASK_WINDOW_STATE_OPEN).setCoverageBitmap(ByteString.copyFrom(new byte[8]))
                .setConfirmedFrontier(0).setReleased(false).setCreditsUsed(1).setSlotsReserved(1)
                .setReplaced(TaskWindowReplacedOutcome.newBuilder().setOwnerFence(original.getReplace().getOwnerFence())
                        .setSlotIndex(0).setSupersededAttemptNumber(1).setSupersededAttemptId(EXPECTED.attemptId())
                        .setNewAttemptNumber(2).setNewAttemptId(NEXT).setCreditCost(1)).build();
    }

    private static final class Service extends TaskWindowServiceGrpc.TaskWindowServiceImplBase {
        private final AtomicReference<ReadTaskWindowRequest> selected = new AtomicReference<>();
        private final AtomicReference<ReadTaskWindowResponse> selection = new AtomicReference<>();
        private final AtomicInteger reads = new AtomicInteger();
        private final AtomicInteger mutations = new AtomicInteger();
        private final AtomicInteger resolutions = new AtomicInteger();
        private final AtomicReference<TaskWindowObservation> view = new AtomicReference<>();
        private final AtomicReference<TaskWindowMutationReceipt> reply = new AtomicReference<>();
        private final AtomicReference<TaskWindowMutationRequest> entered = new AtomicReference<>();

        @Override public void readTaskWindow(ReadTaskWindowRequest read, StreamObserver<ReadTaskWindowResponse> out) {
            reads.incrementAndGet();
            selected.set(read);
            var result = selection.get();
            out.onNext(result == null ? ReadTaskWindowResponse.newBuilder().setObservation(view.get()).build() : result);
            out.onCompleted();
        }

        @Override public void mutateTaskWindow(TaskWindowMutationRequest request,
                StreamObserver<TaskWindowMutationResponse> out) {
            mutations.incrementAndGet();
            entered.set(request);
            var result = reply.get();
            if (result == null) {
                out.onError(Status.UNAVAILABLE.asRuntimeException());
                return;
            }
            out.onNext(TaskWindowMutationResponse.newBuilder().setReceipt(result).build());
            out.onCompleted();
        }

        @Override public void resolveTaskWindow(ResolveTaskWindowRequest request,
                StreamObserver<ResolveTaskWindowResponse> out) {
            resolutions.incrementAndGet();
            assertEquals(entered.get(), request.getOriginal());
            var result = reply.get();
            if (result != null) {
                out.onNext(ResolveTaskWindowResponse.newBuilder().setReceipt(result).build());
                out.onCompleted();
                return;
            }
            out.onNext(ResolveTaskWindowResponse.newBuilder().setMissing(TaskWindowMissing.newBuilder()
                    .setOperationId(request.getOriginal().getOperationId())
                    .setIntentSha256(request.getOriginal().getIntentSha256()).setApplied(APPLIED)
                    .setObservedAt(MetaWireCodec.encodeInstant(now()))).build());
            out.onCompleted();
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final Service service = new Service();
        private final io.grpc.Server server;
        private final io.grpc.ManagedChannel channel;
        private final TaskWindowRecovery recovery;

        Fixture() throws Exception {
            var route = MetaWireCodec.encodeRoute(ROUTE);
            var fence = TaskWindowOwnerFence.newBuilder().setExecutionId(EXPECTED.executionId()).setOwnerId("coord")
                    .setOwnerIncarnation("inc").setFencingToken(EXPECTED.fencingToken());
            service.view.set(TaskWindowObservation.newBuilder().setRoute(route).setApplied(APPLIED)
                    .setObservedAt(MetaWireCodec.encodeInstant(now())).setExecutionId(EXPECTED.executionId())
                    .setWindowId(EXPECTED.windowId()).setWindowAttemptNumber(1).setOwnerFence(fence)
                    .setState(TaskWindowState.TASK_WINDOW_STATE_OPEN).setCoverageBitmap(ByteString.copyFrom(new byte[8]))
                    .setConfirmedFrontier(0).setReleased(false).setCreditsUsed(1).setSlotsReserved(1)
                    .setScopeFence(TaskWindowScopeFence.newBuilder().setClusterIncarnation(route.getClusterIncarnation())
                            .setGroupId(route.getGroupId()).setScopeId(route.getScopeId()).setOwnerEpoch(1)
                            .setAuthorityEpoch(1))
                    .setReservedCredits(3).setSlotCount(2).setExpectedSlots(2)
                    .setPlanRosterSha256(EXPECTED.planRosterSha256()).setParticipantSetSha256(EXPECTED.planRosterSha256())
                    .setCanonicalRosterManifestRef(LiveTaskWindowRecovery.manifest())
                    .setExpiresAt(MetaWireCodec.encodeInstant(now().plusSeconds(60)))
                    .addSlots(TaskWindowSlotObservation.newBuilder().setSlotIndex(0).setTaskId(EXPECTED.taskId())
                            .setSink(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES)
                            .setState(TaskWindowAttemptState.TASK_WINDOW_ATTEMPT_STATE_RESERVED)
                            .setAttemptNumber(1).setAttemptId(EXPECTED.attemptId()).setCreditReleased(false)).build());
            String name = InProcessServerBuilder.generateName();
            server = InProcessServerBuilder.forName(name).directExecutor().addService(service).build().start();
            channel = InProcessChannelBuilder.forName(name).directExecutor().disableRetry().build();
            recovery = new ExecutionOwnerClient(channel, ROUTE, OWNER, 8).taskWindows();
        }

        private TaskWindowMutationRequest.Builder draft(String operation) {
            var window = service.view.get();
            return TaskWindowMutationRequest.newBuilder().setRoute(window.getRoute()).setOwner(OWNER)
                    .setExecutionId(window.getExecutionId()).setWindowId(window.getWindowId())
                    .setWindowAttemptNumber(window.getWindowAttemptNumber())
                    .setOperationId(ByteString.copyFromUtf8(operation))
                    .setAbsoluteDeadline(MetaWireCodec.encodeInstant(now().plusSeconds(4)));
        }

        TaskWindowMutationRequest open() {
            var window = service.view.get();
            return draft("open-window").setOpen(TaskWindowOpenAction.newBuilder()
                    .setOwnerFence(window.getOwnerFence()).setScopeFence(window.getScopeFence())
                    .setReservedCredits(window.getReservedCredits()).setSlotCount(window.getSlotCount())
                    .setExpectedSlots(window.getExpectedSlots()).setPlanRosterSha256(window.getPlanRosterSha256())
                    .setParticipantSetSha256(window.getParticipantSetSha256())
                    .setCanonicalRosterManifestRef(window.getCanonicalRosterManifestRef())
                    .setExpiresAt(window.getExpiresAt())).build();
        }

        TaskWindowMutationRequest reserve() {
            var window = service.view.get();
            var slot = window.getSlots(0);
            return draft("reserve-slot").setReserve(TaskWindowReserveAction.newBuilder()
                    .setOwnerFence(window.getOwnerFence()).setSlotIndex(slot.getSlotIndex()).setTaskId(slot.getTaskId())
                    .setSink(slot.getSink()).setRosterEntrySha256(EXPECTED.planRosterSha256())
                    .setCreditCost(1).setAttemptId(slot.getAttemptId())).build();
        }

        TaskWindowMutationRequest dispatch() {
            var window = service.view.get();
            var slot = window.getSlots(0);
            return draft("dispatch-slot").setDispatch(TaskWindowDispatchAction.newBuilder()
                    .setOwnerFence(window.getOwnerFence()).setSlotIndex(slot.getSlotIndex()).setTaskId(slot.getTaskId())
                    .setAttemptNumber(slot.getAttemptNumber()).setAttemptId(slot.getAttemptId())
                    .setWorkerIncarnationSha256(ByteString.copyFromUtf8("w".repeat(32)))
                    .setPlanRosterSha256(window.getPlanRosterSha256())
                    .setRequestChecksum(ByteString.copyFromUtf8("r".repeat(32)))).build();
        }

        void requireNoCalls() {
            assertEquals(0, service.reads.get());
            assertEquals(0, service.mutations.get());
            assertEquals(0, service.resolutions.get());
        }

        TaskWindowRecovery.Selection prepare() {
            return recovery.prepare(EXPECTED, OP, NEXT, 1, now().plusSeconds(4));
        }

        @Override public void close() throws Exception {
            channel.shutdown();
            server.shutdown();
            assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(server.awaitTermination(5, TimeUnit.SECONDS));
        }
    }
}
