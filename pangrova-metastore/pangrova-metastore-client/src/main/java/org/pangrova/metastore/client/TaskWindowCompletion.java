package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.task.TaskWindowChecks;
import org.pangrova.protocol.meta.v1.TaskWindowCompleteAction;
import org.pangrova.protocol.meta.v1.TaskWindowDrainState;
import org.pangrova.protocol.meta.v1.TaskWindowInterval;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowState;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.List;

import static org.pangrova.metastore.client.TaskWindowIntentCodec.frame;
import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Canonical completion intent, original dispatch report and resulting credit custody. */
@Internal
public final class TaskWindowCompletion {
    private static final int MAX_MANIFEST_REF_BYTES = 4096;
    static final int MAX_DEPENDENCY_REPORT_BYTES = 4096;
    static final ByteString DEPENDENCY_PREFIX = ByteString.copyFromUtf8("materialization-dependency/v2/");
    static final ByteString EMPTY_DEPENDENCY_PREFIX = ByteString.copyFromUtf8("materialization-dep-empty/v2/");
    static final ByteString INTERVAL_PREFIX = ByteString.copyFromUtf8("materialization-interval/v1/");
    static final ByteString NATIVE_FULL_PREFIX=ByteString.copyFromUtf8("materialization-native-full/v1/");
    static final ByteString EMPTY_FULL_PREFIX=ByteString.copyFromUtf8("materialization-empty-full/v1/");


    private TaskWindowCompletion() {}

    /** The intent commits the original intervals. Only the report and receipt use their union. */
    static void append(DataOutputStream out, TaskWindowCompleteAction action) throws IOException {
        validate(action);
        attempt(out, action);
        out.writeByte(action.getOutcomeValue());
        out.writeByte(action.getCoverageCount());
        for (var interval : action.getCoverageList()) {
            out.writeInt(interval.getStart());
            out.writeInt(interval.getEnd());
        }
        drainAndWinner(out, action);
        manifest(out, action.getCanonicalOutputManifestRef());
        action.getReportSha256().writeTo(out);
        if (!action.getOriginalMaterializationReport().isEmpty())
            frame(out, action.getOriginalMaterializationReport());
        if (!action.getOriginalPaimonMutationReport().isEmpty())
            frame(out, action.getOriginalPaimonMutationReport());
    }

    static void requirePurpose(TaskWindowMutationRequest input) {
        var prefix=originalPrefix(input.getWindowId());
        boolean dependency=prefix!=null;
        var action = input.getComplete();
        require(dependency == !action.getOriginalMaterializationReport().isEmpty()
                && (!dependency || input.getWindowId().size() == prefix.size() + 96
                    && input.getWindowAttemptNumber() == 1 && action.getSlotIndex() == 0
                    && action.getAttemptNumber() == 1 && action.getWinningAttemptNumber() == 1
                    && action.getOutcome() == TaskWindowOutcome.TASK_WINDOW_OUTCOME_FINISHED
                    && action.getDrainState() == TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_DRAINED),
                "Dependency completion must contain the exact original Native report");
        if(dependency)nativeFragment(action,sourceCount(input.getWindowId()));
        boolean mutation=PaimonDeleteWindow.matches(input.getWindowId());
        require(mutation==!action.getOriginalPaimonMutationReport().isEmpty() && (!mutation
                || input.getWindowAttemptNumber()==1 && action.getSlotIndex()==0 && action.getAttemptNumber()==1
                && action.getWinningAttemptNumber()==1 && action.getOutcome()==TaskWindowOutcome.TASK_WINDOW_OUTCOME_FINISHED
                && action.getDrainState()==TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_DRAINED),
                "Missing or foreign current Paimon mutation report");
        if (mutation) currentDeleteFragment(input);
    }

    private static ByteString originalPrefix(ByteString id){
        for(var prefix:java.util.List.of(DEPENDENCY_PREFIX,EMPTY_DEPENDENCY_PREFIX,INTERVAL_PREFIX,NATIVE_FULL_PREFIX,EMPTY_FULL_PREFIX)){
            if(id.startsWith(prefix))return prefix;
        }
        return null;
    }
    private static int sourceCount(ByteString id){
        if(id.startsWith(EMPTY_FULL_PREFIX) || id.startsWith(EMPTY_DEPENDENCY_PREFIX))return 0;
        return id.startsWith(INTERVAL_PREFIX)?2:1;
    }

    private static ByteString nativeFragment(TaskWindowCompleteAction action,int sources) {
        return nativeFragment(action, sources, action.getOriginalMaterializationReport());
    }

    private static ByteString currentDeleteFragment(TaskWindowMutationRequest input) {
        var action=input.getComplete();
        var raw=action.getOriginalPaimonMutationReport();
        try {
            var original=PaimonDeleteWindow.decode(input.getWindowId(),raw);
            var digest=nativeFragment(action,1,original.report());
            var report=org.pangrova.protocol.v2.TaskReport.parseFrom(original.report());
            require(original.seal().getCanonicalRequestChecksum().getDigest().equals(action.getRequestChecksum()),
                    "DELETE SDK fragment does not belong to the dispatched request");
            require(report.getAttempt().getStageId()==0 && report.getAttempt().getPartitionId()==0,
                    "Foreign original DELETE task output");
            PaimonDeleteWindow.requireCoverage(input.getWindowId(),report.getCoverage());
            return digest;
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Malformed original DELETE report",malformed);
        }
    }

    private static ByteString nativeFragment(TaskWindowCompleteAction action,int sources,ByteString raw) {
        require(raw.size() > 0 && raw.size() <= MAX_DEPENDENCY_REPORT_BYTES,
                "Original dependency report exceeds bounded proof");
        try {
            var ref = ImmutableRootRefCodec.decodeObject(action.getCanonicalOutputManifestRef().toByteArray(),
                    MAX_DEPENDENCY_REPORT_BYTES);
            var report = org.pangrova.protocol.v2.TaskReport.parseFrom(raw);
            var manifest = report.getOutputManifestChecksum();
            var coverage = report.getCoverage();
            require(ref.revision().sizeBytes() == raw.size()
                    && ref.contentSha256().equals(org.pangrova.common.crypto.Sha256Digests.sha256Hex(raw.toByteArray()))
                    && report.toByteString().equals(raw) && report.getUnknownFields().asMap().isEmpty()
                    && report.getState() == org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED
                    && report.getReportOrigin() == org.pangrova.protocol.v2.TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE
                    && report.getExecutionDrainState() == org.pangrova.protocol.v2.ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED
                    && report.hasNativeTaskStats() && !report.hasError()
                    && coverage.getCompletionState() == org.pangrova.protocol.v2.CompletionState.COMPLETION_STATE_COMPLETE
                    && coverage.getExpectedWorkUnits() > 0
                    && coverage.getExpectedWorkUnits() == coverage.getCompletedWorkUnits()
                    && coverage.getSourceSnapshotsCount() == sources && coverage.getCoverageRatio() == 1.0
                    && coverage.getSourceSnapshotsList().stream().map(v->v.getSourceId()).distinct().count()==coverage.getSourceSnapshotsCount()
                    && coverage.getSourceSnapshotsList().stream().allMatch(v->!v.getSourceId().isBlank()&&!v.getSnapshotId().isBlank()
                            &&v.getExpectedWorkUnits()>0&&v.getExpectedWorkUnits()==v.getCompletedWorkUnits())
                    && (sources==0 ? coverage.getExpectedWorkUnits()==1 :
                        coverage.getSourceSnapshotsList().stream().mapToLong(v->v.getExpectedWorkUnits()).reduce(0L,Math::addExact)==coverage.getExpectedWorkUnits())
                    && report.hasOutputManifestChecksum()
                    && manifest.getAlgorithmValue() == 1 && TaskWindowChecks.validDigest(manifest.getDigest()),
                    "Foreign original dependency Native output");
            return manifest.getDigest();
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Malformed original dependency report", malformed);
        }
    }

    /** The stored dispatch supplies taskId on the server. Never mint a missing report or infer drain. */
    static void requireReport(TaskWindowMutationRequest draft, String taskId) {
        var digest = reportDigest(draft, taskId);
        require(CoordinatorMembershipIntentCodec.digestEquals(digest, draft.getComplete().getReportSha256()),
                "Task window report does not match the original dispatch");
    }

    static ByteString reportDigest(TaskWindowMutationRequest draft, String taskId) {
        require(draft.hasComplete() && TaskWindowIntentCodec.validTask(taskId), "Missing original dispatch task");
        requirePurpose(draft);
        var action = draft.getComplete();
        long claim = coverage(action.getCoverageList(), false);
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeBytes("PANGROVA-META-TASK-WINDOW-REPORT-V1\0");
            frame(out, draft.getExecutionIdBytes());
            frame(out, draft.getWindowId());
            out.writeInt(draft.getWindowAttemptNumber());
            attempt(out, action);
            frame(out, ByteString.copyFromUtf8(taskId));
            out.writeByte(action.getOutcomeValue());
            drainAndWinner(out, action);
            out.writeLong(claim);
            manifest(out, action.getCanonicalOutputManifestRef());
            if (!action.getOriginalMaterializationReport().isEmpty()) {
                out.writeByte(0x7d);
                nativeFragment(action,sourceCount(draft.getWindowId())).writeTo(out);
            } else if (!action.getOriginalPaimonMutationReport().isEmpty()) {
                out.writeByte(0x7d);
                currentDeleteFragment(draft).writeTo(out);
            }
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
        return WorkerRegistryIntentCodec.sha256(ByteString.copyFrom(bytes.toByteArray()));
    }

    private static void attempt(DataOutputStream out, TaskWindowCompleteAction action) throws IOException {
        out.writeInt(action.getSlotIndex());
        out.writeInt(action.getAttemptNumber());
        action.getAttemptId().writeTo(out);
        action.getRequestChecksum().writeTo(out);
    }

    private static void drainAndWinner(DataOutputStream out, TaskWindowCompleteAction action) throws IOException {
        out.writeByte(action.getDrainStateValue());
        out.writeBoolean(action.hasWinningAttemptNumber());
        if (action.hasWinningAttemptNumber()) out.writeInt(action.getWinningAttemptNumber());
    }

    private static void manifest(DataOutputStream out, ByteString ref) throws IOException {
        out.writeBoolean(!ref.isEmpty());
        if (!ref.isEmpty()) frame(out, ref);
    }

    private static long validate(TaskWindowCompleteAction action) {
        require(action.hasOwnerFence() && action.hasSlotIndex() && action.getSlotIndex() >= 0
                && action.getSlotIndex() < 64
                && action.getAttemptNumber() > 0 && action.getAttemptNumber() <= 4
                && TaskWindowChecks.validAttemptId(action.getAttemptId())
                && TaskWindowChecks.validDigest(action.getRequestChecksum())
                && TaskWindowChecks.validDigest(action.getReportSha256()), "Invalid task completion identity");
        require(action.getDrainState() != TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_UNSPECIFIED
                && action.getDrainState() != TaskWindowDrainState.UNRECOGNIZED, "Invalid task drain state");
        long claim = coverage(action.getCoverageList(), false);
        var output = action.getCanonicalOutputManifestRef();
        switch (action.getOutcome()) {
            case TASK_WINDOW_OUTCOME_FINISHED -> require((claim & (1L << action.getSlotIndex())) != 0
                    && action.getWinningAttemptNumber() == action.getAttemptNumber() && !output.isEmpty(),
                    "Missing task winner, coverage or output");
            case TASK_WINDOW_OUTCOME_FAILED -> require(claim == 0 && !action.hasWinningAttemptNumber(),
                    "Failed task claimed coverage or a winner");
            case TASK_WINDOW_OUTCOME_CANCELLED, TASK_WINDOW_OUTCOME_UNKNOWN ->
                require(claim == 0 && !action.hasWinningAttemptNumber() && output.isEmpty(),
                        "Cancelled or unknown task claimed a result");
            default -> throw new IllegalArgumentException("Invalid task outcome");
        }
        if (!output.isEmpty()) requireManifest(output);
        return claim;
    }

    private static void requireManifest(ByteString output) {
        require(output.size() <= MAX_MANIFEST_REF_BYTES, "Oversized task output manifest reference");
        try {
            var ref = ImmutableRootRefCodec.decodeObject(output.toByteArray(), 16L * 1024 * 1024);
            require(!ref.revision().scopeSha256().equals("0".repeat(64))
                    && !ref.contentSha256().equals("0".repeat(64)), "Missing task output commitment");
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Malformed task output manifest reference", malformed);
        }
    }

    private static long coverage(List<TaskWindowInterval> intervals, boolean merged) {
        require(intervals.size() <= 64, "Too many task coverage intervals");
        long bits = 0;
        int next = 0;
        for (var interval : intervals) {
            int start = interval.getStart();
            int end = interval.getEnd();
            require(interval.hasStart() && interval.hasEnd() && start >= next && start <= end && end < 64,
                    "Invalid task coverage interval");
            bits |= (-1L << start) & (-1L >>> (Long.SIZE - 1 - end));
            next = end + (merged ? 2 : 1);
        }
        return bits;
    }

    /** The common envelope has already verified the operation, selected revision, bitmap and frontier. */
    public static void requireReceipt(TaskWindowMutationRequest original, TaskWindowMutationReceipt receipt,
            long bits) {
        requirePurpose(original);
        var action = original.getComplete();
        long claim = validate(action);
        var result = receipt.getCompleted();
        TaskWindowChecks.requireOwner(original, result.getOwnerFence());
        require(original.hasComplete() && receipt.hasCompleted()
                && result.getOwnerFence().equals(action.getOwnerFence())
                && result.hasSlotIndex() && result.getSlotIndex() == action.getSlotIndex()
                && result.getAttemptNumber() == action.getAttemptNumber()
                && result.getAttemptId().equals(action.getAttemptId())
                && result.getRequestChecksum().equals(action.getRequestChecksum())
                && result.getOutcome() == action.getOutcome() && result.getDrainState() == action.getDrainState()
                && result.hasWinningAttemptNumber() == action.hasWinningAttemptNumber()
                && result.getWinningAttemptNumber() == action.getWinningAttemptNumber()
                && result.getCanonicalOutputManifestRef().equals(action.getCanonicalOutputManifestRef())
                && result.getReportSha256().equals(action.getReportSha256()), "Foreign task completion receipt");
        require(coverage(result.getCoverageList(), true) == claim && (bits & claim) == claim,
                "Task completion lost or changed coverage");
        requireCustody(action, receipt, bits, claim);
    }

    private static void requireCustody(TaskWindowCompleteAction action, TaskWindowMutationReceipt receipt,
            long bits, long claim) {
        int slots = receipt.getSlotsReserved();
        long credits = receipt.getCreditsUsed();
        // Additional coverage needs a different completed slot that also covered itself.
        require(slots > 0 && (bits == claim || (slots > 1 && bits != (1L << action.getSlotIndex()))),
                "Task completion lacks a reservation");
        boolean complete = receipt.getState() == TaskWindowState.TASK_WINDOW_STATE_COMPLETE;
        if (complete) {
            require(claim != 0 && (bits & (bits + 1)) == 0 && slots <= receipt.getConfirmedFrontier(),
                    "Incomplete task window frontier");
        } else {
            require(receipt.getState() == TaskWindowState.TASK_WINDOW_STATE_OPEN && bits != -1L,
                    "Invalid task window completion state");
        }
        boolean returned = action.getOutcome() != TaskWindowOutcome.TASK_WINDOW_OUTCOME_UNKNOWN
                && action.getDrainState() == TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_DRAINED;
        // A superseded dispatch or another slot can retain credit even after this attempt drained.
        if (returned) {
            require(credits < TaskWindowChecks.MAX_CREDITS
                    && (slots > 1 || action.getAttemptNumber() > 1 || credits == 0), "Task credit was not returned");
        } else {
            require(credits > 0, "Unproven task credit release");
        }
        require(receipt.getReleased() == (complete && credits == 0), "Inconsistent task window release");
    }
}
