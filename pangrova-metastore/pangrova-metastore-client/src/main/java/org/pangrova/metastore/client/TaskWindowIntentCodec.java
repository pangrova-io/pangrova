package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.metastore.client.task.TaskWindowChecks;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.TaskWindowDispatchAction;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowOwnerFence;
import org.pangrova.protocol.meta.v1.TaskWindowReplaceAction;
import org.pangrova.protocol.meta.v1.TaskWindowReserveAction;
import org.pangrova.protocol.meta.v1.TaskWindowSinkContract;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;
import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.requireOpaque;

/** Canonical TaskWindowIntent::append bytes. Routing is verified independently of the stable digest. */
final class TaskWindowIntentCodec {
    private static final int MAX_HTTP_PORT = 65_535;

    private TaskWindowIntentCodec() {}

    static ByteString digest(TaskWindowMutationRequest input, ReadRoute route, CoordinatorProcessFence owner) {
        require(input.getRoute().equals(route) && input.getOwner().equals(owner)
                && input.hasAbsoluteDeadline() && input.getWindowAttemptNumber() != 0, "Foreign task window");
        MetaWireCodec.requireKnown(input);
        requireOpaque(input.getOperationId());
        requireOpaque(input.getWindowId());
        CompactionWindow.validate(input);
        AnchorIdentity.requireOrdinaryExecution(input.getExecutionId());
        var deadline = MetaWireCodec.decodeInstant(input.getAbsoluteDeadline());
        ExecutionOwnerIntentCodec.requireMicros(deadline);
        var body = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(body)) {
            out.writeBytes("PANGROVA-META-TASK-WINDOW-INTENT-V1\0");
            frame(out, input.getOperationId());
            frame(out, input.getExecutionIdBytes());
            frame(out, input.getWindowId());
            out.writeInt(input.getWindowAttemptNumber());
            CoordinatorMembershipIntentCodec.fence(out, owner);
            out.writeLong(deadline.getEpochSecond());
            out.writeInt(deadline.getNano());
            switch (input.getActionCase()) {
                case OPEN -> {
                    owner(out, input, 1, input.getOpen().getOwnerFence());
                    open(out, input);
                }
                case RESERVE -> {
                    owner(out, input, 2, input.getReserve().getOwnerFence());
                    reserve(out, input.getReserve());
                }
                case DISPATCH -> {
                    owner(out, input, input.getDispatch().hasWorker() ? 8 : 3, input.getDispatch().getOwnerFence());
                    dispatch(out, input.getDispatch());
                }
                case COMPLETE -> {
                    TaskWindowCompletion.requirePurpose(input);
                    owner(out, input, !input.getComplete().getOriginalPaimonMutationReport().isEmpty() ? 10 : input.getComplete().getOriginalMaterializationReport().isEmpty() ? 4 : 9,
                            input.getComplete().getOwnerFence());
                    TaskWindowCompletion.append(out, input.getComplete());
                }
                case CANCEL -> {
                    owner(out, input, 5, input.getCancel().getOwnerFence());
                    TaskWindowCancellation.append(out, input.getCancel());
                }
                case REPLACE -> {
                    owner(out, input, 6, input.getReplace().getOwnerFence());
                    replace(out, input.getReplace());
                }
                case CLOSE_EMPTY -> {
                    var close = input.getCloseEmpty();
                    owner(out, input, 7, close.getOwnerFence());
                    require(close.hasOpenedRevision() && close.getOpenedRevision() != 0,
                            "Missing task window opening revision");
                    out.writeLong(close.getOpenedRevision());
                }
                default -> throw new IllegalArgumentException("Unsupported task window action");
            }
            return WorkerRegistryIntentCodec.sha256(ByteString.copyFrom(body.toByteArray()));
        } catch (IOException impossible) {
            throw new AssertionError(impossible);
        }
    }

    private static void owner(DataOutputStream out, TaskWindowMutationRequest input, int tag,
            TaskWindowOwnerFence fence) throws IOException {
        TaskWindowChecks.requireOwner(input, fence);
        out.writeByte(tag);
        frame(out, fence.getExecutionIdBytes());
        frame(out, fence.getOwnerIdBytes());
        frame(out, fence.getOwnerIncarnationBytes());
        out.writeLong(fence.getFencingToken());
    }

    private static void open(DataOutputStream out, TaskWindowMutationRequest input) throws IOException {
        var action = input.getOpen();
        require(action.getScopeFence().equals(TaskWindowChecks.scopeOf(input)) && action.getExpectedSlots() > 0
                && action.getExpectedSlots() <= action.getSlotCount() && action.getSlotCount() <= 64
                && action.getReservedCredits() > 0 && action.getReservedCredits() <= TaskWindowChecks.MAX_CREDITS
                && action.hasExpiresAt(),
                "Invalid task window commitments");
        ExecutionOwnerIntentCodec.requireMicros(MetaWireCodec.decodeInstant(action.getExpiresAt()));
        try {
            var roster = ImmutableRootRefCodec.decodeObject(action.getCanonicalRosterManifestRef().toByteArray(),
                    16L * 1024 * 1024);
            TaskWindowChecks.requireRoster(action.getPlanRosterSha256(), action.getParticipantSetSha256(), roster);
        } catch (IOException malformed) {
            throw new IllegalArgumentException("Malformed task roster reference", malformed);
        }
        var scope = action.getScopeFence();
        frame(out, scope.getClusterIncarnation());
        frame(out, scope.getGroupId());
        frame(out, scope.getScopeId());
        out.writeLong(scope.getOwnerEpoch());
        out.writeLong(scope.getAuthorityEpoch());
        out.writeLong(action.getReservedCredits());
        out.writeInt(action.getSlotCount());
        action.getPlanRosterSha256().writeTo(out);
        action.getParticipantSetSha256().writeTo(out);
        frame(out, action.getCanonicalRosterManifestRef());
        out.writeInt(action.getExpectedSlots());
        out.writeLong(action.getExpiresAt().getEpochSecond());
        out.writeInt(action.getExpiresAt().getNano());
    }

    private static void reserve(DataOutputStream out, TaskWindowReserveAction action) throws IOException {
        require(action.hasSlotIndex() && action.getSlotIndex() >= 0 && action.getSlotIndex() < 64
                && action.getCreditCost() > 0 && action.getCreditCost() <= TaskWindowChecks.MAX_CREDITS
                && TaskWindowChecks.validAttemptId(action.getAttemptId())
                && TaskWindowChecks.validDigest(action.getRosterEntrySha256())
                && (action.getSink() == TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES
                    || action.getSink() == TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_PURE_IDEMPOTENT)
                && validTask(action.getTaskId()),
                "Invalid task reservation");
        out.writeInt(action.getSlotIndex());
        frame(out, action.getTaskIdBytes());
        out.writeByte(action.getSinkValue());
        action.getRosterEntrySha256().writeTo(out);
        out.writeLong(action.getCreditCost());
        action.getAttemptId().writeTo(out);
    }

    static boolean validTask(String task) {
        return task != null && task.length() <= 512 && !task.isBlank() && task.indexOf(0) < 0
                && task.codePointCount(0, task.length()) <= 256 && StandardCharsets.UTF_8.newEncoder().canEncode(task);
    }

    private static void dispatch(DataOutputStream out, TaskWindowDispatchAction action) throws IOException {
        require(action.hasSlotIndex() && action.getSlotIndex() >= 0 && action.getSlotIndex() < 64
                && action.getAttemptNumber() > 0 && action.getAttemptNumber() <= 4
                && TaskWindowChecks.validAttemptId(action.getAttemptId())
                && TaskWindowChecks.validDigest(action.getWorkerIncarnationSha256())
                && validTask(action.getTaskId()) && TaskWindowChecks.validDigest(action.getPlanRosterSha256())
                && TaskWindowChecks.validDigest(action.getRequestChecksum()), "Invalid task dispatch");
        out.writeInt(action.getSlotIndex());
        out.writeInt(action.getAttemptNumber());
        action.getAttemptId().writeTo(out);
        action.getWorkerIncarnationSha256().writeTo(out);
        frame(out, action.getTaskIdBytes());
        action.getPlanRosterSha256().writeTo(out);
        action.getRequestChecksum().writeTo(out);
        if (action.hasWorker()) {
            var target = action.getWorker();
            requireEndpoint(target);
            frame(out, target.getWorkerIdBytes());
            frame(out, target.getHostBytes());
            out.writeShort(target.getHttpPort());
        }
    }

    static void requireEndpoint(org.pangrova.protocol.meta.v1.TaskWindowWorker target) {
        var id = target.getWorkerId();
        require(validTask(id) && id.codePointCount(0, id.length()) <= 128
                && target.getHost().matches("[A-Za-z0-9][A-Za-z0-9.-]{0,252}")
                && target.getHttpPort() > 0 && target.getHttpPort() <= MAX_HTTP_PORT, "Invalid dispatch endpoint");
    }

    private static void replace(DataOutputStream out, TaskWindowReplaceAction action) throws IOException {
        require(action.hasSlotIndex() && action.getSlotIndex() >= 0
                && action.getSlotIndex() < 64 && action.getSupersededAttemptNumber() > 0
                && action.getSupersededAttemptNumber() < 4
                && action.getNewAttemptNumber() == action.getSupersededAttemptNumber() + 1
                && action.getCreditCost() > 0 && action.getCreditCost() <= TaskWindowChecks.MAX_CREDITS
                && TaskWindowChecks.validAttemptId(action.getSupersededAttemptId())
                && TaskWindowChecks.validAttemptId(action.getNewAttemptId())
                && !action.getNewAttemptId().equals(action.getSupersededAttemptId()), "Invalid replacement identity");
        out.writeInt(action.getSlotIndex());
        out.writeInt(action.getSupersededAttemptNumber());
        action.getSupersededAttemptId().writeTo(out);
        out.writeInt(action.getNewAttemptNumber());
        action.getNewAttemptId().writeTo(out);
        out.writeLong(action.getCreditCost());
    }

    static void frame(DataOutputStream out, ByteString value) throws IOException {
        out.writeShort(value.size());
        value.writeTo(out);
    }
}
