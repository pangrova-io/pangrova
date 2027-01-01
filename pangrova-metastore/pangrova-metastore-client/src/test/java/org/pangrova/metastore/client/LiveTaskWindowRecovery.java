package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Grpc;
import io.grpc.TlsChannelCredentials;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.metastore.client.task.ExternalWriteReservation;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.ExecutionAcquireFresh;
import org.pangrova.protocol.meta.v1.ExecutionExpectedOwner;
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.ExecutionRetireOwner;
import org.pangrova.protocol.meta.v1.RootExecutionOwnerScopePolicy;
import org.pangrova.protocol.meta.v1.RootQueryJournalProviderPolicy;
import org.pangrova.protocol.meta.v1.RootScopeArchivePolicy;
import org.pangrova.protocol.meta.v1.TaskWindowDispatchAction;
import org.pangrova.protocol.meta.v1.TaskWindowCancelAction;
import org.pangrova.protocol.meta.v1.TaskWindowCloseEmptyAction;
import org.pangrova.protocol.meta.v1.TaskWindowCompleteAction;
import org.pangrova.protocol.meta.v1.TaskWindowDrainState;
import org.pangrova.protocol.meta.v1.TaskWindowInterval;
import org.pangrova.protocol.meta.v1.TaskWindowMutationReceipt;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowOpenAction;
import org.pangrova.protocol.meta.v1.TaskWindowOutcome;
import org.pangrova.protocol.meta.v1.TaskWindowOwnerFence;
import org.pangrova.protocol.meta.v1.TaskWindowReserveAction;
import org.pangrova.protocol.meta.v1.TaskWindowScopeFence;
import org.pangrova.protocol.meta.v1.TaskWindowSinkContract;
import org.pangrova.protocol.meta.v1.TaskWindowUnavailable;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Seed a real externally writing reservation on the Rust authority, then recover it via the Java owner. */
final class LiveTaskWindowRecovery {
    static final ByteString SCOPE = ByteString.copyFromUtf8("system/execution-owner/v1");
    private static final String EXECUTION = "interop-external-write";
    private static final ByteString WINDOW = ByteString.copyFromUtf8("interop-window");
    private static final ByteString ROSTER = bytes(1, 32);
    private static final ByteString ATTEMPT = bytes(2, 16);
    private static final String TASK = "external-0";

    private LiveTaskWindowRecovery() {}

    static RootExecutionOwnerScopePolicy policy(byte[] signer) {
        return RootExecutionOwnerScopePolicy.newBuilder()
                .setMaxAnchors(8).setMaxProtections(16).setMaxWindows(16).setMaxWindowsPerExecution(4)
                .setMaxBytes(4 * 1024 * 1024).setMaxLeaseMillis(60_000)
                .setMaxJournalRecords(16).setMaxJournalBytes(512 * 1024)
                .setJournalProvider(RootQueryJournalProviderPolicy.newBuilder()
                        .setProvider(RootScopeArchivePolicy.Provider.S3)
                        .setProviderScopeSha256(bytes(41, 32)).setExactKeyPrefix("fixture/query-journal")
                        .setSignerSha256(ByteString.copyFrom(signer)).setMaximumEventBytes(65536))
                .setMaxTaskWindows(4).setMaxTaskWindowSlots(16).setMaxTaskWindowCredits(64).build();
    }

    static ClosedWindow verify(MetaRoute route, MetaClient coordinator, MetaClient taskWindow,
            MetaClient worker, CoordinatorProcessFence owner) throws Exception {
        var authority = coordinator.executionOwner(route, owner, 8);
        var windows = taskWindow.executionOwner(route, owner, 8);
        var acquire = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("window-owner"))
                .setExecutionId(EXECUTION).setAcquireFresh(ExecutionAcquireFresh.newBuilder().setLeaseMillis(60_000));
        var reply = authority.begin(acquire.build(), deadline()).submit();
        assertTrue(reply.hasReceipt(), reply::toString);
        var anchor = reply.getReceipt().getAnchor().getAnchor();
        var fence = TaskWindowOwnerFence.newBuilder().setExecutionId(EXECUTION).setOwnerId(anchor.getOwnerId())
                .setOwnerIncarnation(anchor.getOwnerIncarnation()).setFencingToken(anchor.getFencingToken()).build();
        var expected = new ExternalWriteReservation(EXECUTION, WINDOW, 1, anchor.getFencingToken(), ROSTER,
                0, TASK, 1, ATTEMPT);
        var recovery = windows.taskWindows();
        var operation = ByteString.copyFromUtf8("new-attempt");
        assertInstanceOf(TaskWindowRecovery.Absent.class,
                recovery.prepare(expected, operation, bytes(3, 16), 1, deadline()));
        recovery.requireUnopened(EXECUTION, WINDOW, 1, deadline());
        // The ordinary Coordinator and a valid Worker certificate cannot select a reservation.
        var coordinatorDenied = assertInstanceOf(TaskWindowRecovery.Unavailable.class,
                coordinator.executionOwner(route, owner, 8).taskWindows()
                        .prepare(expected, operation, bytes(3, 16), 1, deadline()));
        assertEquals(TaskWindowUnavailable.Reason.PERMISSION_DENIED, coordinatorDenied.reason());
        var denied = assertInstanceOf(TaskWindowRecovery.Unavailable.class,
                worker.executionOwner(route, owner, 8).taskWindows()
                        .prepare(expected, operation, bytes(3, 16), 1, deadline()));
        assertEquals(TaskWindowUnavailable.Reason.PERMISSION_DENIED, denied.reason());
        var opening = seed(recovery, route, owner, fence);
        assertThrows(IllegalStateException.class, () -> recovery.requireUnopened(EXECUTION, WINDOW, 1, deadline()));
        var replacement = assertInstanceOf(TaskWindowRecovery.Replacement.class,
                recovery.prepare(expected, operation, bytes(3, 16), 1, deadline()));
        var delayed = assertInstanceOf(TaskWindowRecovery.Replacement.class,
                recovery.prepare(expected, ByteString.copyFromUtf8("loser"), bytes(4, 16), 1, deadline()));
        var original = replacement.original();
        assertTrue(recovery.resolve(original, deadline()).hasMissing());
        var committed = replacement.submit();
        assertTrue(committed.hasReceipt(), committed::toString);
        assertEquals(2, committed.getReceipt().getReplaced().getNewAttemptNumber());
        var foreign = worker.executionOwner(route, owner, 8).taskWindows().resolve(original, deadline());
        assertTrue(foreign.hasUnavailable(), foreign::toString);
        assertEquals(TaskWindowUnavailable.Reason.PERMISSION_DENIED, foreign.getUnavailable().getReason());
        assertEquals(committed.getReceipt(), recovery.resolve(original, deadline()).getReceipt());
        assertThrows(IllegalStateException.class, replacement::submit);
        assertEquals(TaskWindowUnavailable.Reason.STALE_ATTEMPT, delayed.submit().getUnavailable().getReason());
        assertInstanceOf(TaskWindowRecovery.Changed.class,
                recovery.prepare(expected, ByteString.copyFromUtf8("late"), bytes(5, 16), 1, deadline()));
        var tampered = original.toBuilder().setOperationId(ByteString.copyFromUtf8("changed")).build();
        assertThrows(IllegalArgumentException.class, () -> recovery.resolve(tampered, deadline()));
        verifyDispatch(recovery, original, committed.getReceipt().getReplaced().getNewAttemptId(), fence);
        return verifyCloseEmpty(authority, windows, opening, fence);
    }

    record ClosedWindow(TaskWindowMutationRequest open, TaskWindowMutationReceipt opened,
            TaskWindowMutationRequest close, TaskWindowMutationReceipt closed) {
        void requirePersisted(ExecutionOwnerClient authority, ExecutionOwnerClient taskWindowAuthority) {
            var recovery = taskWindowAuthority.taskWindows();
            assertEquals(opened, recovery.resolve(open, deadline()).getReceipt());
            assertEquals(closed, recovery.resolve(close, deadline()).getReceipt());
            assertTrue(authority.read(EXECUTION, deadline()).getObservation().getOwner().getRetired());
        }
    }

    private static ClosedWindow verifyCloseEmpty(ExecutionOwnerClient authority,
            ExecutionOwnerClient taskWindowAuthority, TaskWindowMutationRequest template,
            TaskWindowOwnerFence fence) throws IOException {
        var recovery = taskWindowAuthority.taskWindows();
        var draft = template.toBuilder().setWindowId(ByteString.copyFromUtf8("empty-window"))
                .setOperationId(ByteString.copyFromUtf8("open-empty"))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline()));
        var open = recovery.begin(draft.build());
        var opened = open.submit();
        assertTrue(opened.getReceipt().hasOpened(), opened::toString);
        assertFalse(authority.read(EXECUTION, deadline()).getObservation().getRetirementReady());
        long revision = opened.getReceipt().getAppliedRevision();
        var late = recovery.begin(draft.setOperationId(ByteString.copyFromUtf8("late-reservation"))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline()))
                .setReserve(TaskWindowReserveAction.newBuilder().setOwnerFence(fence).setSlotIndex(0)
                        .setTaskId(TASK).setSink(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES)
                        .setRosterEntrySha256(bytes(8, 32)).setCreditCost(1).setAttemptId(bytes(19, 16))).build());
        var close = TaskWindowCloseEmptyAction.newBuilder().setOwnerFence(fence);
        var wrong = recovery.closeEmpty(draft.setOperationId(ByteString.copyFromUtf8("stale-opening"))
                .setCloseEmpty(close.setOpenedRevision(revision + 1)).build());
        assertEquals(TaskWindowUnavailable.Reason.CONFLICT, wrong.submit().getUnavailable().getReason());
        var exact = draft.setOperationId(ByteString.copyFromUtf8("close-empty"))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline()))
                .setCloseEmpty(close.setOpenedRevision(revision)).build();
        var withdrawal = recovery.closeEmpty(exact);
        assertEquals(signed(exact, fence), withdrawal.original());
        assertTrue(recovery.resolve(withdrawal.original(), deadline()).hasMissing());
        var closed = withdrawal.submit();
        assertTrue(closed.getReceipt().hasClosedEmpty(), closed::toString);
        assertTrue(closed.getReceipt().getReleased());
        assertEquals(revision, closed.getReceipt().getClosedEmpty().getOpenedRevision());
        assertEquals(0, closed.getReceipt().getSlotsReserved());
        assertThrows(IllegalStateException.class, withdrawal::submit);
        assertEquals(TaskWindowUnavailable.Reason.WINDOW_CLOSED, late.submit().getUnavailable().getReason());

        var current = authority.read(EXECUTION, deadline()).getObservation();
        assertTrue(current.getRetirementReady(), current::toString);
        var old = ExecutionExpectedOwner.newBuilder().setOwnerId(fence.getOwnerId())
                .setOwnerIncarnation(fence.getOwnerIncarnation()).setFencingToken(fence.getFencingToken())
                .setVersion(current.getOwner().getVersion());
        var retire = ExecutionOwnerMutationRequest.newBuilder().setExecutionId(EXECUTION)
                .setOperationId(ByteString.copyFromUtf8("retire-window-owner"))
                .setRetireOwner(ExecutionRetireOwner.newBuilder().setExpected(old)).build();
        var retired = authority.begin(retire, deadline()).submit();
        assertTrue(retired.getReceipt().getAnchor().getRetired(), retired::toString);
        return new ClosedWindow(open.original(), opened.getReceipt(), withdrawal.original(), closed.getReceipt());
    }

    private static void verifyDispatch(TaskWindowRecovery recovery, TaskWindowMutationRequest replaced,
            ByteString currentId, TaskWindowOwnerFence fence) throws IOException {
        var current = new ExternalWriteReservation(EXECUTION, WINDOW, 1, fence.getFencingToken(), ROSTER,
                0, TASK, 2, currentId);
        var delayed = assertInstanceOf(TaskWindowRecovery.Replacement.class,
                recovery.prepare(current, ByteString.copyFromUtf8("replace-dispatched"), bytes(6, 16), 1, deadline()));
        var action = TaskWindowDispatchAction.newBuilder().setOwnerFence(fence).setSlotIndex(0).setTaskId(TASK)
                .setAttemptNumber(1).setAttemptId(ATTEMPT).setWorkerIncarnationSha256(bytes(9, 32))
                .setPlanRosterSha256(ROSTER).setRequestChecksum(bytes(10, 32));
        var draft = replaced.toBuilder().clearIntentSha256()
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline()));
        // A matching historical attempt exists, but it is superseded. A mixed number and ID selects no attempt.
        var old = draft.setOperationId(ByteString.copyFromUtf8("dispatch-superseded")).setDispatch(action).build();
        assertEquals(TaskWindowUnavailable.Reason.CONFLICT,
                recovery.dispatch(old).submit().getUnavailable().getReason());
        var mixed = draft.setOperationId(ByteString.copyFromUtf8("dispatch-stale"))
                .setDispatch(action.setAttemptNumber(2)).build();
        assertEquals(TaskWindowUnavailable.Reason.STALE_ATTEMPT,
                recovery.dispatch(mixed).submit().getUnavailable().getReason());
        var request = draft.setOperationId(ByteString.copyFromUtf8("dispatch-current"))
                .setDispatch(action.setAttemptId(currentId)).build();
        var dispatch = recovery.dispatch(request);
        assertEquals(signed(request, fence), dispatch.original());
        assertTrue(recovery.resolve(dispatch.original(), deadline()).hasMissing());
        var committed = dispatch.submit();
        assertTrue(committed.getReceipt().hasDispatched(), committed::toString);
        var dispatched = committed.getReceipt().getDispatched();
        assertEquals(2, dispatched.getAttemptNumber());
        assertEquals(currentId, dispatched.getAttemptId());
        assertEquals(request.getDispatch().getRequestChecksum(), dispatched.getRequestChecksum());
        assertEquals(request.getDispatch().getWorkerIncarnationSha256(), dispatched.getWorkerIncarnationSha256());
        assertEquals(committed.getReceipt(), recovery.resolve(dispatch.original(), deadline()).getReceipt());
        assertThrows(IllegalStateException.class, dispatch::submit);
        assertEquals(TaskWindowUnavailable.Reason.CONFLICT, delayed.submit().getUnavailable().getReason());
        assertInstanceOf(TaskWindowRecovery.Changed.class,
                recovery.prepare(current, ByteString.copyFromUtf8("late-dispatched"), bytes(6, 16), 1, deadline()));
        verifyCustody(recovery, request);
    }

    private static void verifyCustody(TaskWindowRecovery recovery, TaskWindowMutationRequest sent) throws IOException {
        var original = sent.getDispatch();
        var cancel = TaskWindowCancelAction.newBuilder().setOwnerFence(original.getOwnerFence())
                .setSlotIndex(0).setAttemptNumber(2).setAttemptId(original.getAttemptId())
                .setRequestChecksum(original.getRequestChecksum()).setProvenDrain(false).setCancelWindow(false);
        var draft = sent.toBuilder().setOperationId(ByteString.copyFromUtf8("unproven"))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline())).setCancel(cancel);
        var denied = recovery.cancel(draft.build()).submit();
        assertEquals(TaskWindowUnavailable.Reason.DRAIN_UNPROVEN, denied.getUnavailable().getReason());
        var action = TaskWindowCompleteAction.newBuilder().setOwnerFence(original.getOwnerFence())
                .setSlotIndex(0).setAttemptNumber(2).setAttemptId(original.getAttemptId())
                .setRequestChecksum(original.getRequestChecksum())
                .setOutcome(TaskWindowOutcome.TASK_WINDOW_OUTCOME_FINISHED)
                .setDrainState(TaskWindowDrainState.TASK_WINDOW_DRAIN_STATE_DRAINING)
                .setWinningAttemptNumber(2).setCanonicalOutputManifestRef(manifest("task-window/output"))
                .addCoverage(TaskWindowInterval.newBuilder().setStart(0).setEnd(0))
                .addCoverage(TaskWindowInterval.newBuilder().setStart(1).setEnd(1));
        action.setReportSha256(report(action.build()));
        var completion = draft.setOperationId(ByteString.copyFromUtf8("finish"))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline())).setComplete(action).build();
        assertThrows(IllegalArgumentException.class, () -> recovery.complete(completion, "other"));
        var finished = recovery.complete(completion, TASK);
        assertTrue(recovery.resolve(finished.original(), deadline()).hasMissing());
        var result = finished.submit();
        assertTrue(result.getReceipt().hasCompleted(), result::toString);
        assertEquals(2, result.getReceipt().getConfirmedFrontier());
        assertEquals(1, result.getReceipt().getCreditsUsed());
        assertFalse(result.getReceipt().getReleased());
        assertEquals(result.getReceipt(), recovery.resolve(finished.original(), deadline()).getReceipt());
        assertThrows(IllegalStateException.class, finished::submit);

        // Fixture proof exercises the wire contract. The Worker process test observes physical exit separately.
        cancel.setProvenDrain(true).setDrainProofSha256(bytes(17, 32));
        var drain = recovery.cancel(draft.setOperationId(ByteString.copyFromUtf8("drained"))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline())).setCancel(cancel).build());
        assertTrue(recovery.resolve(drain.original(), deadline()).hasMissing());
        var released = drain.submit();
        assertTrue(released.getReceipt().hasCancelled(), released::toString);
        assertTrue(released.getReceipt().getReleased());
        assertEquals(2, released.getReceipt().getConfirmedFrontier());
        assertEquals(0, released.getReceipt().getCreditsUsed());
        assertEquals(released.getReceipt(), recovery.resolve(drain.original(), deadline()).getReceipt());
        assertThrows(IllegalStateException.class, drain::submit);
    }

    /** Independent report for slot zero, second attempt, covering both expected roster entries. */
    private static ByteString report(TaskWindowCompleteAction action) throws IOException {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeBytes("PANGROVA-META-TASK-WINDOW-REPORT-V1\0");
            frame(out, ByteString.copyFromUtf8(EXECUTION));
            frame(out, WINDOW);
            out.writeInt(1);
            out.writeInt(0);
            out.writeInt(2);
            action.getAttemptId().writeTo(out);
            action.getRequestChecksum().writeTo(out);
            frame(out, ByteString.copyFromUtf8(TASK));
            out.writeByte(1);
            out.writeByte(2);
            out.writeBoolean(true);
            out.writeInt(2);
            out.writeLong(3);
            out.writeBoolean(true);
            frame(out, action.getCanonicalOutputManifestRef());
        }
        return WorkerRegistryIntentCodec.sha256(ByteString.copyFrom(bytes.toByteArray()));
    }

    private static Instant deadline() { return Instant.now().plusSeconds(4).truncatedTo(ChronoUnit.MICROS); }

    private static TaskWindowMutationRequest seed(TaskWindowRecovery recovery, MetaRoute route,
            CoordinatorProcessFence owner, TaskWindowOwnerFence fence) throws Exception {
        var selected = MetaWireCodec.encodeRoute(route);
        var scope = TaskWindowScopeFence.newBuilder().setClusterIncarnation(selected.getClusterIncarnation())
                .setGroupId(selected.getGroupId()).setScopeId(selected.getScopeId())
                .setOwnerEpoch(selected.getOwnerEpoch()).setAuthorityEpoch(selected.getAuthorityEpoch());
        var base = TaskWindowMutationRequest.newBuilder().setRoute(selected).setOwner(owner)
                .setExecutionId(EXECUTION).setWindowId(WINDOW).setWindowAttemptNumber(1);
        var open = base.clone().setOperationId(ByteString.copyFromUtf8("open-window"))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline()))
                .setOpen(TaskWindowOpenAction.newBuilder().setOwnerFence(fence).setScopeFence(scope)
                        .setReservedCredits(4).setSlotCount(2).setPlanRosterSha256(ROSTER)
                        .setParticipantSetSha256(bytes(7, 32)).setCanonicalRosterManifestRef(manifest())
                        .setExpectedSlots(2).setExpiresAt(MetaWireCodec.encodeInstant(deadline().plusSeconds(50))));
        var opening = recovery.begin(open.build());
        assertEquals(signed(open.build(), fence), opening.original());
        assertTrue(recovery.resolve(opening.original(), deadline()).hasMissing());
        var opened = opening.submit();
        assertTrue(opened.getReceipt().hasOpened(), opened::toString);
        assertEquals(opened.getReceipt(), recovery.resolve(opening.original(), deadline()).getReceipt());
        assertThrows(IllegalStateException.class, opening::submit);
        var reserve = base.setOperationId(ByteString.copyFromUtf8("reserve-slot"))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline()))
                .setReserve(TaskWindowReserveAction.newBuilder().setOwnerFence(fence).setSlotIndex(0)
                        .setTaskId(TASK).setSink(TaskWindowSinkContract.TASK_WINDOW_SINK_CONTRACT_EXTERNAL_WRITES)
                        .setRosterEntrySha256(bytes(8, 32)).setCreditCost(1).setAttemptId(ATTEMPT));
        var reservation = recovery.begin(reserve.build());
        assertEquals(signed(reserve.build(), fence), reservation.original());
        assertTrue(recovery.resolve(reservation.original(), deadline()).hasMissing());
        var reserved = reservation.submit();
        assertTrue(reserved.getReceipt().hasReserved(), reserved::toString);
        assertEquals(reserved.getReceipt(), recovery.resolve(reservation.original(), deadline()).getReceipt());
        assertThrows(IllegalStateException.class, reservation::submit);
        var invalid = open.clone().setOperationId(ByteString.copyFromUtf8("withdraw-issued"))
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline()))
                .setCloseEmpty(TaskWindowCloseEmptyAction.newBuilder().setOwnerFence(fence)
                        .setOpenedRevision(opened.getReceipt().getAppliedRevision()));
        assertEquals(TaskWindowUnavailable.Reason.CONFLICT,
                recovery.closeEmpty(invalid.build()).submit().getUnavailable().getReason());
        return open.build();
    }

    static io.grpc.ManagedChannel setupChannel(MetaClientConfig tls) throws Exception {
        var credentials = TlsChannelCredentials.newBuilder().trustManager(MetaPeerTrust.create(tls))
                .keyManager(tls.certificateChain().toFile(), tls.privateKey().toFile()).build();
        return Grpc.newChannelBuilderForAddress(tls.hostname(), tls.port(), credentials).disableRetry().build();
    }

    static ByteString manifest() throws IOException {
        return manifest("task-window/live-roster");
    }

    private static ByteString manifest(String key) throws IOException {
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            ImmutableRootRefCodec.writeObject(out, new ObjectRef(new ExactObjectRevision(StorageType.S3,
                    "41".repeat(32), key, "live-v1", 64), "42".repeat(32)));
        }
        return ByteString.copyFrom(buffer.toByteArray());
    }

    private static TaskWindowMutationRequest signed(TaskWindowMutationRequest input, TaskWindowOwnerFence fence)
            throws IOException {
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            out.writeBytes("PANGROVA-META-TASK-WINDOW-INTENT-V1\0");
            frame(out, input.getOperationId());
            frame(out, input.getExecutionIdBytes());
            frame(out, input.getWindowId());
            out.writeInt(input.getWindowAttemptNumber());
            CoordinatorMembershipIntentCodec.fence(out, input.getOwner());
            out.writeLong(input.getAbsoluteDeadline().getEpochSecond());
            out.writeInt(input.getAbsoluteDeadline().getNano());
            out.writeByte(switch (input.getActionCase()) {
                case OPEN -> 1;
                case RESERVE -> 2;
                case DISPATCH -> 3;
                case CLOSE_EMPTY -> 7;
                default -> throw new AssertionError("Unexpected fixture action");
            });
            frame(out, fence.getExecutionIdBytes());
            frame(out, fence.getOwnerIdBytes());
            frame(out, fence.getOwnerIncarnationBytes());
            out.writeLong(fence.getFencingToken());
            if (input.hasOpen()) {
                var action = input.getOpen();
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
            } else if (input.hasCloseEmpty()) {
                out.writeLong(input.getCloseEmpty().getOpenedRevision());
            } else if (input.hasDispatch()) {
                var action = input.getDispatch();
                out.writeInt(action.getSlotIndex());
                out.writeInt(action.getAttemptNumber());
                action.getAttemptId().writeTo(out);
                action.getWorkerIncarnationSha256().writeTo(out);
                frame(out, action.getTaskIdBytes());
                action.getPlanRosterSha256().writeTo(out);
                action.getRequestChecksum().writeTo(out);
            } else {
                var action = input.getReserve();
                out.writeInt(action.getSlotIndex());
                frame(out, action.getTaskIdBytes());
                out.writeByte(action.getSinkValue());
                action.getRosterEntrySha256().writeTo(out);
                out.writeLong(action.getCreditCost());
                action.getAttemptId().writeTo(out);
            }
        }
        return input.toBuilder().setIntentSha256(WorkerRegistryIntentCodec.sha256(
                ByteString.copyFrom(buffer.toByteArray()))).build();
    }

    private static void frame(DataOutputStream out, ByteString value) throws IOException {
        out.writeShort(value.size());
        value.writeTo(out);
    }

    private static ByteString bytes(int value, int length) {
        byte[] bytes = new byte[length];
        Arrays.fill(bytes, (byte) value);
        return ByteString.copyFrom(bytes);
    }
}
