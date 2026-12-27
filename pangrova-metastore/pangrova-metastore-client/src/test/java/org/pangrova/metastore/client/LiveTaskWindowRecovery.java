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
import org.pangrova.protocol.meta.v1.ExecutionOwnerMutationRequest;
import org.pangrova.protocol.meta.v1.RootExecutionOwnerScopePolicy;
import org.pangrova.protocol.meta.v1.RootQueryJournalProviderPolicy;
import org.pangrova.protocol.meta.v1.RootScopeArchivePolicy;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.meta.v1.TaskWindowOpenAction;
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

    static void verify(MetaRoute route, MetaClient coordinator, MetaClient worker,
            CoordinatorProcessFence owner) throws Exception {
        var authority = coordinator.executionOwner(route, owner, 8);
        var acquire = ExecutionOwnerMutationRequest.newBuilder().setOperationId(ByteString.copyFromUtf8("window-owner"))
                .setExecutionId(EXECUTION).setAcquireFresh(ExecutionAcquireFresh.newBuilder().setLeaseMillis(60_000));
        var reply = authority.begin(acquire.build(), deadline()).submit();
        assertTrue(reply.hasReceipt(), reply::toString);
        var anchor = reply.getReceipt().getAnchor().getAnchor();
        var fence = TaskWindowOwnerFence.newBuilder().setExecutionId(EXECUTION).setOwnerId(anchor.getOwnerId())
                .setOwnerIncarnation(anchor.getOwnerIncarnation()).setFencingToken(anchor.getFencingToken()).build();
        var expected = new ExternalWriteReservation(EXECUTION, WINDOW, 1, anchor.getFencingToken(), ROSTER,
                0, TASK, 1, ATTEMPT);
        var recovery = authority.taskWindows();
        var operation = ByteString.copyFromUtf8("new-attempt");
        assertInstanceOf(TaskWindowRecovery.Absent.class,
                recovery.prepare(expected, operation, bytes(3, 16), 1, deadline()));
        seed(recovery, route, owner, fence);
        // A valid Worker certificate and a copied Coordinator fence cannot select a reservation.
        var denied = assertInstanceOf(TaskWindowRecovery.Unavailable.class,
                worker.executionOwner(route, owner, 8).taskWindows()
                        .prepare(expected, operation, bytes(3, 16), 1, deadline()));
        assertEquals(TaskWindowUnavailable.Reason.PERMISSION_DENIED, denied.reason());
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
    }

    private static Instant deadline() { return Instant.now().plusSeconds(4).truncatedTo(ChronoUnit.MICROS); }

    private static void seed(TaskWindowRecovery recovery, MetaRoute route, CoordinatorProcessFence owner,
            TaskWindowOwnerFence fence) throws Exception {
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
    }

    static io.grpc.ManagedChannel setupChannel(MetaClientConfig tls) throws Exception {
        var credentials = TlsChannelCredentials.newBuilder().trustManager(MetaPeerTrust.create(tls))
                .keyManager(tls.certificateChain().toFile(), tls.privateKey().toFile()).build();
        return Grpc.newChannelBuilderForAddress(tls.hostname(), tls.port(), credentials).disableRetry().build();
    }

    static ByteString manifest() throws IOException {
        var buffer = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(buffer)) {
            ImmutableRootRefCodec.writeObject(out, new ObjectRef(new ExactObjectRevision(StorageType.S3,
                    "41".repeat(32), "task-window/live-roster", "live-v1", 64), "42".repeat(32)));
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
            out.writeByte(input.hasOpen() ? 1 : 2);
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
