package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ServerCalls;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.AnchorFence;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.NoPending;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.SnapshotReceipt;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient.SnapshotSlot;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRootSnapshotSlotRequest;
import org.pangrova.protocol.meta.v1.ReadRootSnapshotSlotResponse;
import org.pangrova.protocol.meta.v1.RootRecoveryControlServiceGrpc;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationRequest;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationResponse;
import org.pangrova.protocol.meta.v1.RootScopedArchiveAuthority;
import org.pangrova.protocol.meta.v1.RootSnapshotControlReceipt;
import org.pangrova.protocol.meta.v1.RootSnapshotRoleSlot;
import org.pangrova.protocol.meta.v1.RootSnapshotRoleVersion;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotObservation;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotVersion;
import org.pangrova.protocol.meta.v1.RootSnapshotTarget;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class RootScopedArchiveSelectionTest {
    private static final MetaRoute ROOT = route("system/root-directory/v1", 3);
    private static final MetaRoute WORKER = route("system/worker-registry/v1", 4);
    private static final ByteString ADMIN = ByteString.copyFromUtf8("a".repeat(32));
    private static final ByteString POLICY = ByteString.copyFromUtf8("b".repeat(32));
    private static final ByteString RECORD = ByteString.copyFromUtf8("r".repeat(32));
    private static final RaftLogId CUT = RaftLogId.newBuilder().setTerm(1).setNodeId(0).setIndex(9).build();
    private static final RootScopedArchiveAuthority WITNESS = RootScopedArchiveAuthority.newBuilder()
            .setActivated(CUT.toBuilder().setIndex(6)).setQualificationSha256(ADMIN)
            .setPolicyConfigSha256(ByteString.copyFromUtf8("c".repeat(32))).build();

    private final Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
    private final Instant deadline = now.plusSeconds(15);
    private final Instant expires = now.plusSeconds(120);
    private final AnchorFence anchor = new AnchorFence("system/root-recovery/v1", "operator", "incarnation",
            5, now.minusSeconds(1), expires);
    private final RootSnapshotSlotObservation observed = RootSnapshotSlotObservation.newBuilder()
            .setRoute(MetaWireCodec.encodeRoute(WORKER)).setRole(RootSnapshotRoleSlot.getDefaultInstance())
            .setApplied(CUT).setObservedAt(MetaWireCodec.encodeInstant(now)).build();
    private RootSnapshotSlotObservation reply = observed.toBuilder()
            .setScopedArchive(WITNESS).setPolicyRecordSha256(POLICY).build();
    private RootSnapshotControlReceipt receipt = RootSnapshotControlReceipt.newBuilder().setAppliedRevision(10)
            .setRecordRevision(10).setRecordSha256(RECORD).setReplay(false).build();
    private int reads;
    private int writes;
    private ReadRootSnapshotSlotRequest request;
    private RootRecoveryMutationRequest mutation;
    private Server server;
    private ManagedChannel channel;
    private RootRecoveryAuthorityClient admin;

    private static MetaRoute route(String scope, long revision) {
        return new MetaRoute(new byte[]{1}, new byte[]{2}, ByteString.copyFromUtf8(scope).toByteArray(),
                1, revision, 1);
    }

    @BeforeEach
    void start() throws IOException {
        String name = InProcessServerBuilder.generateName();
        // Use canonical Prost field order for the interleaved scoped role
        // and slot version. The mutation endpoint rejects a different order.
        int limit = RegistryClient.MAX_CHANNEL_MESSAGE_BYTES;
        var read = MetaWireCodec.boundedResponse(RootRecoveryControlServiceGrpc.getReadRootSnapshotSlotMethod(),
                ReadRootSnapshotSlotResponse.parser(), limit);
        var write = MetaWireCodec.boundedRequest(RootRecoveryControlServiceGrpc.getMutateRootRecoveryMethod(),
                RootRecoveryMutationRequest.parser(), limit);
        var service = ServerServiceDefinition.builder(RootRecoveryControlServiceGrpc.SERVICE_NAME)
                .addMethod(read, ServerCalls.asyncUnaryCall((input, observer) -> {
                    reads++;
                    request = input;
                    observer.onNext(ReadRootSnapshotSlotResponse.newBuilder().setObservation(reply).build());
                    observer.onCompleted();
                }))
                .addMethod(write, ServerCalls.asyncUnaryCall((input, observer) -> {
                    writes++;
                    mutation = input;
                    if (receipt == null) {
                        observer.onError(Status.UNAVAILABLE.asRuntimeException());
                        return;
                    }
                    observer.onNext(RootRecoveryMutationResponse.newBuilder().setSnapshot(receipt).build());
                    observer.onCompleted();
                })).build();
        server = InProcessServerBuilder.forName(name).directExecutor().addService(service).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        admin = new RootRecoveryAuthorityClient(channel, ROOT, ADMIN, 7);
    }

    @AfterEach
    void close() {
        channel.shutdownNow();
        server.shutdownNow();
    }

    private MetaCallDeadline budget() {
        return MetaCallDeadline.start(deadline, Duration.ofSeconds(5));
    }

    private SnapshotSlot selection() {
        return assertInstanceOf(SnapshotSlot.class,
                admin.readScopedArchiveRoleSlot(WORKER, NoPending.EXPECTED, deadline, budget()));
    }

    private SnapshotReceipt issue(SnapshotSlot slot) {
        return assertInstanceOf(SnapshotReceipt.class, admin.issueScopedArchiveRole(slot, anchor, 2, expires,
                WORKER, NoPending.EXPECTED, deadline, budget()));
    }

    @Test
    void legacyReadsOmitOptInAndMissingSelectionNeverFallsBack() {
        var selected = reply;
        reply = observed;
        admin.readRoleSlot(WORKER, NoPending.EXPECTED, deadline, budget());
        assertFalse(request.hasIncludeArchiveSelection());
        var original = request;
        var missing = assertThrows(StatusRuntimeException.class, this::selection);
        assertEquals(Status.Code.DATA_LOSS, missing.getStatus().getCode());
        assertEquals(original.toBuilder().setIncludeArchiveSelection(true).build(), request);
        assertEquals(2, reads);
        reply = selected;
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> admin.readRoleSlot(WORKER, NoPending.EXPECTED, deadline, budget())).getStatus().getCode());
        assertThrows(StatusRuntimeException.class, () -> RootSnapshotSlotChecks.requireObservation(
                original.toBuilder().setIncludeArchiveSelection(false).build(), observed, deadline));
        assertThrows(IllegalArgumentException.class,
                () -> admin.readScopedArchiveRoleSlot(ROOT, NoPending.EXPECTED, deadline, budget()));
        assertThrows(IllegalArgumentException.class, () -> admin.readScopedArchiveRoleSlot(
                route("system/coordinator-registry/v1", 4), NoPending.EXPECTED, deadline, budget()));
        assertEquals(3, reads);
        assertEquals(0, writes);
    }

    @Test
    void rejectsPartialSelectionWrongDigestsAndActivationOutsideTheSelectedCut() {
        var zero = ByteString.copyFrom(new byte[32]);
        for (var invalid : List.of(reply.toBuilder().clearScopedArchive(),
                reply.toBuilder().clearPolicyRecordSha256(), reply.toBuilder().setPolicyRecordSha256(zero),
                reply.toBuilder().setPolicyRecordSha256(ByteString.EMPTY),
                reply.toBuilder().setScopedArchive(WITNESS.toBuilder().clearActivated()),
                reply.toBuilder().setScopedArchive(WITNESS.toBuilder().setActivated(CUT.toBuilder().setIndex(4))),
                reply.toBuilder().setScopedArchive(WITNESS.toBuilder().setActivated(CUT.toBuilder().setIndex(10))),
                reply.toBuilder().setScopedArchive(WITNESS.toBuilder().setActivated(CUT.toBuilder().setNodeId(1))),
                reply.toBuilder().setScopedArchive(WITNESS.toBuilder().setQualificationSha256(zero)),
                reply.toBuilder().setScopedArchive(WITNESS.toBuilder().setPolicyConfigSha256(ADMIN.substring(1))))) {
            reply = invalid.build();
            var error = assertThrows(StatusRuntimeException.class, this::selection);
            assertEquals(Status.Code.DATA_LOSS, error.getStatus().getCode());
        }
        var grant = RootSnapshotTarget.getDefaultInstance();
        var grantRequest = request.toBuilder().setGrant(grant).build();
        var grantReply = observed.toBuilder().setGrant(grant).setScopedArchive(WITNESS)
                .setPolicyRecordSha256(POLICY).build();
        assertThrows(StatusRuntimeException.class,
                () -> RootSnapshotSlotChecks.requireObservation(grantRequest, grantReply, deadline));
        assertEquals(0, writes);
    }

    @Test
    void firstIssueUsesTheSelectedPolicyRecordAndNoProtectedVersionPreimage() {
        var selected = selection();
        assertTrue(request.hasRole() && request.getIncludeArchiveSelection());
        assertEquals(0, writes);
        var result = issue(selected);
        assertFalse(result.replay());
        assertFalse(mutation.getRole().hasExpectedRoleSha256());
        assertEquals(request.getAbsoluteDeadline(), mutation.getAbsoluteDeadline());
        assertEquals(request.getRootRoute(), mutation.getRoute());
        assertEquals(request.getTargetRoute(), mutation.getRole().getTargetRoute());
        var issue = mutation.getRole().getIssueScopedArchive();
        assertEquals(anchor.wire(), issue.getAnchor());
        assertEquals(WITNESS, issue.getWitness());
        assertEquals(POLICY, issue.getExpectedPolicySha256());
        assertEquals(2, issue.getCapabilities());
        assertEquals(expires, MetaWireCodec.decodeInstant(issue.getExpiresAt()));
        assertEquals(1, writes);
    }

    @Test
    void revokedRoleSuppliesOnlyCasDigestAndUnknownSubmissionIsNotReplayed() {
        var old = RootSnapshotSlotVersion.newBuilder().setIssued(CUT.toBuilder().setIndex(7)).setChanged(CUT)
                .setRecordSha256(RECORD).setCertificateSha256(ADMIN).setActive(false)
                .setExpiresAt(MetaWireCodec.encodeInstant(now.minusSeconds(1)))
                .setRole(RootSnapshotRoleVersion.newBuilder().setCapabilities(1))
                .setScopedOrdinary(WITNESS.toBuilder().setPolicyConfigSha256(RECORD)).build();
        reply = reply.toBuilder().setOrdinaryScoped(old).build();
        var selected = selection();
        receipt = null;
        var error = assertThrows(StatusRuntimeException.class, () -> issue(selected));
        assertEquals(Status.Code.UNAVAILABLE, error.getStatus().getCode());
        assertEquals(RECORD, mutation.getRole().getExpectedRoleSha256());
        assertEquals(WITNESS, mutation.getRole().getIssueScopedArchive().getWitness());
        assertEquals(1, writes);
        assertEquals(1, reads);
    }

    @Test
    void originalRecordRevisionMayPrecedeOnlyAReplay() {
        var selected = selection();
        receipt = receipt.toBuilder().setAppliedRevision(11).setReplay(true).build();
        assertTrue(issue(selected).replay());
        receipt = receipt.toBuilder().setRecordRevision(12).build();
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> issue(selected)).getStatus().getCode());
        receipt = receipt.toBuilder().setRecordRevision(10).setReplay(false).build();
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> issue(selected)).getStatus().getCode());
        assertEquals(3, writes);
    }

    @Test
    void ordinaryExecutionCannotIssueSnapshotRolesOrGrants() {
        var wrong = new AnchorFence("query-1", "operator", "incarnation", 5, now.minusSeconds(1), expires);
        var target = RootSnapshotTarget.newBuilder()
                .setClusterIncarnation(ByteString.copyFrom(WORKER.clusterIncarnation()))
                .setGroupId(ByteString.copyFrom(WORKER.groupId()))
                .setNodeId(0).setStorageGeneration(1).build();
        byte[] scope = WORKER.scopeId();
        byte[] role = RECORD.toByteArray();
        assertThrows(IllegalArgumentException.class,
                () -> admin.issueRole(null, wrong, 1, expires, WORKER, deadline, budget()));
        assertThrows(IllegalArgumentException.class,
                () -> admin.issueRecoveryRole(scope, CUT, wrong, expires, WORKER, deadline, budget()));
        assertThrows(IllegalArgumentException.class,
                () -> admin.issueGrant(WORKER, role, null, wrong, target, CUT, expires, deadline, budget()));
        assertThrows(IllegalArgumentException.class, () -> admin.issueRecoveryGrant(
                scope, CUT, WORKER, role, null, wrong, target, CUT, expires, deadline, budget()));
        assertEquals(0, reads);
        assertEquals(0, writes);
    }

    @Test
    void invalidAnchorScopeOrCapabilityCannotDispatch() {
        var selected = selection();
        var wrong = new AnchorFence("other", "operator", "incarnation", 5, now.minusSeconds(1), expires);
        assertThrows(IllegalArgumentException.class, () -> admin.issueScopedArchiveRole(
                selected, wrong, 2, expires, WORKER, NoPending.EXPECTED, deadline, budget()));
        assertThrows(IllegalArgumentException.class, () -> admin.issueScopedArchiveRole(
                selected, anchor, 2, expires.plusSeconds(1), WORKER, NoPending.EXPECTED, deadline, budget()));
        assertThrows(IllegalArgumentException.class, () -> admin.issueScopedArchiveRole(
                selected, anchor, 4, expires, WORKER, NoPending.EXPECTED, deadline, budget()));
        assertThrows(StatusRuntimeException.class, () -> issue(new SnapshotSlot(observed)));
        assertThrows(StatusRuntimeException.class, () -> admin.issueScopedArchiveRole(
                selected, anchor, 2, expires, route("system/execution-owner/v1", 4),
                NoPending.EXPECTED, deadline, budget()));
        assertEquals(0, writes);
    }
}
