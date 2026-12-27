package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CurrentExecutionAnchor;
import org.pangrova.protocol.meta.v1.CurrentRootRecoveryActor;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRootRecoveryActorRequest;
import org.pangrova.protocol.meta.v1.ReadRootRecoveryActorResponse;
import org.pangrova.protocol.meta.v1.ReadRootSnapshotSlotRequest;
import org.pangrova.protocol.meta.v1.ResolveRootRecoveryOperationRequest;
import org.pangrova.protocol.meta.v1.ResolveRootRecoveryOperationResponse;
import org.pangrova.protocol.meta.v1.ResolveSourceBootstrapRequest;
import org.pangrova.protocol.meta.v1.ResolveSourceBootstrapResponse;
import org.pangrova.protocol.meta.v1.RootActorMutationReceipt;
import org.pangrova.protocol.meta.v1.RootEnrollActor;
import org.pangrova.protocol.meta.v1.RootEnrollmentRole;
import org.pangrova.protocol.meta.v1.RootRecoveryAnchorMutationReceipt;
import org.pangrova.protocol.meta.v1.RootRecoveryControlServiceGrpc;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationRequest;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationResponse;
import org.pangrova.protocol.meta.v1.RootRecoveryOperationMissing;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailable;
import org.pangrova.protocol.meta.v1.RootRecoveryUnavailableReason;
import org.pangrova.protocol.meta.v1.RootSnapshotGrantVersion;
import org.pangrova.protocol.meta.v1.RootSnapshotOrdinaryVersion;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotObservation;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotVersion;
import org.pangrova.protocol.meta.v1.RootSnapshotTarget;
import org.pangrova.protocol.meta.v1.SourceBootstrapMutationRequest;
import org.pangrova.protocol.meta.v1.SourceBootstrapMutationResponse;
import org.pangrova.protocol.meta.v1.SourceBootstrapServiceGrpc;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.security.KeyPairGenerator;
import java.security.MessageDigest;
import java.security.Signature;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Exercise the generated status RPCs separately from the live Rust process and mTLS interop suite. */
final class RootRecoveryResolutionTest {
    private static final ByteString ADMIN = ByteString.copyFromUtf8("a".repeat(32));
    private static final ByteString TARGET = ByteString.copyFromUtf8("b".repeat(32));
    private static final ByteString OPERATION = ByteString.copyFromUtf8("revoke-1");
    private static final Instant ORIGINAL = Instant.ofEpochSecond(10, 123_456_789);
    private static final MetaRoute ROOT = new MetaRoute(new byte[]{1}, new byte[]{2},
            ByteString.copyFromUtf8("system/root-directory/v1").toByteArray(), 1, 3, 1);
    private static final RaftLogId CUT = RaftLogId.newBuilder().setTerm(1).setNodeId(0).setIndex(9).build();

    private final Instant status = Instant.now().plusSeconds(30).truncatedTo(ChronoUnit.MICROS);
    private final AtomicLong elapsed = new AtomicLong();
    private final Duration cap = Duration.ofSeconds(5);
    private Server server;
    private ManagedChannel channel;
    private ResolveRootRecoveryOperationRequest observedRoot;
    private ResolveSourceBootstrapRequest observedSource;
    private ResolveRootRecoveryOperationResponse rootReply;
    private CurrentRootRecoveryActor actorReply;
    private ResolveSourceBootstrapResponse sourceReply;
    private int reads;
    private int mutations;
    private boolean expireOnReply;

    @BeforeEach
    void start() throws IOException {
        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name).directExecutor()
                .addService(new RootRecoveryControlServiceGrpc.RootRecoveryControlServiceImplBase() {
                    @Override
                    public void readRootRecoveryActor(ReadRootRecoveryActorRequest request,
                            StreamObserver<ReadRootRecoveryActorResponse> observer) {
                        reads++;
                        observer.onNext(ReadRootRecoveryActorResponse.newBuilder().setActor(actorReply).build());
                        observer.onCompleted();
                    }

                    @Override
                    public void resolveRootRecoveryOperation(ResolveRootRecoveryOperationRequest request,
                            StreamObserver<ResolveRootRecoveryOperationResponse> observer) {
                        reads++;
                        observedRoot = request;
                        if (expireOnReply) elapsed.set(cap.toNanos());
                        observer.onNext(rootReply);
                        observer.onCompleted();
                    }

                    @Override
                    public void mutateRootRecovery(RootRecoveryMutationRequest request,
                            StreamObserver<RootRecoveryMutationResponse> observer) {
                        mutations++;
                        observer.onError(Status.FAILED_PRECONDITION.asRuntimeException());
                    }
                })
                .addService(new SourceBootstrapServiceGrpc.SourceBootstrapServiceImplBase() {
                    @Override
                    public void resolveSourceBootstrap(ResolveSourceBootstrapRequest request,
                            StreamObserver<ResolveSourceBootstrapResponse> observer) {
                        reads++;
                        observedSource = request;
                        observer.onNext(sourceReply);
                        observer.onCompleted();
                    }

                    @Override
                    public void mutateSourceBootstrap(SourceBootstrapMutationRequest request,
                            StreamObserver<SourceBootstrapMutationResponse> observer) {
                        mutations++;
                        observer.onError(Status.FAILED_PRECONDITION.asRuntimeException());
                    }
                }).build().start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
    }

    @AfterEach
    void close() {
        channel.shutdownNow();
        server.shutdownNow();
        assertEquals(0, mutations);
    }

    private MetaCallDeadline workflow() {
        Instant now = Instant.now();
        return MetaCallDeadline.fromOriginalSample(status, cap, now, 0, now, Instant::now, elapsed::get);
    }

    private RootRecoveryAuthorityClient.Resolution revoke(Instant until, MetaCallDeadline workflow) {
        return new RootRecoveryAuthorityClient(channel, ROOT, ADMIN, 7)
                .resolveRevoke(OPERATION.toByteArray(), TARGET.toByteArray(), 5, ORIGINAL, until, workflow);
    }

    @Test
    void slotRequiresExactLiveSelectorAndPreservesOriginalGrantGeneration() {
        var route = MetaWireCodec.encodeRoute(ROOT);
        var target = RootSnapshotTarget.newBuilder().setClusterIncarnation(route.getClusterIncarnation())
                .setGroupId(route.getGroupId()).setNodeId(0).setStorageGeneration(2).build();
        var original = target.toBuilder().setStorageGeneration(1).build();
        var request = ReadRootSnapshotSlotRequest.newBuilder().setRootRoute(route).setTargetRoute(route)
                .setAbsoluteDeadline(MetaWireCodec.encodeInstant(status)).setGrant(target).build();
        var grant = RootSnapshotGrantVersion.newBuilder().setTarget(original).setMaximumTarget(CUT)
                .setRoleSha256(TARGET).build();
        var version = RootSnapshotSlotVersion.newBuilder().setIssued(CUT).setChanged(CUT).setRecordSha256(ADMIN)
                .setCertificateSha256(TARGET).setActive(true).setExpiresAt(MetaWireCodec.encodeInstant(ORIGINAL.truncatedTo(ChronoUnit.MICROS)))
                .setOrdinary(RootSnapshotOrdinaryVersion.getDefaultInstance()).setGrant(grant).build();
        var slot = RootSnapshotSlotObservation.newBuilder().setRoute(route).setGrant(target).setApplied(CUT)
                .setObservedAt(MetaWireCodec.encodeInstant(ORIGINAL)).setCurrent(version).build();
        RootSnapshotSlotChecks.requireObservation(request, slot, status);
        var wrongNode = grant.toBuilder().setTarget(original.toBuilder().setNodeId(3));
        var noGeneration = grant.toBuilder().setTarget(original.toBuilder().clearStorageGeneration());
        for (var changed : List.of(slot.toBuilder().setGrant(original),
                slot.toBuilder().setCurrent(version.toBuilder().setGrant(wrongNode)),
                slot.toBuilder().setCurrent(version.toBuilder().setGrant(noGeneration)),
                slot.toBuilder().setCurrent(version.toBuilder().setChanged(CUT.toBuilder().setTerm(2))),
                slot.toBuilder().setCurrent(version.toBuilder().clearActive()),
                slot.toBuilder().setPending(version), slot.toBuilder().setOrdinaryScoped(version))) {
            var error = assertThrows(StatusRuntimeException.class,
                    () -> RootSnapshotSlotChecks.requireObservation(request, changed.build(), status));
            assertEquals(Status.Code.DATA_LOSS, error.getStatus().getCode());
        }
    }

    @Test
    void originalActorAndFenceRejectLossyIdentifiersBeforeDispatch() {
        var client = new RootRecoveryAuthorityClient(channel, ROOT, ADMIN, 7);
        var actor = RootEnrollActor.newBuilder().setCertificateSha256(TARGET)
                .setRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_ADMINISTRATOR)
                .setLogicalId("admin").setProcessIncarnation("one").setRegistryAuthorityEpoch(1)
                .addAllowedScopeIds(ByteString.copyFrom(ROOT.scopeId())).build();
        assertThrows(IllegalArgumentException.class, () -> new RootRecoveryAuthorityClient.AnchorFence(
                "system/root-recovery/v1", null, "one", 1, ORIGINAL, status));
        assertThrows(IllegalArgumentException.class, () -> new RootRecoveryAuthorityClient.AnchorFence(
                "system/root-recovery/v1", "admin", null, 1, ORIGINAL, status));
        for (String bad : List.of("x".repeat(129), "\u3000", "a" + (char) 0,
                "a" + Character.MIN_HIGH_SURROGATE, Character.MIN_LOW_SURROGATE + "a")) {
            assertThrows(IllegalArgumentException.class, () -> client.enroll(OPERATION.toByteArray(),
                    actor.toBuilder().setLogicalId(bad).build(), status, workflow()));
            assertThrows(IllegalArgumentException.class, () -> client.resolveEnroll(OPERATION.toByteArray(),
                    actor.toBuilder().setProcessIncarnation(bad).build(), ORIGINAL, status, workflow()));
            assertThrows(IllegalArgumentException.class, () -> new RootRecoveryAuthorityClient.AnchorFence(
                    bad, "admin", "one", 1, ORIGINAL, status));
            assertThrows(IllegalArgumentException.class, () -> new RootRecoveryAuthorityClient.AnchorFence(
                    "system/root-recovery/v1", bad, "one", 1, ORIGINAL, status));
            assertThrows(IllegalArgumentException.class, () -> new RootRecoveryAuthorityClient.AnchorFence(
                    "system/root-recovery/v1", "admin", bad, 1, ORIGINAL, status));
        }
        assertThrows(IllegalArgumentException.class, () -> client.enroll(OPERATION.toByteArray(),
                actor.toBuilder().setProcessIncarnation("i".repeat(65)).build(), status, workflow()));
        assertThrows(IllegalArgumentException.class, () -> new RootRecoveryAuthorityClient.AnchorFence(
                "system/root-recovery/v1", "admin", "i".repeat(65), 1, ORIGINAL, status));
        assertEquals(0, reads);
    }

    @Test
    void originalEnrollmentActorObservationAndCommittedAnchorKeepExactScalarLimits() {
        String scalar = Character.toString(0x1F680);
        String id = scalar.repeat(128);
        String incarnation = scalar.repeat(64);
        var client = new RootRecoveryAuthorityClient(channel, ROOT, ADMIN, 7);
        var actor = RootEnrollActor.newBuilder().setCertificateSha256(TARGET)
                .setRole(RootEnrollmentRole.ROOT_ENROLLMENT_ROLE_ADMINISTRATOR)
                .setLogicalId(id).setProcessIncarnation(incarnation).setRegistryAuthorityEpoch(1)
                .addAllowedScopeIds(ByteString.copyFrom(ROOT.scopeId())).build();
        var original = MetaWireCodec.encodeInstant(ORIGINAL.truncatedTo(ChronoUnit.MICROS));
        rootReply = ResolveRootRecoveryOperationResponse.newBuilder().setActor(RootActorMutationReceipt.newBuilder()
                .setOperationId(OPERATION).setIntentSha256(TARGET).setOriginalDeadline(original)
                .setAppliedRevision(8).setActive(true).setCertificateSha256(TARGET)).build();
        assertInstanceOf(RootRecoveryAuthorityClient.ActorReceipt.class,
                client.resolveEnroll(OPERATION.toByteArray(), actor, ORIGINAL, status, workflow()));
        assertEquals(actor, observedRoot.getOriginal().getEnroll());

        var selected = new RootRecoveryAuthorityClient(channel, ROOT, TARGET, 8);
        actorReply = CurrentRootRecoveryActor.newBuilder().setRoute(MetaWireCodec.encodeRoute(ROOT))
                .setCertificateSha256(TARGET).setEnrollmentRevision(8).setApplied(CUT).setObservedAt(original)
                .setLogicalId(id).setProcessIncarnation(incarnation).build();
        var observed = assertInstanceOf(RootRecoveryAuthorityClient.Administrator.class,
                selected.readAdministrator(status, workflow()));
        assertEquals(id, observed.logicalId());
        assertEquals(incarnation, observed.processIncarnation());
        actorReply = actorReply.toBuilder().setLogicalId(id + "x").build();
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> selected.readAdministrator(status, workflow())).getStatus().getCode());

        var anchor = CurrentExecutionAnchor.newBuilder().setExecutionId("system/root-recovery/v1")
                .setOwnerId(id).setOwnerIncarnation(incarnation).setFencingToken(1)
                .setAcquiredAt(MetaWireCodec.encodeInstant(Instant.ofEpochSecond(9)))
                .setExpiresAt(MetaWireCodec.encodeInstant(Instant.ofEpochSecond(14)));
        var acquire = ByteString.copyFromUtf8("acquire");
        var receipt = RootRecoveryAnchorMutationReceipt.newBuilder().setOperationId(acquire)
                .setIntentSha256(TARGET).setAppliedRevision(10).setOriginalDeadline(original)
                .setAnchorVersion(1).setAnchor(anchor);
        rootReply = ResolveRootRecoveryOperationResponse.newBuilder().setAnchor(receipt).build();
        var fence = assertInstanceOf(RootRecoveryAuthorityClient.AnchorReceipt.class, selected.resolveAcquireAnchor(
                acquire.toByteArray(), 5000, ORIGINAL, status, workflow())).anchor().wire();
        assertEquals(id, fence.getOwnerId());
        assertEquals(incarnation, fence.getOwnerIncarnation());
        rootReply = rootReply.toBuilder().setAnchor(receipt.setAnchor(anchor.setOwnerIncarnation(incarnation + "x")))
                .build();
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class, () ->
                selected.resolveAcquireAnchor(acquire.toByteArray(), 5000, ORIGINAL, status, workflow()))
                .getStatus().getCode());
    }

    @Test
    void expiredOriginalKeepsItsAdministratorAndDeadlineAndRequiresTheExactReceipt() {
        var missing = RootRecoveryOperationMissing.newBuilder().setOperationId(OPERATION)
                .setIntentSha256(TARGET).setApplied(CUT).build();
        rootReply = ResolveRootRecoveryOperationResponse.newBuilder().setMissing(missing).build();
        assertEquals(missing, assertInstanceOf(RootRecoveryAuthorityClient.Missing.class,
                revoke(status, workflow())).observation());
        var original = observedRoot.getOriginal();
        assertEquals(MetaWireCodec.encodeRoute(ROOT), original.getRoute());
        assertEquals(ADMIN, original.getOriginalAdminCertificateSha256());
        assertEquals(7, original.getOriginalAdminEnrollmentRevision());
        assertEquals(TARGET, original.getRevoke().getCertificateSha256());
        assertEquals(5, original.getRevoke().getExpectedEnrollmentRevision());
        assertEquals(ORIGINAL.truncatedTo(ChronoUnit.MICROS),
                MetaWireCodec.decodeInstant(original.getAbsoluteDeadline()));
        assertEquals(status, MetaWireCodec.decodeInstant(observedRoot.getStatusDeadline()));
        var receipt = RootActorMutationReceipt.newBuilder().setOperationId(OPERATION)
                .setIntentSha256(TARGET).setOriginalDeadline(original.getAbsoluteDeadline())
                .setAppliedRevision(10).setActive(false).setCertificateSha256(TARGET);
        rootReply = ResolveRootRecoveryOperationResponse.newBuilder().setActor(receipt).build();
        assertFalse(assertInstanceOf(RootRecoveryAuthorityClient.ActorReceipt.class,
                revoke(status, workflow())).active());
        rootReply = rootReply.toBuilder().setActor(receipt.setActive(true)).build();
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> revoke(status, workflow())).getStatus().getCode());
        assertEquals(3, reads);
    }

    @Test
    void malformedAbsenceOrExpiredReadNeverProvesNonAdmission() {
        var missing = RootRecoveryOperationMissing.newBuilder().setOperationId(OPERATION).setIntentSha256(TARGET);
        rootReply = ResolveRootRecoveryOperationResponse.newBuilder()
                .setMissing(missing.setApplied(CUT.toBuilder().clearNodeId())).build();
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> revoke(status, workflow())).getStatus().getCode());
        rootReply = rootReply.toBuilder().setMissing(missing.setApplied(CUT.toBuilder().setIndex(2))).build();
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> revoke(status, workflow())).getStatus().getCode());
        assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                () -> revoke(ORIGINAL, workflow())).getStatus().getCode());
        assertEquals(2, reads);
        rootReply = rootReply.toBuilder().setMissing(missing.setApplied(CUT)).build();
        expireOnReply = true;
        var originalBudget = workflow();
        assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                () -> revoke(status, originalBudget)).getStatus().getCode());
        assertEquals(Status.Code.DEADLINE_EXCEEDED, assertThrows(StatusRuntimeException.class,
                () -> revoke(status, originalBudget)).getStatus().getCode());
        assertEquals(3, reads);
    }

    @Test
    void signedPageStatusRequiresBothTheOriginalOperationAndItsIntent() throws GeneralSecurityException {
        var route = new MetaRoute(ROOT.clusterIncarnation(), ROOT.groupId(),
                SourceBootstrapCodec.SOURCE_SCOPE.toByteArray(), 1, 9, 1);
        byte[] hash = TARGET.toByteArray();
        var pending = new SourceBootstrapCodec.Pending(route,
                new SourceBootstrapCodec.LogId(1, 0, 9), new SourceBootstrapCodec.LogId(1, 0, 1), hash);
        var rows = List.of(SourceBootstrapCodec.aclAuthorizationRevision(1),
                SourceBootstrapCodec.aclTenant("tenant-a", true, List.of(), List.of(),
                        new TenantQueryLimits(32, 64, 10_000, 1L << 40)),
                SourceBootstrapCodec.sessionTenantRoster("tenant-a"));
        var roster = SourceBootstrapCodec.rosterSummary(rows);
        var authority = new SourceBootstrapCodec.InitialAuthority(
                new SourceBootstrapCodec.ManifestRef(1, hash, "private/acl", "v1", 1, roster.hash()),
                roster.hash(), hash, roster.records(), roster.bytes(), 1, roster.maxKeyBytes(),
                roster.maxValueBytes(), 16, 65536, 1);
        var keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        byte[] encoded = keys.getPublic().getEncoded();
        byte[] publicKey = Arrays.copyOfRange(encoded, encoded.length - 32, encoded.length);
        var policy = new SourceBootstrapCodec.SourcePolicy(64, 1048576, 128, 64, 262144,
                new SourceBootstrapCodec.FramePolicy(1, hash, "private/frame", 15),
                new SourceBootstrapCodec.CatalogConfigPolicy(1, hash, "private/config"),
                hash, hash, MessageDigest.getInstance("SHA-256").digest(publicKey), hash, authority);
        var bootstrap = new SourceBootstrapAuthorityClient(channel, ROOT, ADMIN, 7);
        var signer = Signature.getInstance("Ed25519");
        signer.initSign(keys.getPrivate());
        byte[] body = SourceBootstrapCodec.pageSignedBody(pending, policy, authority, 0, rows);
        signer.update(body);
        var page = ByteString.copyFrom(SourceBootstrapCodec.encodePage(
                pending, policy, authority, 0, rows, publicKey, signer.sign()));
        var observed = new SourceBootstrapCodec.LogId(1, 0, 10);
        signer.update(SourceBootstrapCodec.evidenceSignedBody(pending, observed, policy, authority));
        byte[] evidence = SourceBootstrapCodec.encodeEvidence(
                pending, observed, policy, authority, publicKey, signer.sign());
        // Both artifacts have valid signatures. A different pending record on
        // the same route or an unrelated policy must fail before dispatch.
        var changedPending = new SourceBootstrapCodec.Pending(
                route, pending.created(), pending.membership(), ADMIN.toByteArray());
        var changedPolicy = new SourceBootstrapCodec.SourcePolicy(65, 1048576, 128, 64, 262144,
                policy.frame(), policy.catalogConfig(), hash, hash, policy.bootstrapAuthoritySignerSha256(),
                hash, authority);
        assertThrows(IllegalArgumentException.class, () -> bootstrap.importPage(
                route, changedPending, policy, 0, page.toByteArray(), status, workflow()));
        assertThrows(IllegalArgumentException.class, () -> bootstrap.resolveImportPage(
                route, pending, changedPolicy, 0, page.toByteArray(), ORIGINAL, status, workflow()));
        assertThrows(IllegalArgumentException.class, () -> bootstrap.verifyComplete(
                route, pending, changedPolicy, evidence, status, workflow()));
        assertThrows(IllegalArgumentException.class, () -> bootstrap.resolveVerifyComplete(
                route, changedPending, policy, evidence, ORIGINAL, status, workflow()));
        byte[] unsigned = page.toByteArray();
        Arrays.fill(unsigned, unsigned.length - 64, unsigned.length, (byte) 0);
        assertThrows(IllegalArgumentException.class, () -> bootstrap.resolveImportPage(
                route, pending, policy, 0, unsigned, ORIGINAL, status, workflow()));
        assertEquals(0, reads);
        var denied = RootRecoveryUnavailableReason.ROOT_RECOVERY_UNAVAILABLE_REASON_PERMISSION_DENIED;
        sourceReply = ResolveSourceBootstrapResponse.newBuilder()
                .setUnavailable(RootRecoveryUnavailable.newBuilder().setReason(denied)).build();
        assertEquals(denied, assertInstanceOf(SourceBootstrapAuthorityClient.Unavailable.class,
                bootstrap.resolveImportPage(route, pending, policy, 0, page.toByteArray(), ORIGINAL,
                        status, workflow())).reason());
        var original = observedSource.getOriginal();
        var received = original.getImportPage().getSignedCanonicalPage();
        assertEquals(page, received);
        signer.initVerify(keys.getPublic());
        signer.update(body);
        assertTrue(signer.verify(received.substring(received.size() - 64).toByteArray()));
        assertEquals(ADMIN, original.getOriginalAdminCertificateSha256());
        assertEquals(7, original.getOriginalAdminEnrollmentRevision());
        assertEquals(ORIGINAL.truncatedTo(ChronoUnit.MICROS),
                MetaWireCodec.decodeInstant(original.getAbsoluteDeadline()));
        assertEquals(status, MetaWireCodec.decodeInstant(observedSource.getStatusDeadline()));
        var missing = RootRecoveryOperationMissing.newBuilder().setApplied(CUT)
                .setOperationId(ByteString.copyFrom(SourceBootstrapCodec.pageOperationId(pending, policy, 0)))
                .setIntentSha256(original.getIntentSha256());
        sourceReply = sourceReply.toBuilder().setMissing(missing).build();
        assertInstanceOf(SourceBootstrapAuthorityClient.Missing.class,
                bootstrap.resolveImportPage(route, pending, policy, 0, page.toByteArray(), ORIGINAL, status, workflow()));
        sourceReply = sourceReply.toBuilder().setMissing(missing.setIntentSha256(TARGET)).build();
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> bootstrap.resolveImportPage(route, pending, policy, 0,
                        page.toByteArray(), ORIGINAL, status, workflow())).getStatus().getCode());
        assertEquals(3, reads);
        sourceReply = sourceReply.toBuilder()
                .setUnavailable(RootRecoveryUnavailable.newBuilder().setReason(denied)).build();
        assertEquals(denied, assertInstanceOf(SourceBootstrapAuthorityClient.Unavailable.class,
                bootstrap.resolveVerifyComplete(route, pending, policy, evidence, ORIGINAL,
                        status, workflow())).reason());
        assertEquals(ByteString.copyFrom(evidence),
                observedSource.getOriginal().getVerifyComplete().getSignedCanonicalEvidence());
        assertEquals(4, reads);
    }
}
