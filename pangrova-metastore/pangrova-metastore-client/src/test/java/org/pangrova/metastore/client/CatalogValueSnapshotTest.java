package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import com.google.protobuf.UnknownFieldSet;
import com.google.protobuf.UnsafeByteOperations;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaselineComplete;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogConfigPolicy;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.RootRecoveryOperationMissing;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotObservation;
import org.pangrova.protocol.meta.v1.SourceAuthorityMissing;
import org.pangrova.protocol.meta.v1.SourceAuthorityMutationReceipt;
import org.pangrova.protocol.meta.v1.SourceCatalogConfigProgressOutcome;
import org.pangrova.protocol.meta.v1.WorkerReadCut;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Reuse caller-owned buffers after construction, including bytes nested inside protobuf messages. */
class CatalogValueSnapshotTest {
    private static final String DIGEST = "5a".repeat(32);
    private static final RaftLogId CUT = RaftLogId.newBuilder().setTerm(1).setNodeId(2).setIndex(3).build();

    @Test
    void nativeNamesAndSignedArtifactsRetainTheBytesThatWereChecked() {
        byte[] input = bytes();
        var original = ByteString.copyFrom(input);
        var shared = UnsafeByteOperations.unsafeWrap(input);
        var owner = new CatalogCellVerifier.NativeFormatOwner(true, shared);
        var identity = new ManagedFormatIntentCodec.Identity("tenant", "lake", "sales", "orders", "deployment", 1,
                UUID.randomUUID(), "s3://warehouse/orders", DIGEST, shared);
        var revision = new ExactObjectRevision(StorageType.S3, DIGEST, "policy/origin", "version-1", input.length);
        var object = new ObjectRef(revision, Sha256Digests.sha256Hex(input));
        var artifact = new ManagedFormatIntentCodec.SignedArtifact(shared, object);
        var encoded = new SourceCatalogIntentCodec.EncodedCatalogIntent(shared, shared, shared, Instant.EPOCH);
        byte[] path = new byte[32 + 2 * 256 * 32];
        var expectedPath = ByteString.copyFrom(path);
        var name = new ManagedFormatIntentCodec.OriginalName(UUID.randomUUID(), DIGEST,
                UnsafeByteOperations.unsafeWrap(path));

        Arrays.fill(input, (byte) 1);
        Arrays.fill(path, (byte) 2);
        assertEquals(original, owner.namespaceId());
        assertTrue(new CatalogCellVerifier.NativeFormatOwner(false, null).namespaceId().isEmpty());
        assertEquals(original, identity.nativeCatalogNamespaceId());
        assertEquals(original, artifact.canonicalOriginalWire());
        assertEquals(object.contentSha256(), Sha256Digests.sha256Hex(artifact.canonicalOriginalWire().toByteArray()));
        assertEquals(expectedPath, name.originalCompactProof());
        assertEquals(original, encoded.operationId());
        assertEquals(original, encoded.canonicalOriginalBody());
        assertEquals(original, encoded.intentSha256());
    }

    @Test
    void recoveryAttemptsAndAbsenceKeepTheExactScopeAndOperation() {
        byte[] input = bytes();
        var original = ByteString.copyFrom(input);
        var shared = UnsafeByteOperations.unsafeWrap(input);
        var scope = new RootRecoveryAuthorityClient.ScopeAttempt(shared, CUT);
        var floor = new RootRecoveryAuthorityClient.FloorAttempt(CUT, shared);
        var slot = new RootRecoveryAuthorityClient.SnapshotSlot(RootSnapshotSlotObservation.newBuilder()
                .setRoute(ReadRoute.newBuilder().setScopeId(shared)).setApplied(CUT).setPolicyRecordSha256(shared)
                .build());
        var missing = RootRecoveryOperationMissing.newBuilder().setApplied(CUT)
                .setOperationId(shared).setIntentSha256(shared).build();
        var recovery = new RootRecoveryAuthorityClient.Missing(missing);
        var bootstrap = new SourceBootstrapAuthorityClient.Missing(missing);
        var route = new MetaRoute(input, input, input, 1, 1, 1);
        var pending = new RootRecoveryAuthorityClient.PendingScope(route, CUT, CUT, input);
        var active = new RootRecoveryAuthorityClient.ActiveScope(route, CUT, CUT, CUT, input, Instant.EPOCH);

        Arrays.fill(input, (byte) 2);
        assertEquals(original, scope.scopeId());
        assertEquals(original, floor.pendingSha256());
        assertEquals(original, slot.observation().getRoute().getScopeId());
        assertEquals(original, slot.observation().getPolicyRecordSha256());
        assertEquals(original, recovery.observation().getIntentSha256());
        assertEquals(original, bootstrap.observation().getOperationId());
        assertArrayEquals(original.toByteArray(), pending.groupDescriptorSha256());
        assertArrayEquals(original.toByteArray(), active.proofSha256());
        assertEquals(CUT, pending.membership());
        assertEquals(CUT, active.recoverableFloor());
    }

    @Test
    void catalogMutationAndNestedProgressRetainTheOriginalTransfer() {
        byte[] input = bytes();
        var original = ByteString.copyFrom(input);
        var shared = UnsafeByteOperations.unsafeWrap(input);
        var receipt = SourceAuthorityMutationReceipt.newBuilder().setIntentSha256(shared)
                .setCatalogConfigProgress(SourceCatalogConfigProgressOutcome.newBuilder()
                        .setAction(3).setPhase(3).setTransferSha256(shared)).build();
        var committed = new SourceCatalogAuthorityClient.Committed(receipt);
        var missing = new SourceCatalogAuthorityClient.Missing(SourceAuthorityMissing.newBuilder()
                .setOperationId(shared).setApplied(CUT).setIntentSha256(shared).build());

        Arrays.fill(input, (byte) 3);
        assertEquals(original, committed.receipt().getIntentSha256());
        assertEquals(original, committed.receipt().getCatalogConfigProgress().getTransferSha256());
        assertEquals(original, missing.observation().getOperationId());
        assertEquals(original, missing.observation().getIntentSha256());
    }

    @Test
    void rosterChargesUnknownRecordFieldsAcrossIndividuallyBoundedPages() {
        var extension = UnknownFieldSet.Field.newBuilder()
                .addLengthDelimited(ByteString.copyFrom(new byte[4096])).build();
        var fields = UnknownFieldSet.newBuilder().addField(500, extension).build();
        var first = CatalogCellVerifierTest.managedGolden().toBuilder().setUnknownFields(fields).build();
        var second = CatalogCellVerifierTest.golden().toBuilder().setUnknownFields(fields).build();
        var cut = WorkerReadCut.newBuilder().setApplied(CUT.toBuilder().setIndex(100)).build();
        int size = first.getSerializedSize() + second.getSerializedSize();
        var exact = new VerifiedCoordinatorCatalogBaseline.Roster(2, size);
        exact.add(first, cut);
        exact.add(second, cut);
        var workflow = MetaCallDeadline.start(Instant.now().plusSeconds(5), Duration.ofSeconds(5));
        var baseline = new VerifiedCoordinatorCatalogBaseline(cut, exact,
                CoordinatorCatalogBaselineComplete.getDefaultInstance(), workflow);
        assertEquals(List.of(first, second), baseline.records());
        var over = new VerifiedCoordinatorCatalogBaseline.Roster(2, size - 1);
        over.add(first, cut);
        var failure = assertThrows(IllegalArgumentException.class, () -> over.add(second, cut));
        assertTrue(failure.getMessage().contains("roster"));
    }

    @Test
    void bindingAReadEpochKeepsTheVerifiedCutRosterSealAndPolicy() {
        var record = CatalogCellVerifierTest.golden();
        var event = CatalogEventVerifierTest.golden();
        byte[] descriptor = record.getDescriptorSha256().toByteArray();
        var borrowed = UnsafeByteOperations.unsafeWrap(descriptor);
        var supplied = record.toBuilder().setDescriptorSha256(borrowed).build();
        var verified = CatalogCellVerifier.verify(supplied);
        var invalidation = CatalogEventVerifier.verify(event.toBuilder().setDescriptorSha256(borrowed).build());
        var cut = WorkerReadCut.newBuilder().setRoute(ReadRoute.newBuilder().setScopeId(borrowed))
                .setApplied(CUT.toBuilder().setIndex(100)).build();
        var complete = CoordinatorCatalogBaselineComplete.newBuilder().setCompletedSeal(borrowed).build();
        var limit = Duration.ofSeconds(10);
        var workflow = MetaCallDeadline.start(MetaCallDeadline.absoluteAfter(limit), limit);
        var roster = new VerifiedCoordinatorCatalogBaseline.Roster(1, 8192);
        roster.add(supplied, cut);
        var baseline = new VerifiedCoordinatorCatalogBaseline(cut, roster, complete, workflow);
        var policy = new VerifiedCoordinatorCatalogConfigPolicy(CoordinatorCatalogConfigPolicy.newBuilder()
                .setCut(cut).setAcceptanceSha256(borrowed).build(), workflow);

        Arrays.fill(descriptor, (byte) 4);
        var bound = baseline.boundToReadEpoch(17);
        var expected = record.getDescriptorSha256();
        assertEquals(expected, verified.commitment());
        assertEquals(expected, invalidation.descriptorSha256());
        assertEquals(event.getPosition(), invalidation.position());
        assertNotSame(event.getPosition(), invalidation.position());
        assertEquals(expected, bound.cut().getRoute().getScopeId());
        assertEquals(List.of(record), bound.records());
        assertEquals(expected, bound.complete().getCompletedSeal());
        assertEquals(expected, policy.observation().getCut().getRoute().getScopeId());
        assertEquals(expected, policy.observation().getAcceptanceSha256());
        assertEquals(17, bound.localReadEpoch());
    }

    private static byte[] bytes() {
        byte[] value = new byte[32];
        Arrays.fill(value, (byte) 0x5a);
        return value;
    }
}
