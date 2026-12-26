package org.pangrova.metastore.client.codec;

import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.meta.v1.AnchorInstant;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAuthorityObservation;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionAuthorityRequest;
import org.pangrova.protocol.meta.v1.MetaCoverageExtensionObserver;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadRootSnapshotSlotResponse;
import org.pangrova.protocol.meta.v1.ReadRoute;
import org.pangrova.protocol.meta.v1.ResolveRootRecoveryOperationRequest;
import org.pangrova.protocol.meta.v1.RootRecoveryMutationRequest;
import org.pangrova.protocol.meta.v1.RootScopedArchiveAuthority;
import org.pangrova.protocol.meta.v1.RootSnapshotGrantChange;
import org.pangrova.protocol.meta.v1.RootSnapshotRoleChange;
import org.pangrova.protocol.meta.v1.RootSnapshotRoleSlot;
import org.pangrova.protocol.meta.v1.RootSnapshotRoleVersion;
import org.pangrova.protocol.meta.v1.RootSnapshotScopedArchiveGrantIssue;
import org.pangrova.protocol.meta.v1.RootSnapshotScopedArchiveRoleIssue;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotObservation;
import org.pangrova.protocol.meta.v1.RootSnapshotSlotVersion;
import org.pangrova.protocol.meta.v1.RootSnapshotTarget;
import org.pangrova.protocol.meta.v1.WorkerSoftTelemetry;

import java.util.HexFormat;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Standard protobuf wire acceptance; field order is no longer canonicalized or rejected. */
class MetaWireOrderTest {
    @Test
    void acceptsFieldOrderVariantsAndUnknownFields() {
        var parser = MetaCoverageExtensionAuthorityObservation.parser();
        byte[] prostOrder = HexFormat.of().parseHex("3a002a0170320169");
        byte[] javaOrder = HexFormat.of().parseHex("2a01703201693a00");
        var fromProst = MetaWireCodec.parseCanonical(prostOrder, parser, prostOrder.length);
        var fromJava = MetaWireCodec.parseCanonical(javaOrder, parser, javaOrder.length);
        assertEquals(fromProst, fromJava);
        assertEquals("p", fromProst.getProviderLogicalId());
        assertEquals("i", fromProst.getProviderProcessIncarnation());
        assertEquals(MetaCoverageExtensionAuthorityObservation.SelectedCase.CURRENT_READ_ONLY_OBSERVER,
                fromProst.getSelectedCase());

        byte[] unknown = new byte[javaOrder.length + 3];
        System.arraycopy(javaOrder, 0, unknown, 0, javaOrder.length);
        unknown[javaOrder.length] = (byte) 0xa0;
        unknown[javaOrder.length + 1] = 6;
        unknown[javaOrder.length + 2] = 1;
        var withUnknown = MetaWireCodec.parseCanonical(unknown, parser, unknown.length);
        assertEquals("p", withUnknown.getProviderLogicalId());
        assertEquals("i", withUnknown.getProviderProcessIncarnation());
        assertEquals(fromProst.getSelectedCase(), withUnknown.getSelectedCase());

        assertThrows(IllegalArgumentException.class, () ->
                MetaWireCodec.parseCanonical(javaOrder, parser, javaOrder.length - 1));
        for (byte[] malformed : new byte[][] {{0x3a, 1}, {0x0e}, {0x00}}) {
            assertThrows(IllegalArgumentException.class, () ->
                    MetaWireCodec.parseCanonical(malformed, parser, malformed.length));
        }
    }

    @Test
    void acceptsStandardDuplicateScalarEncoding() {
        // WorkerSoftTelemetry.sample_sequence is field 7 (tag 0x38); standard protobuf keeps the last value.
        byte[] duplicate = new byte[] {0x38, 1, 0x38, 2};
        var value = MetaWireCodec.parseCanonical(duplicate, WorkerSoftTelemetry.parser(), duplicate.length);
        assertEquals(2, value.getSampleSequence());
    }

    @Test
    void interleavedOneofsRoundTripThroughStandardEncoding() {
        var route = ReadRoute.newBuilder()
                .setClusterIncarnation(ByteString.copyFrom(new byte[] {1}))
                .setGroupId(ByteString.copyFrom(new byte[] {2}))
                .setScopeId(ByteString.copyFrom(new byte[] {3}))
                .setOwnerEpoch(4).setDirectoryRevision(5).setAuthorityEpoch(6).build();
        var anchor = AnchorInstant.newBuilder().setEpochSecond(10).setNano(20).build();
        var log = RaftLogId.newBuilder().setTerm(1).setNodeId(2).setIndex(3).build();

        var role = RootSnapshotRoleChange.newBuilder()
                .setExpectedRoleSha256(ByteString.copyFrom(new byte[] {0x11}))
                .setTargetRoute(route)
                .setIssueScopedArchive(RootSnapshotScopedArchiveRoleIssue.getDefaultInstance()).build();
        checkRoundTrip(RootSnapshotRoleChange.parser(), role);

        var grant = RootSnapshotGrantChange.newBuilder()
                .setTarget(RootSnapshotTarget.newBuilder()
                        .setClusterIncarnation(ByteString.copyFrom(new byte[] {1}))
                        .setGroupId(ByteString.copyFrom(new byte[] {2})))
                .setExpectedRoleSha256(ByteString.copyFrom(new byte[] {3}))
                .setExpectedGrantSha256(ByteString.copyFrom(new byte[] {4}))
                .setTargetRoute(route)
                .setIssueScopedArchive(RootSnapshotScopedArchiveGrantIssue.getDefaultInstance()).build();
        checkRoundTrip(RootSnapshotGrantChange.parser(), grant);

        var recovery = RootRecoveryMutationRequest.newBuilder()
                .setRoute(route)
                .setOperationId(ByteString.copyFrom(new byte[] {5}))
                .setAbsoluteDeadline(anchor)
                .setOriginalAdminCertificateSha256(ByteString.copyFrom(new byte[] {6}))
                .setOriginalAdminEnrollmentRevision(7)
                .setRole(role).build();
        checkRoundTrip(RootRecoveryMutationRequest.parser(), recovery);

        var resolve = ResolveRootRecoveryOperationRequest.newBuilder()
                .setOriginal(recovery).setStatusDeadline(anchor).build();
        checkRoundTrip(ResolveRootRecoveryOperationRequest.parser(), resolve);

        var slotVersion = RootSnapshotSlotVersion.newBuilder()
                .setRecordSha256(ByteString.copyFrom(new byte[] {8}))
                .setIssued(log).setChanged(log).setExpiresAt(anchor).setActive(true)
                .setCertificateSha256(ByteString.copyFrom(new byte[] {9}))
                .setScopedOrdinary(RootScopedArchiveAuthority.getDefaultInstance())
                .setRole(RootSnapshotRoleVersion.getDefaultInstance()).build();
        checkRoundTrip(RootSnapshotSlotVersion.parser(), slotVersion);

        var observation = RootSnapshotSlotObservation.newBuilder()
                .setRoute(route).setApplied(log).setObservedAt(anchor)
                .setCurrent(slotVersion)
                .setRole(RootSnapshotRoleSlot.getDefaultInstance())
                .setScopedArchive(RootScopedArchiveAuthority.getDefaultInstance())
                .setPolicyRecordSha256(ByteString.copyFrom(new byte[] {10})).build();
        checkRoundTrip(RootSnapshotSlotObservation.parser(), observation);

        var readResponse = ReadRootSnapshotSlotResponse.newBuilder().setObservation(observation).build();
        checkRoundTrip(ReadRootSnapshotSlotResponse.parser(), readResponse);

        var coverage = MetaCoverageExtensionAuthorityObservation.newBuilder()
                .setRequest(MetaCoverageExtensionAuthorityRequest.getDefaultInstance())
                .setObservedApplied(log).setExpiresAt(anchor)
                .setProviderLogicalId("provider").setProviderProcessIncarnation("incarnation")
                .setCurrentReadOnlyObserver(MetaCoverageExtensionObserver.getDefaultInstance()).build();
        checkRoundTrip(MetaCoverageExtensionAuthorityObservation.parser(), coverage);
    }

    private static <T extends Message> void checkRoundTrip(Parser<T> parser, T value) {
        byte[] wire = value.toByteArray();
        assertEquals(value, MetaWireCodec.parseCanonical(wire, parser, wire.length));
    }
}
