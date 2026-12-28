package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.IcebergInputObservation;
import org.pangrova.protocol.meta.v1.IcebergInputSnapshot;
import org.pangrova.protocol.meta.v1.IcebergMetadataSelection;
import org.pangrova.protocol.meta.v1.IcebergReadColumn;
import org.pangrova.protocol.meta.v1.RaftLogId;
import org.pangrova.protocol.meta.v1.ReadIcebergInputRequest;

import java.time.Instant;
import java.util.HexFormat;
import java.util.Optional;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IcebergInputReaderTest {
    private static final ByteString DIGEST = ByteString.copyFrom(HexFormat.of().parseHex("ab".repeat(32)));
    private static final ExactObjectRevision FILE = new ExactObjectRevision(
            StorageType.S3, "44".repeat(32), "orders/v2.json", "v1", 250);
    private final Instant now = Instant.now();
    private final Instant deadline = now.plusSeconds(5);
    private final ReadIcebergInputRequest request = ReadIcebergInputRequest.newBuilder()
            .setRoute(MetaWireCodec.encodeRoute(new MetaRoute(new byte[]{1}, new byte[]{2},
                    ByteString.copyFromUtf8("system/security-source-publication/v1").toByteArray(), 1, 1, 1)))
            .setTenant("tenant").setPrincipal("alice").setAuthorizationRevision(4).setCatalog("lake")
            .setCatalogIncarnation("inc").setCatalogRevision(2).setSchema("sales").setTable("orders")
            .setSelect(IcebergMetadataSelection.getDefaultInstance()).setAbsoluteDeadline(MetaWireCodec.encodeInstant(deadline))
            .build();

    private IcebergInputObservation.Builder observation() {
        var value = IcebergInputObservation.newBuilder().setSelection(request).setRoute(request.getRoute())
                .setObservedAt(MetaWireCodec.encodeInstant(now)).setObservationExpiresAt(MetaWireCodec.encodeInstant(deadline))
                .setApplied(RaftLogId.newBuilder().setIndex(5).setNodeId(1).setTerm(1))
                .setTableUuid(DIGEST.substring(0, 16)).setFormatVersion(2).setTableLocation("s3://bucket/orders")
                .setMetadataLocation("s3://bucket/orders/v2.json").setPreviousMetadataLocation("s3://bucket/orders/v1.json")
                .setSnapshot(IcebergInputSnapshot.newBuilder().setHeadRevision(3).setSnapshotId(21))
                .setCanonicalMetadataRef(ByteString.copyFrom(SourceCatalogIntentCodec.encode(out ->
                        ImmutableRootRefCodec.writeObject(out, new ObjectRef(FILE, "ab".repeat(32))))))
                .setSignedMetadataSha256(DIGEST)
                .addColumns(IcebergReadColumn.newBuilder().setFieldId(1).setName("id").setReadable(true))
                .addColumns(IcebergReadColumn.newBuilder().setFieldId(3).setName("secret").setReadable(false));
        value.getSnapshotBuilder().setHeadSha256(IcebergInputReader.signedHead(value.build()));
        return value;
    }

    @Test
    void distinguishesMetadataFromNativeMembership() {
        var message = observation().setRowFilter("id > 0");
        var input = IcebergInputReader.decode(request, message.build(), deadline);
        assertEquals(FILE, input.metadata());
        assertEquals(Optional.of("id > 0"), input.rowFilter());
        assertEquals(2, input.columns().size());
        assertTrue(input.membershipSha256().isEmpty());
        var nativeInput = IcebergInputReader.decode(request, message.setMembershipSha256(DIGEST).build(), deadline);
        assertEquals(Optional.of("ab".repeat(32)), nativeInput.membershipSha256());
    }

    @Test
    void rejectsChangedCutOrPointer() {
        reject(v -> v.clearApplied());
        reject(v -> v.getSelectionBuilder().setPrincipal("bob"));
        reject(v -> v.setObservationExpiresAt(MetaWireCodec.encodeInstant(now)));
        reject(v -> v.setTableUuid(ByteString.copyFrom(new byte[16])));
        reject(v -> v.getSnapshotBuilder().setSnapshotId(22));
        reject(v -> v.setMetadataLocation("s3://bucket/orders/other.json"));
        reject(v -> v.clearPreviousMetadataLocation());
        reject(v -> v.clearProvenance());
        reject(v -> v.setSignedMetadataSha256(ByteString.copyFrom(new byte[32])));
        reject(v -> v.setMembershipSha256(ByteString.EMPTY));
    }

    @Test
    void rejectsAmbiguousColumnPolicies() {
        reject(v -> v.clearColumns());
        reject(v -> v.getColumnsBuilder(0).clearReadable());
        reject(v -> v.getColumnsBuilder(1).setName("ID"));
        reject(v -> v.getColumnsBuilder(1).setFieldId(1));
        reject(v -> v.getColumnsBuilder(1).setMask("0"));
        reject(v -> v.setRowFilter(""));
    }

    private void reject(Consumer<IcebergInputObservation.Builder> change) {
        var value = observation();
        change.accept(value);
        assertEquals(Status.Code.DATA_LOSS, assertThrows(StatusRuntimeException.class,
                () -> IcebergInputReader.decode(request, value.build(), deadline)).getStatus().getCode());
    }
}
