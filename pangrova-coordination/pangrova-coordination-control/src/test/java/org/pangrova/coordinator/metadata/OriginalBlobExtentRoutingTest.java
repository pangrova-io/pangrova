package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OriginalBlobExtentRoutingTest {
    private static final String INTENT = Sha256Digests.sha256Hex("direct create");
    private static final String SCOPE = Sha256Digests.sha256Hex("provider scope");
    private static final ByteString SCHEMA = digest("schema");
    private static final CatalogExecutionBinding CATALOG = CatalogExecutionBinding.newBuilder()
            .setCatalogName("lake").setConnectorProvider("lance").setCatalogIncarnationId("incarnation")
            .setCatalogRevision(3).setConfigurationFingerprint(checksum(digest("configuration"))).build();

    @Test
    void newEagerRequiresExactRoleAndOnlyExistingLegacyEnrollmentCanRecover() {
        assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(0, false, true, false))
                .isInstanceOf(IllegalStateException.class);
        assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(0, false, true, true)).isTrue();
        assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(1, false, true, false)).isFalse();
        assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(1, false, true, true)).isFalse();
        assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(2, false, true, true)).isTrue();
        assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(2, false, true, false))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void newUnsupportedInputCannotSelectLegacyAndExistingLegacySpecialInputCanRecover() {
        for (boolean qualified : new boolean[]{false, true}) {
            assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(0, false, false, qualified))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(1, false, false, qualified)).isFalse();
        }
        assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(2, false, false, true))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void explicitTypedBaseRequiresEagerAndQualifiedAndNeverDowngrades() {
        for (int enrollment : new int[]{0, 2}) {
            assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(enrollment, true, true, true)).isTrue();
            assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(enrollment, true, true, false))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(enrollment, true, false, true))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(enrollment, true, false, false))
                    .isInstanceOf(IllegalStateException.class);
        }
        assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(1, true, true, true))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(3, false, true, true))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void signedVersionZeroReservationUsesExactFirstAcceptedRoleAndNeverDowngradesEnrolledCreate() {
        for (var provider : List.of(StorageType.S3, StorageType.OSS)) {
            var reservation = reservation(provider);
            var creation = org.pangrova.protocol.catalog.LanceBlobExtentProfile.genesis(reservation, CATALOG);
            var signed = new LanceBlobExtentQualification(
                    "a".repeat(64), "b".repeat(64), LanceBlobExtentQualification.cohort(creation));
            assertThat(signed.matches(accepted(reservation))).isTrue();
            var definition = new org.pangrova.connector.api.metadata.OriginalBlobCreateScope(
                    reservation.base(), new SourceCatalogDeployment("lake", "incarnation", 3),
                    reservation.exactRevisionScopeSha256());
            assertThat(signed.matches(definition)).isTrue();
            assertThat(LanceBlobExtentQualification.cohort(definition)).isEqualTo(signed.cohort());
            assertThat(WorkerNativeDatasetControl.qualifiedOriginalBlobExtent(
                    reservation, CATALOG, Optional.of(signed))).contains(signed);
            assertThat(WorkerNativeDatasetControl.qualifiedOriginalBlobExtent(
                    reservation, CATALOG, Optional.empty())).isEmpty();
            var other = new LanceBlobExtentQualification("a".repeat(64), "b".repeat(64),
                    "LANCE:" + provider.name() + ":BLOB_EXTENT_ABI49_V1:" + "c".repeat(64));
            assertThat(WorkerNativeDatasetControl.qualifiedOriginalBlobExtent(
                    reservation, CATALOG, Optional.of(other))).isEmpty();
            assertThatThrownBy(() -> WorkerNativeDatasetControl.selectOriginalBlobExtent(
                    2, false, true, false)).isInstanceOf(IllegalStateException.class);
            assertThat(WorkerNativeDatasetControl.selectOriginalBlobExtent(0, false, true, true)).isTrue();
        }
    }

    private static SourcePublicationReservation reservation(StorageType provider) {
        String uri = provider.name().toLowerCase(java.util.Locale.ROOT) + "://bucket/db/t";
        var base = new SourceTableState(new SourceTableKey("tenant", new SchemaTableName("db", "media")),
                "table", uri, 9, 1, 0, 0, SCHEMA.toByteArray(), new byte[]{1});
        return new SourcePublicationReservation(base, "execution", INTENT, "_pangrova/prepared/" + INTENT + ".manifest",
                Optional.empty(), SCOPE, SourcePublicationReservation.WINNER_CHECKSUM_V3);
    }

    private static AcceptedSourceSnapshot accepted(SourcePublicationReservation reservation) {
        return new AcceptedSourceSnapshot(new SourceCatalogDeployment("lake", "incarnation", 3),
                "tenant", "table", 9, reservation.base().datasetUri(), 1, reservation.manifestRelativePath(),
                digest("manifest").toByteArray(), SCHEMA.toByteArray(), 64, "V2", INTENT, 3, SCOPE);
    }

    private static ByteString digest(String value) {
        return ByteString.fromHex(Sha256Digests.sha256Hex(value));
    }

    private static Checksum checksum(ByteString value) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256).setDigest(value).build();
    }
    @Test
    void originalFileOnlyExtendsAlreadyTypedS3AppendAndNoOtherInputKind() {
        var typed = org.pangrova.protocol.v2.LanceWriteBinding.newBuilder()
                .setOperation(org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setDatasetUri("s3://bucket/db/t").setExpectedReadVersion(1)
                .setBaseSnapshot(org.pangrova.protocol.v2.AcceptedSourceSnapshotRef.newBuilder()
                        .setClosureProfileValue(2).setVersion(1))
                .setOriginalInputAllocation(org.pangrova.protocol.v2.OriginalArrowInputAllocation.newBuilder()
                        .setRetainedFile(org.pangrova.protocol.v2.OriginalArrowRetainedFileInput.getDefaultInstance()))
                .build();
        assertThat(WorkerNativeDatasetControl.supportsOriginalExtentInput(typed)).isTrue();
        assertThat(WorkerNativeDatasetControl.supportsOriginalExtentInput(
                typed.toBuilder().setBaseSnapshot(typed.getBaseSnapshot().toBuilder().setClosureProfileValue(0))
                        .build())).isFalse();
        assertThat(WorkerNativeDatasetControl.supportsOriginalExtentInput(
                typed.toBuilder().setDatasetUri("oss://bucket/db/t").build())).isFalse();
        assertThat(WorkerNativeDatasetControl.supportsOriginalExtentInput(
                typed.toBuilder().clearBaseSnapshot().setExpectedReadVersion(0)
                        .setOperation(org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE)
                        .build())).isFalse();
        assertThat(WorkerNativeDatasetControl.supportsOriginalExtentInput(typed.toBuilder()
                .setOriginalInputAllocation(typed.getOriginalInputAllocation().toBuilder().setRetainedMedia(
                        org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput.getDefaultInstance())).build()))
                .isFalse();
    }
    @Test
    void retainedMediaOnlyUsesCurrentP2AppendAndCannotMixWithFileOrCreate() {
        var typed = org.pangrova.protocol.v2.LanceWriteBinding.newBuilder()
                .setOperation(org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND)
                .setDatasetUri("s3://bucket/db/t").setExpectedReadVersion(1)
                .setBaseSnapshot(org.pangrova.protocol.v2.AcceptedSourceSnapshotRef.newBuilder()
                        .setClosureProfileValue(2).setVersion(1))
                .setOriginalInputAllocation(org.pangrova.protocol.v2.OriginalArrowInputAllocation.newBuilder()
                        .setRetainedMedia(org.pangrova.protocol.v2.OriginalArrowRetainedMediaInput.getDefaultInstance()))
                .build();
        assertThat(WorkerNativeDatasetControl.supportsOriginalExtentInput(typed)).isTrue();
        assertThat(WorkerNativeDatasetControl.supportsOriginalExtentInput(
                typed.toBuilder().setBaseSnapshot(typed.getBaseSnapshot().toBuilder().setClosureProfileValue(0))
                        .build())).isFalse();
        assertThat(WorkerNativeDatasetControl.supportsOriginalExtentInput(
                typed.toBuilder().clearBaseSnapshot().setExpectedReadVersion(0)
                        .setOperation(org.pangrova.protocol.v2.LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE)
                        .build())).isFalse();
        assertThat(WorkerNativeDatasetControl.supportsOriginalExtentInput(typed.toBuilder()
                .setOriginalInputAllocation(typed.getOriginalInputAllocation().toBuilder().setRetainedFile(
                        org.pangrova.protocol.v2.OriginalArrowRetainedFileInput.getDefaultInstance())).build()))
                .isFalse();
    }
}
