package org.pangrova.coordinator.feature;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.access.StageObjectRetention;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.protocol.generation.PublishedGenerationBindingChecksum;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.ArtifactObjectScope;
import org.pangrova.protocol.v2.Checksum;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeGeneratedWitnessPublicationTest {
    private static final Instant HORIZON = Instant.parse("2027-01-01T00:00:00Z");
    private static final UUID STAGE = UUID.fromString("db33330d-3bbb-42d9-a589-59750deb31c1");
    private static final UUID PROFILE = UUID.fromString("f8b46f1e-d49f-4aa5-8832-72fa83f12604");

    @Test
    void exactSelectedStageBytesAndOriginalNativeRowsMustMatchAtPublicationBoundary() {
        byte[] first = bytes("prefix:alpha:suffix");
        byte[] second = bytes("prefix:beta:suffix");
        var root = new DatasetExternalMediaManifest("b".repeat(64), HORIZON,
                List.of(member("first", first, 7, 5), member("second", second, 7, 4)));
        var stage = DatasetMediaSliceDigests.verify(root, (member, window) -> {
            byte[] whole = Map.of("first", first, "second", second).get(member.memberId());
            int start = Math.toIntExact(window.offset());
            byte[] selected = Arrays.copyOfRange(whole, start, start + window.length());
            return new StageObjectRetention.JoinedWindow(new StageObjectRetention.Challenge(member.object(),
                    member.objectSha256(), HORIZON.toEpochMilli()), window, selected, Sha256Digests.sha256Hex(selected));
        });
        var detail = GeneratedInputWitnessReadContract.detail("original", artifact());
        var alpha = new TrainingDatasetStatementService.NativeWitnessRow("physical-1", 0, 30,
                Sha256Digests.sha256Hex(bytes("alpha")));
        var beta = new TrainingDatasetStatementService.NativeWitnessRow("physical-2", 0, 40,
                Sha256Digests.sha256Hex(bytes("beta")));
        var bound = TrainingDatasetStatementService.verifyNativeWitnessRows(root, stage, detail, List.of(alpha, beta));
        assertThat(bound.rows()).hasSize(2);
        assertThat(bound.stageRootSha256()).isEqualTo(root.sha256());
        assertThat(bound.sha256()).isEqualTo(TrainingDatasetStatementService.verifyNativeWitnessRows(
                root, stage, detail, List.of(beta, alpha)).sha256());
        assertThatThrownBy(() -> TrainingDatasetStatementService.verifyNativeWitnessRows(
                root, stage, detail, List.of(alpha))).hasMessageContaining("original extent");
        var wrong = new TrainingDatasetStatementService.NativeWitnessRow("foreign-physical", 0, 40, beta.inputSha256());
        assertThatThrownBy(() -> TrainingDatasetStatementService.verifyNativeWitnessRows(
                root, stage, detail, List.of(alpha, wrong))).hasMessageContaining("foreign original source");
        var outer = new TrainingDatasetStatementService.NativeWitnessRow("physical-2", 0, 40,
                Sha256Digests.sha256Hex(second));
        assertThatThrownBy(() -> TrainingDatasetStatementService.verifyNativeWitnessRows(
                root, stage, detail, List.of(alpha, outer))).isInstanceOf(IllegalArgumentException.class);
        var repeated = new TrainingDatasetStatementService.NativeWitnessRow("physical-2", 0, 40, alpha.inputSha256());
        assertThatThrownBy(() -> TrainingDatasetStatementService.verifyNativeWitnessRows(
                root, stage, detail, List.of(alpha, repeated))).isInstanceOf(IllegalArgumentException.class);
    }

    private static DatasetExternalMediaManifest.Member member(String id, byte[] bytes, long offset, long length) {
        return new DatasetExternalMediaManifest.Member(id, STAGE, HORIZON.minusSeconds(60), PROFILE, 1, id,
                new ExactObjectRevision(StorageType.S3, "a".repeat(64), "stage/" + id, "v1", bytes.length),
                Sha256Digests.sha256Hex(bytes), offset, length, HORIZON);
    }

    private static ArtifactBinding artifact() {
        return PublishedGenerationBindingChecksum.sign(ArtifactBinding.newBuilder()
                .setArtifactId("artifact").setArtifactType("GENERATED_COLUMN_VALUES").setGeneration("11".repeat(32))
                .setSourceId("table").setSourceSnapshot("42").setReadEpoch("00".repeat(32)).setManifestChecksum(digest())
                .addProperties(org.pangrova.protocol.v2.NamedValue.newBuilder().setName("vector_dimension")
                        .setValue(org.pangrova.protocol.v2.TypedValue.newBuilder().setInt64Value(2)))
                .setFormat(BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(BuiltInCapabilityCatalog.physicalRowLocatorContract())
                .addSplitObjects(object("physical-1", "GENERATED_VALUES", 0))
                .addSplitObjects(object("physical-1", "ROW_LOCATORS", 1))
                .addSplitObjects(object("physical-2", "GENERATED_VALUES", 0))
                .addSplitObjects(object("physical-2", "ROW_LOCATORS", 1)).build());
    }

    private static ArtifactObject object(String source, String role, int ordinal) {
        return ArtifactObject.newBuilder().setObjectId(source + "-" + role).setObjectRole(role).setOrdinal(ordinal)
                .setSourceObjectId(source).setOpaqueUri("/tmp/original/" + source + "-" + role).setRowCount(1)
                .setSizeBytes(100).setScope(ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT)
                .setChecksum(digest()).build();
    }

    private static Checksum digest() {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(new byte[32])).build();
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
