package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.DatasetExternalMediaManifest;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.access.StageObjectRetention;
import org.pangrova.protocol.generation.GeneratedInputWitnessArtifacts;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetMediaSliceDigestsTest {
    private static final Instant HORIZON = Instant.parse("2027-01-01T00:00:00Z");
    private static final UUID STAGE = UUID.fromString("db33330d-3bbb-42d9-a589-59750deb31c1");
    private static final UUID PROFILE = UUID.fromString("f8b46f1e-d49f-4aa5-8832-72fa83f12604");

    @Test
    void rejectsCopiedActualSlicesInDifferentOuterObjectsAndAllowsIndependentBytes() {
        byte[] first = bytes("PREFIX:copied-frame:TAIL-A");
        byte[] second = bytes("ALT:copied-frame:TAIL-B");
        byte[] independent = bytes("ALT:other--frame:TAIL-B");
        int width = "copied-frame".length();
        var member = member("first", first, 7, width);
        var duplicate = member("second", second, 4, width);
        var original = root(member, duplicate);
        var observed = DatasetMediaSliceDigests.verify(original,
                (item, window) -> observed(item, window, Map.of("first", first, "second", second)));
        assertThatThrownBy(() -> observed.requireDistinct(original)).hasMessageContaining("DUPLICATE_SLICE_CONTENT");
        var different = root(member, member("second", independent, 4, width));
        var passing = DatasetMediaSliceDigests.verify(different,
                (item, window) -> observed(item, window, Map.of("first", first, "second", independent)));
        passing.requireDistinct(different);
        assertThat(passing.sha256(different)).isNotEqualTo(observed.sha256(original));
        assertThatThrownBy(() -> passing.requireDistinct(original)).hasMessageContaining("original retained media root");
    }

    @Test
    void hashesEveryWindowInOrderAndReusesWholeObjectDigestWithoutReadingIt() {
        byte[] first = new byte[StageObjectRetention.Window.MAX_BYTES * 2 + 5];
        for (int index = 0; index < first.length; index++) first[index] = (byte) (index % 251);
        byte[] whole = Arrays.copyOfRange(first, 2, first.length - 1);
        var partial = member("partial", first, 2, first.length - 3);
        var full = member("whole", whole, 0, whole.length);
        var root = root(partial, full);
        var windows = new java.util.ArrayList<StageObjectRetention.Window>();
        var digests = DatasetMediaSliceDigests.verify(root, (item, window) -> {
            assertThat(item.memberId()).isEqualTo("partial");
            windows.add(window);
            return observed(item, window, Map.of("partial", first));
        });
        assertThat(windows).containsExactly(new StageObjectRetention.Window(2, 65536),
                new StageObjectRetention.Window(65538, 65536), new StageObjectRetention.Window(131074, 2));
        assertThatThrownBy(() -> digests.requireDistinct(root)).hasMessageContaining("DUPLICATE_SLICE_CONTENT");
    }

    @Test
    void refusesWrongVersionOffsetAndTruncationBeforeAdmittingEvidence() {
        byte[] first = bytes("prefix:actual-bytes");
        var item = member("first", first, 7, 4);
        var root = root(item);
        assertThatThrownBy(() -> DatasetMediaSliceDigests.verify(root, (member, window) -> {
            var wrong = new ExactObjectRevision(StorageType.S3, "a".repeat(64), "stage/first", "v2", first.length);
            return result(new StageObjectRetention.Challenge(wrong, member.objectSha256(), HORIZON.toEpochMilli()),
                    window, Arrays.copyOfRange(first, 7, 11));
        })).hasMessageContaining("admitted Stage media window");
        assertThatThrownBy(() -> DatasetMediaSliceDigests.verify(root, (member, window) ->
                result(challenge(member), new StageObjectRetention.Window(8, 4), Arrays.copyOfRange(first, 8, 12))))
                .hasMessageContaining("admitted Stage media window");
        assertThatThrownBy(() -> DatasetMediaSliceDigests.verify(root, (member, window) ->
                result(challenge(member), window, Arrays.copyOfRange(first, 7, 10))))
                .hasMessageContaining("window bytes");
    }

    @Test
    void preflightsTotalPartialByteBudgetBeforeAnyWorkerRead() {
        long size = DatasetExternalMediaManifest.MAX_TOTAL_PROOF_BYTES + 2;
        var item = new DatasetExternalMediaManifest.Member("large", STAGE, HORIZON.minusSeconds(60), PROFILE, 1,
                "large", new ExactObjectRevision(StorageType.S3, "a".repeat(64), "stage/large", "v1", size),
                "f".repeat(64), 1, size - 1, HORIZON);
        var calls = new AtomicInteger();
        assertThatThrownBy(() -> DatasetMediaSliceDigests.verify(root(item), (member, window) -> {
            calls.incrementAndGet();
            throw new AssertionError("Unbudgeted request");
        })).hasMessageContaining("proof budget");
        assertThat(calls).hasValue(0);
    }

    @Test
    void bindsDistinctStageSlicesToExactImmutableNativeObjectPairsAndPhysicalRows() {
        byte[] first = bytes("prefix:alpha:suffix");
        byte[] second = bytes("prefix:beta:suffix");
        var root = root(member("first", first, 7, 5), member("second", second, 7, 4));
        var stage = DatasetMediaSliceDigests.verify(root, (member, window) ->
                observed(member, window, Map.of("first", first, "second", second)));
        var alpha = Sha256Digests.sha256Hex(bytes("alpha"));
        var beta = Sha256Digests.sha256Hex(bytes("beta"));
        var one = source("source-a", 7, alpha);
        var two = source("source-b", 13, beta);
        var binding = nativeBinding(one, two);
        var prepared = GeneratedInputWitnessArtifacts.prepare(binding);
        assertThat(prepared.rows()).isEqualTo(2);
        assertThat(prepared.bytes()).isEqualTo(400);
        assertThatThrownBy(() -> GeneratedInputWitnessArtifacts.prepare(binding.toBuilder()
                .clearBindingChecksum().build())).hasMessageContaining("binding checksum");
        assertThatThrownBy(() -> GeneratedInputWitnessArtifacts.prepare(binding.toBuilder()
                .setSplitObjects(0, one.values().toBuilder().setSizeBytes(101)).build()))
                .hasMessageContaining("binding checksum mismatch");
        var borrowed = org.pangrova.protocol.generation.PublishedGenerationBindingChecksum.sign(binding.toBuilder()
                .setOriginalIndexStorage(org.pangrova.protocol.v2.ArtifactStorageAuthority.getDefaultInstance()).build());
        assertThatThrownBy(() -> GeneratedInputWitnessArtifacts.prepare(borrowed)).hasMessageContaining("borrow");
        var oversized = org.pangrova.protocol.generation.PublishedGenerationBindingChecksum.sign(binding.toBuilder()
                .setSplitObjects(0, one.values().toBuilder()
                        .setSizeBytes(GeneratedInputWitnessArtifacts.MAX_READ_BYTES))
                .build());
        assertThatThrownBy(() -> GeneratedInputWitnessArtifacts.prepare(oversized)).hasMessageContaining("read budget");
        var forward = DatasetNativeInputRoster.verify(root, stage, binding, List.of(one, two));
        var reverse = DatasetNativeInputRoster.verify(root, stage, binding, List.of(two, one));
        assertThat(forward).isEqualTo(reverse);
        assertThat(forward.stageRootSha256()).isEqualTo(root.sha256());
        assertThat(forward.sha256()).matches("[0-9a-f]{64}");
        assertThat(forward.rows()).containsExactly(
                new DatasetNativeInputRoster.BoundRow("first", "source-a", 0, 7, alpha),
                new DatasetNativeInputRoster.BoundRow("second", "source-b", 0, 13, beta));

        assertThatThrownBy(() -> DatasetNativeInputRoster.verify(root, stage, binding, List.of(one)))
                .hasMessageContaining("incomplete");
        var wrongRows = new DatasetNativeInputRoster.ObservedSource(two.values(), two.locators(),
                List.of(new DatasetNativeInputRoster.ObservedRow(0, 13, alpha, true)));
        assertThatThrownBy(() -> DatasetNativeInputRoster.verify(root, stage, binding, List.of(one, wrongRows)))
                .hasMessageContaining("unmatched Stage bytes");
        var wrongObject = new DatasetNativeInputRoster.ObservedSource(two.values().toBuilder()
                .setObjectId("different-object").build(), two.locators(), two.rows());
        assertThatThrownBy(() -> DatasetNativeInputRoster.verify(root, stage, binding, List.of(one, wrongObject)))
                .hasMessageContaining("original immutable artifact pair");
        var wrongOrdinal = new DatasetNativeInputRoster.ObservedSource(two.values(), two.locators(),
                List.of(new DatasetNativeInputRoster.ObservedRow(1, 13, beta, true)));
        assertThatThrownBy(() -> DatasetNativeInputRoster.verify(root, stage, binding, List.of(one, wrongOrdinal)))
                .hasMessageContaining("wrong ordinal");
        var old = binding.toBuilder().setFormat(
                org.pangrova.protocol.capability.BuiltInCapabilityCatalog.historicalGeneratedValuesArtifactFormat()).build();
        assertThatThrownBy(() -> DatasetNativeInputRoster.verify(root, stage, old, List.of(one, two)))
                .hasMessageContaining("exact v3 original");
        var remote = new DatasetNativeInputRoster.ObservedSource(one.values().toBuilder()
                .setOpaqueUri("s3://warehouse/values").build(), one.locators().toBuilder()
                .setOpaqueUri("s3://warehouse/locators").build(), one.rows());
        assertThatThrownBy(() -> DatasetNativeInputRoster.verify(root, stage, nativeBinding(remote, two),
                List.of(remote, two))).hasMessageContaining("original qualified provider version");

    }

    @Test
    void refusesAmbiguousIdenticalStageContentAndDuplicatePhysicalPositions() {
        byte[] first = bytes("prefix:alpha:suffix");
        byte[] second = bytes("prefix:alpha:suffix");
        var root = root(member("first", first, 7, 5), member("second", second, 7, 5));
        var stage = DatasetMediaSliceDigests.verify(root, (member, window) ->
                observed(member, window, Map.of("first", first, "second", second)));
        var alpha = Sha256Digests.sha256Hex(bytes("alpha"));
        var one = source("source-a", 7, alpha);
        var two = source("source-b", 13, alpha);
        assertThatThrownBy(() -> DatasetNativeInputRoster.verify(root, stage, nativeBinding(one, two),
                List.of(one, two))).hasMessageContaining("DUPLICATE_SLICE_CONTENT");

        byte[] beta = bytes("prefix:beta:suffix");
        var distinct = root(member("first", first, 7, 5), member("second", beta, 7, 4));
        var actual = DatasetMediaSliceDigests.verify(distinct, (member, window) ->
                observed(member, window, Map.of("first", first, "second", beta)));
        var duplicated = new DatasetNativeInputRoster.ObservedSource(
                one.values().toBuilder().setRowCount(2).build(), one.locators().toBuilder().setRowCount(2).build(),
                List.of(new DatasetNativeInputRoster.ObservedRow(0, 7, alpha, true),
                        new DatasetNativeInputRoster.ObservedRow(1, 7, Sha256Digests.sha256Hex(bytes("beta")), true)));
        assertThatThrownBy(() -> DatasetNativeInputRoster.verify(distinct, actual, nativeBinding(duplicated),
                List.of(duplicated))).hasMessageContaining("duplicate locator");
        assertThatThrownBy(() -> DatasetNativeInputRoster.verify(distinct, stage, nativeBinding(one, two),
                List.of(one, two))).hasMessageContaining("original retained media root");
        assertThatThrownBy(() -> new DatasetNativeInputRoster.ObservedRow(0, 7, alpha, false))
                .hasMessageContaining("present");
    }

    private static DatasetNativeInputRoster.ObservedSource source(String id, long position, String digest) {
        return new DatasetNativeInputRoster.ObservedSource(nativeObject(id, "GENERATED_VALUES", 0),
                nativeObject(id, "ROW_LOCATORS", 1),
                List.of(new DatasetNativeInputRoster.ObservedRow(0, position, digest, true)));
    }

    private static org.pangrova.protocol.v2.ArtifactObject nativeObject(String source, String role, int ordinal) {
        return org.pangrova.protocol.v2.ArtifactObject.newBuilder()
                .setObjectId(source + "-" + role).setSourceObjectId(source).setObjectRole(role).setOrdinal(ordinal)
                .setOpaqueUri("/tmp/pangrova-fixture/" + source + "-" + role)
                .setRowCount(1).setSizeBytes(100)
                .setScope(org.pangrova.protocol.v2.ArtifactObjectScope.ARTIFACT_OBJECT_SCOPE_SOURCE_OBJECT)
                .setChecksum(nativeChecksum()).build();
    }

    private static org.pangrova.protocol.v2.ArtifactBinding nativeBinding(
            DatasetNativeInputRoster.ObservedSource... sources) {
        var binding = org.pangrova.protocol.v2.ArtifactBinding.newBuilder()
                .setArtifactId("artifact").setGeneration("11".repeat(32)).setSourceId("table").setSourceSnapshot("42")
                .setArtifactType(org.pangrova.generation.api.constants.GenerationOutputTypeIds.GENERATED_COLUMN_VALUES)
                .setReadEpoch("00".repeat(32)).setManifestChecksum(nativeChecksum())
                .setFormat(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.generatedValuesArtifactFormat())
                .setRowLocator(org.pangrova.protocol.capability.BuiltInCapabilityCatalog.physicalRowLocatorContract());
        for (var source : sources) binding.addSplitObjects(source.values()).addSplitObjects(source.locators());
        return org.pangrova.protocol.generation.PublishedGenerationBindingChecksum.sign(binding.build());
    }

    private static org.pangrova.protocol.v2.Checksum nativeChecksum() {
        return org.pangrova.protocol.v2.Checksum.newBuilder()
                .setAlgorithm(org.pangrova.protocol.v2.Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(com.google.protobuf.ByteString.copyFrom(new byte[32])).build();
    }

    private static DatasetExternalMediaManifest.Member member(String id, byte[] bytes, long offset, long length) {
        return new DatasetExternalMediaManifest.Member(id, STAGE, HORIZON.minusSeconds(60), PROFILE, 1, id,
                new ExactObjectRevision(StorageType.S3, "a".repeat(64), "stage/" + id, "v1", bytes.length),
                Sha256Digests.sha256Hex(bytes), offset, length, HORIZON);
    }

    private static DatasetExternalMediaManifest root(DatasetExternalMediaManifest.Member... members) {
        return new DatasetExternalMediaManifest("b".repeat(64), HORIZON, List.of(members));
    }

    private static StageObjectRetention.JoinedWindow observed(DatasetExternalMediaManifest.Member member,
            StageObjectRetention.Window window, Map<String, byte[]> objects) {
        int start = Math.toIntExact(window.offset());
        return result(challenge(member), window,
                Arrays.copyOfRange(objects.get(member.memberId()), start, start + window.length()));
    }

    private static StageObjectRetention.Challenge challenge(DatasetExternalMediaManifest.Member member) {
        return new StageObjectRetention.Challenge(member.object(), member.objectSha256(), HORIZON.toEpochMilli());
    }

    private static StageObjectRetention.JoinedWindow result(StageObjectRetention.Challenge challenge,
            StageObjectRetention.Window window, byte[] bytes) {
        return new StageObjectRetention.JoinedWindow(challenge, window, bytes, Sha256Digests.sha256Hex(bytes));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
