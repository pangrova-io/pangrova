package org.pangrova.coordinator.feature;

import org.junit.jupiter.api.Test;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaim;
import org.pangrova.common.enums.ExactObjectAbsenceReason;
import org.pangrova.common.enums.StorageType;
import org.pangrova.filesystem.api.object.ExactObjectReclaimVerifier;
import org.pangrova.filesystem.api.object.enums.ExactDeleteFailure;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;

import java.util.Map;
import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrainingDatasetArtifactReclaimerTest {
    private static final String ROOT = "s3://bucket/warehouse/generation/";
    private static final String OBJECT = ROOT + "part/one.bin";

    @Test
    void historicalReceiptIsReconstructedOnlyUnderTheAuthorizedS3RootAndJob() {
        var authority = ArtifactStorageAuthority.newBuilder().setRootUri(ROOT).setRequireS3Version(true).build();
        var location = location(StorageType.S3, "bucket", "warehouse/generation");
        var receipt = receipt("job", OBJECT);
        var actual = TrainingDatasetArtifactReclaimer.revisionFor(authority, "job", location, receipt);
        assertThat(actual).isEqualTo(location.exactRevision("part/one.bin", "old-version", 7));
        assertThat(actual.provider()).isEqualTo(StorageType.S3);
        assertThatThrownBy(() -> TrainingDatasetArtifactReclaimer.revisionFor(authority, "other", location, receipt))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> TrainingDatasetArtifactReclaimer.revisionFor(authority, "job",
                location(StorageType.OSS, "bucket", "warehouse/generation"), receipt))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> TrainingDatasetArtifactReclaimer.revisionFor(authority, "job",
                location(StorageType.S3, "other", "warehouse/generation"), receipt))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> TrainingDatasetArtifactReclaimer.revisionFor(authority, "job",
                location(StorageType.S3, "bucket", "warehouse/generation/part"), receipt))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> TrainingDatasetArtifactReclaimer.revisionFor(authority, "job", location,
                receipt("job", "s3://bucket/warehouse/generation-other/part.bin")))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> TrainingDatasetArtifactReclaimer.revisionFor(
                authority.toBuilder().setRequireS3Version(false).build(), "job", location, receipt))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void newlyScopedAuthorityRequiresPersistedReceiptRatherThanSynthesizingOne() {
        var location = location(StorageType.S3, "bucket", "warehouse/generation");
        var scope = java.util.HexFormat.of().parseHex(location.revisionScopeSha256());
        var authority = ArtifactStorageAuthority.newBuilder().setRootUri(ROOT).setRequireS3Version(true)
                .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(scope)).build();
        var original = receipt("job", OBJECT);
        var exact = location.exactRevision("part/one.bin", original.s3VersionId(), original.sizeBytes());
        assertThatThrownBy(() -> TrainingDatasetArtifactReclaimer.revisionFor(authority, "job", location, original))
                .hasMessageContaining("Persisted artifact revision");
        var complete = new ArtifactReclaim(original.jobId(), original.pageId(), original.objectId(), original.uri(),
                original.sizeBytes(), original.checksumSha256(), original.s3VersionId(), java.util.Optional.of(exact));
        assertThat(TrainingDatasetArtifactReclaimer.revisionFor(authority, "job", location, complete)).isEqualTo(exact);
        var legacy = authority.toBuilder().clearExactRevisionScopeSha256().build();
        assertThatThrownBy(() -> TrainingDatasetArtifactReclaimer.revisionFor(legacy, "job", location, complete))
                .hasMessageContaining("Historical authority");
    }

    @Test
    void typedOssRetainsTheOriginalVersionWithoutS3Projection() {
        var location = location(StorageType.OSS, "bucket", "warehouse/generation");
        var authority = ArtifactStorageAuthority.newBuilder().setRootUri("oss://bucket/warehouse/generation")
                .setExactRevisionProvider(org.pangrova.protocol.v2.ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                .setExactRevisionScopeSha256(com.google.protobuf.ByteString.copyFrom(
                        java.util.HexFormat.of().parseHex(location.revisionScopeSha256()))).build();
        var exact = location.exactRevision("part/one.bin", "original-oss-version", 7);
        var receipt = new ArtifactReclaim("job", "page", "object",
                "oss://bucket/warehouse/generation/part/one.bin", 7, "a".repeat(64), "",
                java.util.Optional.of(exact));
        assertThat(TrainingDatasetArtifactReclaimer.revisionFor(authority, "job", location, receipt)).isEqualTo(exact);
        var evidence = new org.pangrova.common.file.ExactObjectReclaimEvidence(exact, receipt.checksumSha256(),
                org.pangrova.common.enums.ExactObjectReclaimObservation.AFTER_DELETE_REQUEST,
                org.pangrova.common.enums.ExactObjectAbsenceReason.NO_SUCH_VERSION);
        var completion = new org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaimCompletion(
                receipt, java.util.Optional.of(evidence));
        assertThat(completion.evidence()).contains(evidence);
    }

    @Test
    void cachedProgressNeverReplacesProviderBoundaryOwnerChecks() {
        var active = new AtomicBoolean(true);
        var events = new ArrayList<String>();
        var owner = new TrainingDatasetArtifactReclaimer.ReclaimOwner(() -> {
            events.add("owner");
            if (!active.get()) throw new IllegalStateException("Original retirement lost");
        }, () -> 0L);
        owner.run();
        owner.checkReadProgress(); // Monotonic time has not reached the next digest-progress check.
        assertThat(events).containsExactly("owner");
        events.clear();
        var result = ExactObjectReclaimVerifier.deleteAndConfirmAbsence(owner, () -> events.add("delete"),
                failure -> ExactDeleteFailure.TERMINAL, () -> {
                    events.add("observe");
                    return ExactObjectAbsenceReason.NO_SUCH_VERSION;
                });
        assertThat(result).isEqualTo(ExactObjectAbsenceReason.NO_SUCH_VERSION);
        assertThat(events).containsExactly("owner", "delete", "owner", "observe", "owner");

        events.clear();
        active.set(false);
        owner.checkReadProgress();
        assertThatThrownBy(() -> ExactObjectReclaimVerifier.deleteAndConfirmAbsence(owner,
                () -> events.add("delete"), failure -> ExactDeleteFailure.TERMINAL, () -> {
                    events.add("observe");
                    return ExactObjectAbsenceReason.NO_SUCH_VERSION;
                })).hasMessageContaining("Original retirement lost");
        assertThat(events).containsExactly("owner");
    }

    private static ArtifactReclaim receipt(String job, String uri) {
        return new ArtifactReclaim(job, "page", "object", uri, 7, "a".repeat(64), "old-version");
    }

    private static ObjectLocation location(StorageType type, String bucket, String prefix) {
        return new ObjectLocation(new StorageProfile("retention", type, bucket, prefix, "https://localhost:9000",
                "region", Map.of(), Map.of("path-style-access", "true")), prefix);
    }
}
