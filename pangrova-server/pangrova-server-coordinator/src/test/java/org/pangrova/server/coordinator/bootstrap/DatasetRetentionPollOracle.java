package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;

final class DatasetRetentionPollOracle {
    private DatasetRetentionPollOracle() { }

    /** Fixture only. The SDK-backed fixture independently supplies an actual provider observation. */
    static TrainingDatasetLifecycleStore.ArtifactReclaimCompletion observed(
            TrainingDatasetLifecycleStore.ArtifactReclaim receipt) {
        var revision = receipt.exactRevision().orElseGet(() -> new org.pangrova.common.file.ExactObjectRevision(
                org.pangrova.common.enums.StorageType.S3, "a".repeat(64),
                java.net.URI.create(receipt.uri()).getRawPath().substring(1),
                receipt.s3VersionId(), receipt.sizeBytes()));
        return new TrainingDatasetLifecycleStore.ArtifactReclaimCompletion(receipt,
                new org.pangrova.common.file.ExactObjectReclaimEvidence(revision, receipt.checksumSha256(),
                        org.pangrova.common.enums.ExactObjectReclaimObservation.ALREADY_ABSENT,
                        org.pangrova.common.enums.ExactObjectAbsenceReason.NO_SUCH_VERSION));
    }
}
