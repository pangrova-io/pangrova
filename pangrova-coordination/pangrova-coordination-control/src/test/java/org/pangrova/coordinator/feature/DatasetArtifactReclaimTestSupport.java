package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaim;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaimCompletion;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;

/** Cross-module test-only access to the actual scoped reclaimer, not a provider substitute. */
public final class DatasetArtifactReclaimTestSupport {
    private DatasetArtifactReclaimTestSupport() {}

    public static ArtifactReclaimCompletion reclaim(ArtifactStorageAuthority authority, String jobId,
            ObjectLocation location, ArtifactReclaim receipt, ObjectStoreAccessor accessor, Runnable owner) {
        return TrainingDatasetArtifactReclaimer.reclaimOriginal(authority, jobId, location, receipt, accessor, owner);
    }
}
