package org.pangrova.coordinator.feature;

import java.util.Optional;

/** Shared opaque metadata cursor, independent of the locator domain and Native read dispatch. */
interface DatasetPhysicalManifestCursor {
    String sha256();

    Optional<DatasetPhysicalSplitPlan.Checkpoint> begin();

    Optional<DatasetPhysicalSplitPlan.Checkpoint> resume(DatasetPhysicalSplitPlan.Checkpoint from);

    DatasetPhysicalSplitPlan.MetadataPage metadataPage(
            Optional<DatasetPhysicalSplitPlan.MetadataCursor> after, int limit);
}
