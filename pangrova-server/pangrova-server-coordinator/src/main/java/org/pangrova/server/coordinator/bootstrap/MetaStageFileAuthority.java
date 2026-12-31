package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.catalog.OriginalRetainedFile;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;

/**
 * Meta Stage FILE publication ownership is not yet exposed by a Meta typed API. The original
 * implementation resolved {@code stage_published_exact_file_references}; Meta keeps Stage
 * exact-copy receipts in MetaStageImportIntents/MetaExactStagePreparation instead. Do not
 * substitute a second store or fabricate a locator: fail closed until the Meta owner exposes
 * the exact published FILE root by publication ID.
 */
final class MetaStageFileAuthority implements StageFileSnapshotAuthority {
    @Override
    public OriginalRetainedFile pinRetainedStageFile(Publication publication) {
        throw unavailable();
    }

    @Override
    public ExactObjectRevision pinRetainedStageFile(Selection selection) {
        throw unavailable();
    }

    @Override
    public ExactObjectRevision requireRetainedStageFile(Selection selection) {
        throw unavailable();
    }

    private static UnsupportedOperationException unavailable() {
        return new UnsupportedOperationException(
                "Meta Stage FILE publication requires the original Meta published-FILE root owner");
    }
}
