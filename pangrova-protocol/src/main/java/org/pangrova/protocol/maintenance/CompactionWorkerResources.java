package org.pangrova.protocol.maintenance;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.v2.TaskRequest;

/**
 * Trusted Worker resource SPI for one exact distributed compaction request.
 * Implementations own format-native physical execution, exact catalog/storage authority
 * and the admitted resource lease; no provider SDK type crosses this boundary.
 */
@Internal
public interface CompactionWorkerResources {
    /** Positive request-level qualification. Ordinary catalog presence or a kind name is insufficient. */
    boolean supports(TaskRequest request, CompactionStageCodec.Work work);

    /** Opens the exact still-owned stage; this must recheck actual authority before physical work. */
    Lease open(TaskRequest request, CompactionStageCodec.Work work);

    /** Scoped stage-only connector resources. No publication, source deletion or drain claim. */
    interface Lease extends AutoCloseable {
        void requireActive();

        CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive);

        /** Actual joined close; failure preserves the original lease for retry. */
        @Override
        void close();
    }
}
