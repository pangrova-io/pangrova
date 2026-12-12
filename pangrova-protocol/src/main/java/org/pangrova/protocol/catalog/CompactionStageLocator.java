package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;
import java.util.UUID;

/** A locator, never authority. Reopen the canonical issuance belonging to the authenticated Worker. */
@Internal
public record CompactionStageLocator(UUID run, long page, long group, UUID attempt, String requestSha256) {
    public CompactionStageLocator {
        Objects.requireNonNull(run);
        Objects.requireNonNull(attempt);
        if (page < 0 || group < page || !Sha256Digests.isSha256Hex(requestSha256)) {
            throw new IllegalArgumentException("Invalid original compaction locator");
        }
    }

    /** Derive the durable coordinates and request digest from the original admitted command. */
    public static CompactionStageLocator of(TaskRequest request) {
        var work = CompactionStageCodec.decodeTask(request);
        var attempt = work.attempt();
        return new CompactionStageLocator(attempt.plan().run().runId(), work.pageOrdinal(), attempt.group().ordinal(),
                attempt.attemptId(), Sha256Digests.sha256Hex(request.toByteArray()));
    }
}
