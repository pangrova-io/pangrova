package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.Objects;
import java.util.UUID;

/** A locator, never authority. Reopen the canonical issuance belonging to the authenticated Worker. */
@Internal
public record CompactionStageLocator(UUID tableId, UUID run, long epoch, long page, long group, UUID attempt,
        String requestSha256) {
    private static final UUID NIL = new UUID(0, 0);

    public CompactionStageLocator {
        Objects.requireNonNull(tableId);
        Objects.requireNonNull(run);
        Objects.requireNonNull(attempt);
        if (NIL.equals(tableId) || NIL.equals(run) || NIL.equals(attempt) || epoch <= 0
                || page < 0 || group < page || !Sha256Digests.isSha256Hex(requestSha256)) {
            throw new IllegalArgumentException("Invalid original compaction locator");
        }
    }

    /** Derive the durable coordinates and request digest from the original admitted command. */
    public static CompactionStageLocator of(TaskRequest request) {
        var work = CompactionStageCodec.decodeTask(request);
        return issued(work.attempt(), work.pageOrdinal(), request.toByteArray());
    }

    static CompactionStageLocator issued(CompactionStage.Attempt attempt, long page, byte[] canonical) {
        var run = attempt.plan().run();
        return new CompactionStageLocator(run.tableId(), run.runId(), run.epoch(), page,
                attempt.group().ordinal(), attempt.attemptId(), Sha256Digests.sha256Hex(canonical));
    }
}
