package org.pangrova.protocol.maintenance;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.compaction.CompactionStage;

/** Per-stage read envelope from a retained original metadata receipt, never a resource grant. */
@Internal
public record CompactionStageReadBudget(long metadataBytes) {
    public CompactionStageReadBudget {
        if (metadataBytes < 0) throw new IllegalArgumentException("Negative original metadata bytes");
    }

    /** Covers original input, bounded output readback and exactly the retained parent metadata. */
    public boolean coveredBy(CompactionStage.Attempt attempt, long readBytes) {
        long input = attempt.group().inputBytes();
        long output = attempt.plan().budget().maxOutputBytesPerGroup();
        return readBytes >= input && readBytes - input >= output && readBytes - input - output >= metadataBytes;
    }
}
