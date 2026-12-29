package org.pangrova.streaming.api.checkpoint;

import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.streaming.api.source.CdcInitialPosition;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Logical CDC source checkpoint at one stream revision: partition keys identify observations
 * within the retained physical source. Initial positions are immutable; next offsets may advance.
 * The surrounding stream definition supplies the stream identity and revision.
 */
public record CdcSourceCheckpoint(Optional<CdcSourceIncarnation> source,
        Map<TopicPartitionOffset, CdcInitialPosition> initialPositions,
        Map<TopicPartitionOffset, Long> nextOffsets) {

    public CdcSourceCheckpoint {
        Objects.requireNonNull(source, "source");
        initialPositions = Map.copyOf(initialPositions);
        nextOffsets = Map.copyOf(nextOffsets);
        if ((source.isEmpty() && !initialPositions.isEmpty())
                || !initialPositions.keySet().equals(nextOffsets.keySet())) {
            throw new IllegalStateException(
                    "CDC checkpoint requires its original source and complete partition vector");
        }
        for (var entry : initialPositions.entrySet()) {
            if (nextOffsets.get(entry.getKey()) < entry.getValue().nextOffset()) {
                throw new IllegalStateException("Invalid CDC committed checkpoint");
            }
        }
    }
}
