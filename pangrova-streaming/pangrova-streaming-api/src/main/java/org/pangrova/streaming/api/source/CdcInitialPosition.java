package org.pangrova.streaming.api.source;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Objects;

/** One positive source observation for the first durable next offset of a partition. */
@Experimental
public record CdcInitialPosition(Origin origin, long beginOffset, long endOffset, long nextOffset) {

    public CdcInitialPosition {
        Objects.requireNonNull(origin, "origin");
        if (beginOffset < 0 || endOffset < beginOffset || nextOffset < beginOffset || nextOffset > endOffset
                || (origin == Origin.EARLIEST && nextOffset != beginOffset)
                || (origin == Origin.LATEST && nextOffset != endOffset)) {
            throw new IllegalArgumentException("Invalid CDC initial source position");
        }
    }

    /** The source's explicit first-position decision, never a subsequent reset of a checkpoint. */
    public enum Origin {
        EARLIEST, LATEST, GROUP_COMMITTED
    }
}
