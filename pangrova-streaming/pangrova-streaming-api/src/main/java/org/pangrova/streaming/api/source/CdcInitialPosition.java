package org.pangrova.streaming.api.source;

import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.common.api.annotation.Experimental;

import java.util.Objects;

/** One positive source observation for the first durable next offset of a partition. */
@Experimental
public record CdcInitialPosition(CdcInitialPositionOrigin origin, long beginOffset, long endOffset, long nextOffset) {

    public CdcInitialPosition {
        Objects.requireNonNull(origin, "origin");
        if (beginOffset < 0 || endOffset < beginOffset || nextOffset < beginOffset || nextOffset > endOffset
                || (origin == CdcInitialPositionOrigin.EARLIEST && nextOffset != beginOffset)
                || (origin == CdcInitialPositionOrigin.LATEST && nextOffset != endOffset)) {
            throw new IllegalArgumentException("Invalid CDC initial source position");
        }
    }

}
