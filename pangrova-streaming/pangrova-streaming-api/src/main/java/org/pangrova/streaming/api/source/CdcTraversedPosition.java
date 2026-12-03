package org.pangrova.streaming.api.source;

import org.pangrova.common.api.annotation.Experimental;

/**
 * Positive provider traversal of one explicitly positioned partition after a successful poll.
 *
 * <p>Every visible record below nextOffset has been returned to the caller; a log end
 * by itself, without this positive read position, is not a completed traversal.</p>
 */
@Experimental
public record CdcTraversedPosition(long fromOffset, long nextOffset, long beginOffset, long endOffset) {

    public CdcTraversedPosition {
        if (beginOffset < 0 || fromOffset < beginOffset || nextOffset < fromOffset || endOffset < nextOffset) {
            throw new IllegalArgumentException("Invalid CDC source traversal position");
        }
    }
}
