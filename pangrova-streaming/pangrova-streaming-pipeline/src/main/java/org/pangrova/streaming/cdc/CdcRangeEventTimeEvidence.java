package org.pangrova.streaming.cdc;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.common.api.annotation.Experimental;

/** Actual observed data times for one completely staged admitted source range; not a watermark or commit receipt. */
@Experimental
public record CdcRangeEventTimeEvidence(CdcTaskRange range, long consumedRecords, long controlRecords,
        long decodedEnvelopes, long missingEventTimes, Optional<Instant> earliest, Optional<Instant> latest) {

    public CdcRangeEventTimeEvidence {
        Objects.requireNonNull(range, "range");
        Objects.requireNonNull(earliest, "earliest");
        Objects.requireNonNull(latest, "latest");
        if (consumedRecords < 0 || consumedRecords > range.endOffset() - range.startOffset()
                || controlRecords < 0 || controlRecords > consumedRecords
                || decodedEnvelopes < consumedRecords - controlRecords
                || missingEventTimes < 0 || missingEventTimes > decodedEnvelopes
                || (decodedEnvelopes > missingEventTimes) != earliest.isPresent()
                || earliest.isPresent() != latest.isPresent()
                || earliest.filter(time -> time.isAfter(latest.orElseThrow())).isPresent()) {
            throw new IllegalArgumentException("Invalid CDC range event-time evidence");
        }
    }
}
