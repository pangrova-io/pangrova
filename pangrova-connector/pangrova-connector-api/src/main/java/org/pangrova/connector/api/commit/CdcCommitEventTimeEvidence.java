package org.pangrova.connector.api.commit;

import org.pangrova.common.api.annotation.Experimental;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Exact observed source times from the original fully staged CDC ranges, not a committed watermark. */
@Experimental
public record CdcCommitEventTimeEvidence(String sourceFormat, List<RangeEvidence> ranges) {

    public CdcCommitEventTimeEvidence {
        if (sourceFormat == null || sourceFormat.isBlank()) {
            throw new IllegalArgumentException("CDC event-time evidence requires a source format");
        }
        ranges = List.copyOf(Objects.requireNonNull(ranges, "ranges").stream()
                .sorted(Comparator.comparing(RangeEvidence::range, CdcSourceCommitIdentity.rangeOrder())).toList());
        if (ranges.isEmpty() || ranges.stream().map(RangeEvidence::range).distinct().count() != ranges.size()) {
            throw new IllegalArgumentException("CDC event-time evidence requires unique admitted ranges");
        }
    }

    /** Exact data/control cardinalities and actual event-time extrema for one admitted interval. */
    public record RangeEvidence(CdcSourceCommitIdentity.OffsetRange range,
            long consumedRecords, long controlRecords, long decodedEnvelopes, long missingEventTimes,
            Optional<Instant> earliest, Optional<Instant> latest) {

        public RangeEvidence {
            Objects.requireNonNull(range, "range");
            Objects.requireNonNull(earliest, "earliest");
            Objects.requireNonNull(latest, "latest");
            if (consumedRecords < 0 || consumedRecords > range.endOffset() - range.startOffset()
                    || controlRecords < 0 || controlRecords > consumedRecords
                    || decodedEnvelopes < consumedRecords - controlRecords
                    || (consumedRecords == controlRecords && decodedEnvelopes != 0)
                    || missingEventTimes < 0 || missingEventTimes > decodedEnvelopes
                    || (decodedEnvelopes > missingEventTimes) != earliest.isPresent()
                    || earliest.isPresent() != latest.isPresent()
                    || earliest.filter(time -> time.isAfter(latest.orElseThrow())).isPresent()) {
                throw new IllegalArgumentException("Invalid CDC commit range event-time evidence");
            }
        }
    }
}
