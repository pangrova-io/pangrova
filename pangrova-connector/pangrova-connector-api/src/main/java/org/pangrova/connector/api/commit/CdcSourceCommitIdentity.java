package org.pangrova.connector.api.commit;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Exact bounded CDC source identity shared by durable write intent and connector publication. */
public record CdcSourceCommitIdentity(
        String streamId,
        String sourceEpoch,
        List<OffsetRange> ranges,
        Optional<CdcCommitEventTimeEvidence> eventTimeEvidence) {

    public CdcSourceCommitIdentity {
        if (streamId == null || streamId.isBlank()) {
            throw new IllegalArgumentException("CDC source identity requires a stream ID");
        }
        if (sourceEpoch == null || sourceEpoch.isBlank()) {
            throw new IllegalArgumentException("CDC source identity requires a source ownership epoch");
        }
        List<OffsetRange> canonical = new ArrayList<>(Objects.requireNonNull(ranges, "ranges"));
        if (canonical.isEmpty()) {
            throw new IllegalArgumentException("CDC source identity requires at least one bounded range");
        }
        canonical.sort(rangeOrder());
        OffsetRange previous = null;
        for (OffsetRange range : canonical) {
            if (previous != null && previous.topic().equals(range.topic())
                    && previous.partition() == range.partition()
                    && range.startOffset() < previous.endOffset()) {
                throw new IllegalArgumentException(
                        "CDC source identity contains overlapping ranges on one partition");
            }
            previous = range;
        }
        ranges = List.copyOf(canonical);
        Objects.requireNonNull(eventTimeEvidence, "eventTimeEvidence");
        if (eventTimeEvidence.isPresent() && !ranges.equals(eventTimeEvidence.orElseThrow().ranges()
                .stream().map(CdcCommitEventTimeEvidence.RangeEvidence::range).toList())) {
            throw new IllegalArgumentException("CDC event-time evidence differs from admitted range membership");
        }
    }

    static Comparator<OffsetRange> rangeOrder() {
        return Comparator.comparing(OffsetRange::topic)
                .thenComparingInt(OffsetRange::partition)
                .thenComparingLong(OffsetRange::startOffset)
                .thenComparingLong(OffsetRange::endOffset);
    }

    /** Exact inclusive-start, exclusive-end offset interval of one topic partition. */
    public record OffsetRange(String topic, int partition, long startOffset, long endOffset) {
        public OffsetRange {
            if (topic == null || topic.isBlank() || partition < 0
                    || startOffset < 0 || endOffset <= startOffset) {
                throw new IllegalArgumentException("CDC offset range is not a bounded topic partition interval");
            }
        }
    }
}
