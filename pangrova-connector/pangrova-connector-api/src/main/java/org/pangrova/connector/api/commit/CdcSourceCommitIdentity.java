package org.pangrova.connector.api.commit;

import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.cdc.CdcWatermarkPolicy;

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
        Optional<CdcCommitEventTimeEvidence> eventTimeEvidence,
        Optional<CdcWatermarkPolicy> watermarkPolicy,
        Optional<CdcSourceIncarnation> physicalSource,
        Optional<PublicationFence> fence) {

    /** An observation can precede publication. Only a fenced original is admissible to the Meta catalog. */
    public CdcSourceCommitIdentity(String streamId, String sourceEpoch, List<OffsetRange> ranges,
            Optional<CdcCommitEventTimeEvidence> eventTimeEvidence, Optional<CdcWatermarkPolicy> watermarkPolicy,
            Optional<CdcSourceIncarnation> physicalSource) {
        this(streamId, sourceEpoch, ranges, eventTimeEvidence, watermarkPolicy, physicalSource, Optional.empty());
    }

    public record PublicationFence(long streamEpoch, long maintenanceTerm) {
        public PublicationFence {
            if (streamEpoch < 0 || maintenanceTerm <= 0) throw new IllegalArgumentException("Invalid CDC fence");
        }
    }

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
        requirePolicyRanges(ranges, eventTimeEvidence, watermarkPolicy);
        requirePhysicalSource(fence, physicalSource, eventTimeEvidence, watermarkPolicy);
    }

    private static void requirePhysicalSource(Optional<PublicationFence> fence,
            Optional<CdcSourceIncarnation> physicalSource, Optional<CdcCommitEventTimeEvidence> eventTimeEvidence,
            Optional<CdcWatermarkPolicy> watermarkPolicy) {
        if (Objects.requireNonNull(fence).isPresent() && (physicalSource.isEmpty() || eventTimeEvidence.isEmpty())) {
            throw new IllegalArgumentException("CDC publication requires an exact staged source");
        }
        Objects.requireNonNull(physicalSource, "physicalSource");
        if (physicalSource.isPresent() && watermarkPolicy.filter(policy ->
                !policy.inventory().physicalSource().equals(physicalSource.orElseThrow())).isPresent()) {
            throw new IllegalArgumentException("CDC watermark evidence belongs to a different physical source");
        }
    }

    private static void requirePolicyRanges(List<OffsetRange> ranges,
            Optional<CdcCommitEventTimeEvidence> eventTimeEvidence, Optional<CdcWatermarkPolicy> watermarkPolicy) {
        Objects.requireNonNull(watermarkPolicy, "watermarkPolicy");
        if (watermarkPolicy.isEmpty()) {
            return;
        }
        if (eventTimeEvidence.isEmpty()) {
            throw new IllegalArgumentException("CDC watermark policy requires observed range evidence");
        }
        var inventory = watermarkPolicy.orElseThrow().inventory();
        for (var range : ranges) {
            if (!inventory.containsRange(range.topic(), range.partition(), range.startOffset(), range.endOffset())) {
                throw new IllegalArgumentException("CDC watermark inventory does not cover every admitted range");
            }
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
