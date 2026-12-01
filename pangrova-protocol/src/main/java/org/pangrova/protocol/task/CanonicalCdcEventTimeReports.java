package org.pangrova.protocol.task;

import org.pangrova.protocol.v2.CdcEventTime;
import org.pangrova.protocol.v2.CdcEventTimeReport;
import org.pangrova.protocol.v2.CdcSourceRange;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import java.time.Instant;
import java.util.Comparator;

/** Structural wire identity of one complete observed CDC task, not an acknowledgement. */
public final class CanonicalCdcEventTimeReports {
    private static final int NANOS_PER_SECOND = 1_000_000_000;
    private static final Comparator<CdcSourceRange> RANGE_ORDER = Comparator.comparing(CdcSourceRange::getTopic)
            .thenComparingInt(CdcSourceRange::getPartition)
            .thenComparingLong(CdcSourceRange::getStartOffset)
            .thenComparingLong(CdcSourceRange::getEndOffset);

    private CanonicalCdcEventTimeReports() {}

    /** Requires the exact originally issued physical source and canonical complete range membership. */
    public static void requireBound(TaskRequest request, CdcEventTimeReport evidence) {
        if (request == null || request.getTaskKind() != TaskKind.TASK_KIND_CDC_INGEST || !request.hasCdcIngest()
                || evidence == null || !evidence.getUnknownFields().asMap().isEmpty()) {
            throw invalid();
        }
        var issued = request.getCdcIngest();
        requireIdentity(issued, evidence);
        var expected = issued.getRangesList().stream().sorted(RANGE_ORDER).toList();
        CdcSourceRange previous = null;
        for (int i = 0; i < expected.size(); i++) {
            var observed = evidence.getRanges(i);
            var range = observed.getRange();
            if (!observed.hasRange() || !observed.getUnknownFields().asMap().isEmpty()
                    || !range.equals(expected.get(i)) || overlaps(previous, range)) {
                throw invalid();
            }
            requireValidRange(range);
            previous = range;
        }
    }

    private static void requireIdentity(org.pangrova.protocol.v2.CdcIngestBinding issued, CdcEventTimeReport evidence) {
        if (issued.getSourceProvider().isBlank() || issued.getSourceIncarnation().isBlank()
                || issued.getFormatId().isBlank()
                || !issued.getSourceProvider().equals(evidence.getSourceProvider())
                || !issued.getSourceIncarnation().equals(evidence.getSourceIncarnation())
                || !issued.getFormatId().equals(evidence.getFormatId())
                || evidence.getRangesCount() == 0 || evidence.getRangesCount() != issued.getRangesCount()) {
            throw invalid();
        }
    }

    private static void requireValidRange(CdcSourceRange range) {
        if (!range.getUnknownFields().asMap().isEmpty() || range.getTopic().isBlank() || range.getPartition() < 0
                || range.getStartOffset() < 0 || range.getEndOffset() <= range.getStartOffset()) {
            throw invalid();
        }
    }

    private static boolean overlaps(CdcSourceRange previous, CdcSourceRange current) {
        return previous != null && previous.getTopic().equals(current.getTopic())
                && previous.getPartition() == current.getPartition()
                && current.getStartOffset() < previous.getEndOffset();
    }

    /** Nanosecond precision, with no normalization of an out-of-domain nanos field. */
    public static Instant timestamp(CdcEventTime time) {
        if (!time.getUnknownFields().asMap().isEmpty()
                || time.getNano() < 0 || time.getNano() >= NANOS_PER_SECOND) {
            throw invalid();
        }
        try {
            return Instant.ofEpochSecond(time.getEpochSeconds(), time.getNano());
        } catch (java.time.DateTimeException malformed) {
            throw new IllegalArgumentException(
                    "CDC event-time timestamp is outside the exact Instant domain", malformed);
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("CDC event-time report differs from its exact issued source ranges");
    }
}
