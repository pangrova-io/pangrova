package org.pangrova.streaming.cdc;

import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence.RangeEvidence;
import org.pangrova.common.api.annotation.Experimental;

import java.util.List;

/** Actual bounded-range ingestion result; it is not proof of catalog publication. */
@Experimental
public record CdcRangeIngestResult(
        long consumedRecordCount,
        long decodedEnvelopeCount,
        List<byte[]> commitFragments,
        List<RangeEvidence> rangeEvidence) {

    public CdcRangeIngestResult {
        if (consumedRecordCount < 0 || decodedEnvelopeCount < 0) {
            throw new IllegalArgumentException("CDC ingest counts must be non-negative");
        }
        rangeEvidence = List.copyOf(rangeEvidence);
        requireEvidenceCounts(rangeEvidence, consumedRecordCount, decodedEnvelopeCount);
        commitFragments = commitFragments == null
                ? List.of()
                : commitFragments.stream().map(byte[]::clone).toList();
    }

    private static void requireEvidenceCounts(List<RangeEvidence> ranges, long consumed, long decoded) {
        long actualConsumed = ranges.stream().mapToLong(RangeEvidence::consumedRecords)
                .reduce(0L, Math::addExact);
        long actualDecoded = ranges.stream().mapToLong(RangeEvidence::decodedEnvelopes)
                .reduce(0L, Math::addExact);
        if (ranges.isEmpty() || actualConsumed != consumed || actualDecoded != decoded
                || ranges.stream().map(RangeEvidence::range).distinct().count() != ranges.size()) {
            throw new IllegalArgumentException("CDC range evidence must match exactly the consumed and decoded counts");
        }
    }

    @Override
    public List<byte[]> commitFragments() {
        return commitFragments.stream().map(byte[]::clone).toList();
    }
}
