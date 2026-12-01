package org.pangrova.streaming.cdc;

import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence.RangeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.SourceUnavailableException;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcDecodedRecord;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.exception.CdcIngestCancelledException;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Optional;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;

/**
 * Executes one bounded CDC range without committing source offsets or publishing the target.
 *
 * <p>The reader is positioned at every admitted partition start. Records outside the
 * exact intervals are ignored, and an offset at or past an exclusive end proves that
 * interval exhausted. The caller owns the reader and writer lifecycle; this class
 * neither acknowledges offsets nor claims catalog publication.</p>
 */
@Experimental
public final class CdcRangeIngestor {
    private static final long MAX_ORDERED_BATCH_BYTES = 16L * 1024 * 1024;
    private static final long MAX_ORDERED_RANGE_OFFSETS = 10_000;
    private static final int MAX_DECODED_ROWS_PER_BATCH = 10_000;

    private final CdcRangeIngestSpec spec;
    private final CdcSourceReader reader;
    private final CdcRecordConverter converter;
    private final CdcRangeBatchWriter writer;
    private final BooleanSupplier cancelled;

    /** Creates a one-shot ingestor over the exact admitted ranges and caller-owned resources. */
    public CdcRangeIngestor(
            CdcRangeIngestSpec spec,
            CdcSourceReader reader,
            CdcRecordConverter converter,
            CdcRangeBatchWriter writer,
            BooleanSupplier cancelled) {
        this.spec = Objects.requireNonNull(spec, "spec");
        this.reader = Objects.requireNonNull(reader, "reader");
        this.converter = Objects.requireNonNull(converter, "converter");
        this.writer = Objects.requireNonNull(writer, "writer");
        this.cancelled = Objects.requireNonNull(cancelled, "cancelled");
    }

    /** Reads through every admitted interval and stages the decoded batches without publishing. */
    public CdcRangeIngestResult ingest() {
        return ingest(writer.requiresSingleRange());
    }

    /** Stages the full ordered range together if required by the resolved connector. */
    public CdcRangeIngestResult ingest(boolean orderedRange) {
        if (orderedRange && (spec.ranges().size() != 1
                || spec.ranges().get(0).endOffset() - spec.ranges().get(0).startOffset()
                        > MAX_ORDERED_RANGE_OFFSETS)) {
            throw new IllegalArgumentException("CDC ordered staging requires one range of at most 10000 offsets");
        }
        var staging = new Staging(orderedRange);
        Map<TopicPartitionOffset, List<Cursor>> cursors = new HashMap<>();
        Map<TopicPartitionOffset, Long> starts = new HashMap<>();
        List<Cursor> orderedCursors = new ArrayList<>();
        for (CdcTaskRange range : spec.ranges()) {
            Cursor cursor = new Cursor(range);
            cursors.computeIfAbsent(range.partitionKey(), ignored -> new ArrayList<>()).add(cursor);
            starts.putIfAbsent(range.partitionKey(), range.startOffset());
            orderedCursors.add(cursor);
        }
        reader.seekToOffsets(Map.copyOf(starts));

        Set<Cursor> completed = new HashSet<>();
        long lastProgress = System.nanoTime();
        long idleNanos = spec.idleTimeout().toNanos();

        while (completed.size() < orderedCursors.size()) {
            requireNotCancelled();
            List<SourceRecord> batch = reader.pollBatch(
                    spec.maxRecordsPerPoll(), spec.pollTimeout());
            if (batch == null) {
                throw new IllegalStateException("CDC source returned a null batch");
            }
            if (batch.isEmpty()) {
                requireAdmittedEnds(cursors, completed);
                if (System.nanoTime() - lastProgress >= idleNanos) {
                    throw new SourceUnavailableException(
                            PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                            "CDC source produced no admitted records before the idle deadline for stream "
                                    + spec.streamId());
                }
                continue;
            }
            boolean progressed = false;
            for (SourceRecord record : batch) {
                if (consumeRecord(record, cursors, completed, staging)) {
                    progressed = true;
                }
            }
            staging.finishPoll();
            if (progressed) {
                lastProgress = System.nanoTime();
            }
        }
        staging.flush();
        var evidence = orderedCursors.stream().map(Cursor::evidence).toList();
        long consumed = evidence.stream().mapToLong(RangeEvidence::consumedRecords).sum();
        long decoded = evidence.stream().mapToLong(RangeEvidence::decodedEnvelopes).sum();
        return new CdcRangeIngestResult(consumed, decoded, staging.fragments, evidence);
    }

    private boolean consumeRecord(SourceRecord record, Map<TopicPartitionOffset, List<Cursor>> cursors,
            Set<Cursor> completed, Staging staging) {
        var partitionCursors = cursors.get(new TopicPartitionOffset(record.topic(), record.partition()));
        if (partitionCursors == null) {
            return false;
        }
        boolean progressed = false;
        for (Cursor cursor : partitionCursors) {
            if (completed.contains(cursor)) {
                continue;
            }
            if (record.offset() < cursor.startOffset) {
                break;
            }
            if (record.offset() >= cursor.endOffset) {
                completed.add(cursor);
                progressed = true;
                continue;
            }
            if (record.offset() < cursor.nextOffset) {
                break;
            }
            // Source logs may contain compaction gaps inside one admitted interval.
            staging.accept(record, cursor);
            cursor.nextOffset = record.offset() + 1;
            if (cursor.nextOffset >= cursor.endOffset) {
                completed.add(cursor);
            }
            return true;
        }
        return progressed;
    }

    /** Bounded complete-record staging shared by the independent and ordered connector paths. */
    private final class Staging {
        private final boolean ordered;
        private final List<CdcEnvelope> pending = new ArrayList<>();
        private final List<byte[]> fragments = new ArrayList<>();
        private long orderedBytes;

        private Staging(boolean ordered) {
            this.ordered = ordered;
        }

        private void accept(SourceRecord record, Cursor cursor) {
            if (ordered && record.value() != null) {
                orderedBytes += record.value().length;
                if (orderedBytes > MAX_ORDERED_BATCH_BYTES) {
                    throw new IllegalArgumentException("CDC ordered range exceeds its payload limit");
                }
            }
            CdcDecodedRecord result = Objects.requireNonNull(converter.decode(record),
                    "CDC converter returned a null record").requireSourceRecord(record);
            var changes = result.envelopes();
            if (changes.size() > MAX_DECODED_ROWS_PER_BATCH) {
                throw new IllegalArgumentException("CDC source record exceeds its decoded row limit");
            }
            if (pending.size() + changes.size() > MAX_DECODED_ROWS_PER_BATCH) {
                if (ordered) {
                    throw new IllegalArgumentException("CDC ordered range exceeds its decoded row limit");
                }
                flush();
            }
            pending.addAll(changes);
            cursor.observe(result);
        }

        private void finishPoll() {
            if (!ordered) {
                flush();
            }
        }

        private void flush() {
            if (!pending.isEmpty()) {
                requireNotCancelled();
                stage(pending, fragments);
                pending.clear();
            }
        }
    }

    private void stage(List<CdcEnvelope> envelopes, List<byte[]> fragments) {
        List<byte[]> actual = writer.writeBatch(List.copyOf(envelopes));
        if (actual == null || actual.stream().anyMatch(Objects::isNull)) {
            throw new IllegalStateException("CDC batch writer returned a null commit fragment");
        }
        actual.forEach(fragment -> fragments.add(fragment.clone()));
    }

    private void requireAdmittedEnds(
            Map<TopicPartitionOffset, List<Cursor>> cursors,
            Set<Cursor> completed) {
        List<TopicPartitionOffset> remaining = cursors.entrySet().stream()
                .filter(entry -> entry.getValue().stream().anyMatch(
                        cursor -> !completed.contains(cursor)))
                .map(Map.Entry::getKey)
                .toList();
        Map<TopicPartitionOffset, Long> endOffsets;
        try {
            endOffsets = reader.endOffsets(remaining);
        } catch (UnsupportedOperationException unavailable) {
            return;
        }
        for (TopicPartitionOffset key : remaining) {
            Long sourceEnd = endOffsets.get(key);
            if (sourceEnd == null) {
                throw new IllegalStateException(
                        "CDC source omitted its exact end offset for " + key);
            }
            for (Cursor cursor : cursors.get(key)) {
                if (!completed.contains(cursor) && sourceEnd < cursor.endOffset) {
                    throw new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                            "CDC source end " + sourceEnd + " is below admitted end " + cursor.endOffset
                                    + " for " + key + " in stream " + spec.streamId());
                }
            }
        }
    }

    private void requireNotCancelled() {
        if (cancelled.getAsBoolean()) {
            throw new CdcIngestCancelledException(spec.streamId());
        }
    }

    private static final class Cursor {
        private final CdcTaskRange range;
        private final TopicPartitionOffset key;
        private final long startOffset;
        private final long endOffset;
        private long nextOffset;
        private long consumed;
        private long controls;
        private long decoded;
        private long missing;
        private Instant earliest;
        private Instant latest;

        private Cursor(CdcTaskRange range) {
            this.range = range;
            this.key = range.partitionKey();
            this.startOffset = range.startOffset();
            this.endOffset = range.endOffset();
            this.nextOffset = range.startOffset();
        }

        private void observe(CdcDecodedRecord result) {
            consumed++;
            if (result.kind() != CdcDecodedRecord.Kind.DATA_CHANGE) {
                controls++;
            }
            for (CdcEnvelope envelope : result.envelopes()) {
                decoded++;
                var time = envelope.eventTime();
                if (time.isEmpty()) {
                    missing++;
                } else {
                    Instant actual = time.orElseThrow();
                    if (earliest == null || actual.isBefore(earliest)) earliest = actual;
                    if (latest == null || actual.isAfter(latest)) latest = actual;
                }
            }
        }

        private RangeEvidence evidence() {
            return new RangeEvidence(new OffsetRange(range.topic(), range.partition(),
                    range.startOffset(), range.endOffset()), consumed, controls, decoded, missing,
                    Optional.ofNullable(earliest), Optional.ofNullable(latest));
        }
    }
}
