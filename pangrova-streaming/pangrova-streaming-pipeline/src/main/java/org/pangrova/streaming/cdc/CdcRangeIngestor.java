package org.pangrova.streaming.cdc;

import org.pangrova.streaming.api.enums.CdcDecodedRecordKind;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence.RangeEvidence;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity.OffsetRange;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.SourceUnavailableException;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcDecodedRecord;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.exception.CdcIngestCancelledException;

import java.time.Duration;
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
import java.util.function.LongSupplier;

/**
 * Executes one bounded CDC range without committing source offsets or publishing the target.
 *
 * <p>The reader is positioned at every admitted partition start. Records outside the
 * exact intervals are ignored. An observed record at or past an exclusive end, or a
 * positive provider traversal after processing every returned record, proves exhaustion.
 * A retained log end alone is not that proof. The caller owns the reader and writer lifecycle; this class
 * neither acknowledges offsets nor claims catalog publication.</p>
 */
@Experimental
public final class CdcRangeIngestor {
    private static final long MAX_ORDERED_RANGE_OFFSETS = 10_000;
    private static final int MAX_DECODED_ROWS_PER_BATCH = 10_000;
    private static final int MAX_RETAINED_FRAGMENT_COUNT = 10_000;

    private final CdcRangeIngestSpec spec;
    private final CdcSourceReader reader;
    private final CdcRecordConverter converter;
    private final CdcRangeBatchWriter writer;
    private final BooleanSupplier cancelled;
    private final LongSupplier nanoTime;

    /** Creates a one-shot ingestor over the exact admitted ranges and caller-owned resources. */
    public CdcRangeIngestor(
            CdcRangeIngestSpec spec,
            CdcSourceReader reader,
            CdcRecordConverter converter,
            CdcRangeBatchWriter writer,
            BooleanSupplier cancelled) {
        this(spec, reader, converter, writer, cancelled, System::nanoTime);
    }

    CdcRangeIngestor(CdcRangeIngestSpec spec, CdcSourceReader reader, CdcRecordConverter converter,
            CdcRangeBatchWriter writer, BooleanSupplier cancelled, LongSupplier nanoTime) {
        this.spec = Objects.requireNonNull(spec, "spec");
        this.reader = Objects.requireNonNull(reader, "reader");
        this.converter = Objects.requireNonNull(converter, "converter");
        this.writer = Objects.requireNonNull(writer, "writer");
        this.cancelled = Objects.requireNonNull(cancelled, "cancelled");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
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
        requireNotCancelled();
        requireObservedSource();
        requireNotCancelled();
        try (var staging = new Staging(orderedRange)) {
            return ingest(staging);
        }
    }

    private CdcRangeIngestResult ingest(Staging staging) {
        Map<TopicPartitionOffset, PartitionCursors> cursors = new HashMap<>();
        Map<TopicPartitionOffset, Long> starts = new HashMap<>();
        List<Cursor> orderedCursors = new ArrayList<>();
        for (CdcTaskRange range : spec.ranges()) {
            Cursor cursor = new Cursor(range);
            cursors.computeIfAbsent(range.partitionKey(), ignored -> new PartitionCursors()).add(cursor);
            starts.putIfAbsent(range.partitionKey(), range.startOffset());
            orderedCursors.add(cursor);
        }
        reader.seekToOffsets(Map.copyOf(starts));

        Set<Cursor> completed = new HashSet<>();
        Set<TopicPartitionOffset> activePartitions = new HashSet<>(starts.keySet());
        Map<TopicPartitionOffset, Long> provenPositions = new HashMap<>();
        long lastProgress = nanoTime.getAsLong();
        long idleNanos = spec.idleTimeout().toNanos();

        while (completed.size() < orderedCursors.size()) {
            requireNotCancelled();
            List<SourceRecord> batch = reader.pollBatch(
                    spec.maxRecordsPerPoll(), spec.bufferBudget().payloadBytes(),
                    remainingPollTimeout(lastProgress, idleNanos));
            // A normal suspend/cancel arriving during the blocking poll must not
            // decode or stage another delivery window.
            requireNotCancelled();
            if (batch == null) {
                throw new IllegalStateException("CDC source returned a null batch");
            }
            boolean progressed = consumeBatch(batch, cursors, completed, staging, provenPositions);
            staging.finishPoll();
            requireNotCancelled();
            var remaining = remainingPartitions(cursors, completed);
            if (!remaining.isEmpty()) {
                var traversal = applyTraversal(remaining, cursors, completed, provenPositions);
                if (traversal.progressed()) {
                    progressed = true;
                }
                if (batch.isEmpty() && completed.size() < orderedCursors.size()) {
                    requireAdmittedEnds(cursors, completed, traversal.checkedPartitions());
                }
            }
            // Do not let a completed but continuously written partition consume the
            // provider's shared poll budget while another admitted partition is unfinished.
            if (completed.size() < orderedCursors.size()) {
                var exhausted = activePartitions.stream()
                        .filter(key -> cursors.get(key).complete(completed))
                        .toList();
                if (!exhausted.isEmpty()) {
                    reader.pauseCompletedPartitions(exhausted);
                    activePartitions.removeAll(exhausted);
                }
            }
            if (progressed) {
                lastProgress = nanoTime.getAsLong();
            } else if (nanoTime.getAsLong() - lastProgress >= idleNanos) {
                throw idleDeadline();
            }
        }
        requireNotCancelled();
        var evidence = orderedCursors.stream().map(Cursor::evidence).toList();
        long consumed = evidence.stream().mapToLong(RangeEvidence::consumedRecords).sum();
        long decoded = evidence.stream().mapToLong(RangeEvidence::decodedEnvelopes).sum();
        staging.finish(decoded == 0);
        requireNotCancelled();
        var observed = requireObservedSource();
        requireNotCancelled();
        return new CdcRangeIngestResult(consumed, decoded, staging.fragments,
                new CdcCommitEventTimeEvidence(converter.formatId(), evidence), observed);
    }

    private Duration remainingPollTimeout(long lastProgress, long idleNanos) {
        long remaining = idleNanos - (nanoTime.getAsLong() - lastProgress);
        if (remaining <= 0) {
            throw idleDeadline();
        }
        Duration idleBudget = Duration.ofNanos(remaining);
        return spec.pollTimeout().compareTo(idleBudget) < 0 ? spec.pollTimeout() : idleBudget;
    }

    private SourceUnavailableException idleDeadline() {
        return traversalFailure("CDC source produced no admitted records or proven traversal before the idle deadline");
    }

    private CdcSourceIncarnation requireObservedSource() {
        var actual = reader.exactInventory().orElseThrow(() ->
                traversalFailure("CDC source physical incarnation is unavailable"));
        if (!actual.physicalSource().equals(spec.physicalSource())) {
            throw traversalFailure("CDC source physical incarnation differs from the admitted range");
        }
        for (var range : spec.ranges()) {
            if (!actual.containsRange(range.topic(), range.partition(), range.startOffset(), range.endOffset())) {
                throw traversalFailure("CDC original admitted range is outside its observed physical source");
            }
        }
        return actual.physicalSource();
    }

    private boolean consumeBatch(List<SourceRecord> batch, Map<TopicPartitionOffset, PartitionCursors> cursors,
            Set<Cursor> completed, Staging staging, Map<TopicPartitionOffset, Long> provenPositions) {
        boolean progressed = false;
        for (SourceRecord record : batch) {
            requireNotCancelled();
            var key = new TopicPartitionOffset(record.topic(), record.partition());
            Long proven = provenPositions.get(key);
            if (proven != null && record.offset() < proven) {
                throw traversalFailure("CDC source returned a record behind its proven read position for " + key);
            }
            if (consumeRecord(record, cursors, completed, staging)) {
                progressed = true;
            }
        }
        return progressed;
    }

    private record TraversalOutcome(boolean progressed, Set<TopicPartitionOffset> checkedPartitions) {
        TraversalOutcome {
            checkedPartitions = Set.copyOf(checkedPartitions);
        }
    }

    private TraversalOutcome applyTraversal(List<TopicPartitionOffset> requested,
            Map<TopicPartitionOffset, PartitionCursors> cursors, Set<Cursor> completed,
            Map<TopicPartitionOffset, Long> provenPositions) {
        var observed = reader.traversedPositions(requested);
        if (observed == null || !Set.copyOf(requested).containsAll(observed.keySet())) {
            throw traversalFailure("CDC source traversal differs from its requested partition membership");
        }
        boolean progressed = false;
        for (var entry : observed.entrySet()) {
            var key = entry.getKey();
            var proof = Objects.requireNonNull(entry.getValue(), "source traversal");
            Long prior = provenPositions.get(key);
            if (prior != null && proof.fromOffset() < prior) {
                throw traversalFailure("CDC source traversal regressed for " + key);
            }
            for (Cursor cursor : cursors.get(key).remaining(completed)) {
                if (completed.contains(cursor)) {
                    continue;
                }
                if (proof.endOffset() < cursor.endOffset) {
                    throw traversalFailure("CDC source end " + proof.endOffset() + " is below admitted end "
                            + cursor.endOffset + " for " + key);
                }
                if (proof.nextOffset() <= cursor.nextOffset) {
                    continue;
                }
                if (proof.fromOffset() > cursor.nextOffset) {
                    throw traversalFailure("CDC source traversal has a gap before its admitted cursor for " + key);
                }
                cursor.nextOffset = Math.min(proof.nextOffset(), cursor.endOffset);
                progressed = true;
                if (cursor.nextOffset >= cursor.endOffset) {
                    completed.add(cursor);
                }
            }
            if (proof.nextOffset() > proof.fromOffset()) {
                provenPositions.put(key, proof.nextOffset());
            }
        }
        return new TraversalOutcome(progressed, observed.keySet());
    }

    private SourceUnavailableException traversalFailure(String reason) {
        return new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                reason + " in stream " + spec.streamId());
    }

    private boolean consumeRecord(SourceRecord record, Map<TopicPartitionOffset, PartitionCursors> cursors,
            Set<Cursor> completed, Staging staging) {
        var partitionCursors = cursors.get(new TopicPartitionOffset(record.topic(), record.partition()));
        if (partitionCursors == null) {
            return false;
        }
        // A later delivery proves an earlier offset was already traversed. A provider
        // cannot subsequently return that earlier record as if it had been a compaction gap.
        if (!partitionCursors.advanceDelivery(record.offset())) {
            throw traversalFailure("CDC source returned a repeated or descending offset for "
                    + record.topic() + "/" + record.partition());
        }
        boolean progressed = false;
        for (Cursor cursor : partitionCursors.remaining(completed)) {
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
    private final class Staging implements AutoCloseable {
        private final boolean ordered;
        private final boolean coalesce;
        private final Optional<CdcRangeBatchWriter.OrderedRange> orderedWriter;
        private final boolean positioned;
        private final boolean observeDeclaredKeys;
        private final boolean observeImageSchemas;
        private final List<CdcPositionedRecord> pendingRecordsWithPositions = new ArrayList<>();
        private final List<CdcEnvelope> pendingEnvelopes = new ArrayList<>();
        private int pendingRows;
        private final List<byte[]> fragments = new ArrayList<>();
        private long pendingPayloadBytes;
        private int pendingRecords;
        private long orderedPayloadBytes;
        private int orderedRows;
        private long fragmentBytes;

        private Staging(boolean ordered) {
            this.ordered = ordered;
            this.coalesce = !ordered && writer.coalescesShortPolls();
            this.orderedWriter = ordered ? writer.openOrderedRange() : Optional.empty();
            this.positioned = orderedWriter.isPresent()
                    ? orderedWriter.orElseThrow() instanceof PositionedCdcRangeWriter.PositionedOrderedRange
                    : writer instanceof PositionedCdcRangeWriter;
            var positionedRange = orderedWriter
                    .filter(PositionedCdcRangeWriter.PositionedOrderedRange.class::isInstance)
                    .map(PositionedCdcRangeWriter.PositionedOrderedRange.class::cast);
            this.observeDeclaredKeys = positionedRange.map(
                    PositionedCdcRangeWriter.PositionedOrderedRange::observesDeclaredKeys).orElse(false);
            this.observeImageSchemas = positionedRange.map(
                    PositionedCdcRangeWriter.PositionedOrderedRange::observesImageSchemas).orElse(true);
        }

        private void accept(SourceRecord record, Cursor cursor) {
            long payload = record.payloadBytes();
            if (coalesce && pendingRecords >= spec.maxRecordsPerPoll()) {
                flush();
            }
            if (payload > spec.bufferBudget().payloadBytes()) {
                throw new IllegalArgumentException("CDC record exceeds its admitted staging payload");
            }
            if (payload > spec.bufferBudget().payloadBytes()
                    - (ordered ? orderedPayloadBytes : pendingPayloadBytes)) {
                if (ordered) {
                    throw new IllegalArgumentException("CDC ordered range exceeds its payload limit");
                }
                flush();
            }
            CdcDecodedRecord result = Objects.requireNonNull(converter.decode(record),
                    "CDC converter returned a null record").requireSourceRecord(record);
            var changes = result.envelopes();
            if (changes.size() > MAX_DECODED_ROWS_PER_BATCH) {
                throw new IllegalArgumentException("CDC source record exceeds its decoded row limit");
            }
            if ((ordered ? orderedRows : pendingRows) + changes.size() > MAX_DECODED_ROWS_PER_BATCH) {
                if (ordered) {
                    throw new IllegalArgumentException("CDC ordered range exceeds its decoded row limit");
                }
                flush();
            }
            if (!changes.isEmpty()) {
                if (positioned) {
                    pendingRecordsWithPositions.add(observePositionedRecord(record, changes));
                } else {
                    pendingEnvelopes.addAll(changes);
                }
                pendingRows += changes.size();
            }
            pendingPayloadBytes += payload;
            if (coalesce) {
                pendingRecords++;
            }
            if (ordered) {
                orderedPayloadBytes += payload;
                orderedRows += changes.size();
            }
            cursor.observe(result);
        }

        private CdcPositionedRecord observePositionedRecord(SourceRecord record, List<CdcEnvelope> changes) {
            return CdcPositionedRecord.observed(spec.physicalSource(), record, changes,
                    observeImageSchemas ? converter.observeImageSchema(record) : Optional.empty(),
                    observeDeclaredKeys ? new CdcDeclaredSourceEvidence(
                            converter.observeDeclaredTransportKey(record), Optional.empty())
                            : CdcDeclaredSourceEvidence.empty());
        }

        private void finishPoll() {
            if (orderedWriter.isPresent() || !ordered && (!coalesce
                    || pendingRecords >= spec.maxRecordsPerPoll()
                    || pendingPayloadBytes >= spec.bufferBudget().payloadBytes()
                    || pendingRows >= MAX_DECODED_ROWS_PER_BATCH)) {
                flush();
            }
        }

        private void flush() {
            if (pendingRows > 0) {
                requireNotCancelled();
                if (orderedWriter.isPresent()) {
                    var range = orderedWriter.orElseThrow();
                    if (range instanceof PositionedCdcRangeWriter.PositionedOrderedRange positionedRange) {
                        positionedRange.appendPositioned(List.copyOf(pendingRecordsWithPositions));
                    } else {
                        range.append(List.copyOf(pendingEnvelopes));
                    }
                } else {
                    writeBatch();
                }
                pendingRecordsWithPositions.clear();
                pendingEnvelopes.clear();
                pendingRows = 0;
            }
            pendingPayloadBytes = 0;
            pendingRecords = 0;
        }

        private void finish(boolean empty) {
            flush();
            if (orderedWriter.isPresent()) {
                requireNotCancelled();
                retain(orderedWriter.orElseThrow().finish());
            } else if (empty) {
                // A fully traversed empty range still needs the owning connector's typed receipt.
                requireNotCancelled();
                writeBatch();
            }
        }

        private void writeBatch() {
            if (writer instanceof PositionedCdcRangeWriter positionedWriter) {
                retain(positionedWriter.writePositionedBatch(List.copyOf(pendingRecordsWithPositions)));
            } else {
                retain(writer.writeBatch(List.copyOf(pendingEnvelopes)));
            }
        }

        @Override
        public void close() {
            orderedWriter.ifPresent(CdcRangeBatchWriter.OrderedRange::close);
        }

        private void retain(List<byte[]> actual) {
            if (actual == null || actual.isEmpty()
                    || actual.stream().anyMatch(fragment -> fragment == null || fragment.length == 0)) {
                throw new IllegalStateException("CDC batch writer returned no typed connector commit fragment");
            }
            if (actual.size() > MAX_RETAINED_FRAGMENT_COUNT - fragments.size()) {
                throw new IllegalStateException("CDC retained commit fragment count exceeds its task budget");
            }
            for (var fragment : actual) {
                if (fragment.length > spec.bufferBudget().commitMetadataBytes() - fragmentBytes) {
                    throw new IllegalStateException("CDC retained commit metadata exceeds its task budget");
                }
                fragmentBytes += fragment.length;
                fragments.add(fragment.clone());
            }
        }
    }

    private static List<TopicPartitionOffset> remainingPartitions(
            Map<TopicPartitionOffset, PartitionCursors> cursors, Set<Cursor> completed) {
        return cursors.entrySet().stream()
                .filter(entry -> !entry.getValue().complete(completed))
                .map(Map.Entry::getKey)
                .toList();
    }

    private void requireAdmittedEnds(
            Map<TopicPartitionOffset, PartitionCursors> cursors,
            Set<Cursor> completed, Set<TopicPartitionOffset> checkedPartitions) {
        var remaining = remainingPartitions(cursors, completed).stream()
                .filter(partition -> !checkedPartitions.contains(partition)).toList();
        if (remaining.isEmpty()) {
            return;
        }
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
            for (Cursor cursor : cursors.get(key).remaining(completed)) {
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

    /**
     * A partition owns canonical non-overlapping ranges in offset order. Completed
     * predecessors remain in the original evidence list, but no record re-visits
     * the already completed prefix. Only the existing completion set moves this cursor.
     */
    private static final class PartitionCursors {
        private final List<Cursor> ordered = new ArrayList<>();
        private int firstIncomplete;
        private long lastDelivered = -1;

        private boolean advanceDelivery(long offset) {
            if (offset <= lastDelivered) return false;
            lastDelivered = offset;
            return true;
        }

        private void add(Cursor cursor) {
            ordered.add(cursor);
        }

        private List<Cursor> remaining(Set<Cursor> completed) {
            while (firstIncomplete < ordered.size() && completed.contains(ordered.get(firstIncomplete))) {
                firstIncomplete++;
            }
            return ordered.subList(firstIncomplete, ordered.size());
        }

        private boolean complete(Set<Cursor> completed) {
            return remaining(completed).isEmpty();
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
            if (result.kind() != CdcDecodedRecordKind.DATA_CHANGE) {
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
