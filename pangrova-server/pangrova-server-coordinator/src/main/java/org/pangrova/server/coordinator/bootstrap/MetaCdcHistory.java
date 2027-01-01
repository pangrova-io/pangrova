package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.commit.CdcWriteTranscript;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.feature.TrainingDatasetReadService.HistoryReceipt;
import org.pangrova.coordinator.streaming.MetaCdcPartitionVector;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.persistence.query.api.commit.CdcWriteCheckpoint;
import org.pangrova.persistence.query.api.commit.WriteCommitJournal.CdcEventProgress;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.meta.v1.StreamCommitPage;
import org.pangrova.protocol.meta.v1.StreamCommitReceipt;
import org.pangrova.protocol.meta.v1.StreamEventBase;
import org.pangrova.protocol.meta.v1.StreamEventPublication;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.streaming.api.checkpoint.CdcSourceCheckpoint;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;

import static org.pangrova.persistence.query.api.commit.WriteCommitJournal.MAX_CDC_HISTORY_BATCHES;

/** Statement-scoped, owner-authorized reads in original commit order. No broker offset defines a receipt. */
final class MetaCdcHistory {
    private static final int DIGEST_BYTES = 32;
    private static final ByteString ZERO = ByteString.copyFrom(new byte[DIGEST_BYTES]);

    private final Scope scope;
    private final Definition definition;
    private final Pages pages;
    private final HashMap<String, HistoryReceipt> originals = new HashMap<>();

    MetaCdcHistory(Scope scope, Definition definition, Pages pages) {
        this.scope = scope;
        this.definition = definition;
        this.pages = pages;
    }

    /** Only projections checked together in the last completed interval can be consumed. */
    Optional<HistoryReceipt> original(QuerySession caller, QualifiedTableName table, String executionId) {
        if (!scope.tenant().equals(caller.tenantId()) || !scope.principal().equals(caller.userIdentity().principal())) {
            return Optional.empty();
        }
        return Optional.ofNullable(originals.get(executionId)).filter(receipt -> receipt.table().equals(table));
    }

    @FunctionalInterface
    interface Pages {
        StreamCommitPage read(Optional<String> through, long before) throws IOException;
    }

    List<CdcWriteCheckpoint> committedCdcRange(Optional<String> first, String last) {
        originals.clear();
        if (definition.progress().isEmpty()) return List.of();
        try {
            var page = pages.read(Optional.of(last), 0);
            if (page.getRowsCount() == 0) return List.of();
            var end = page.getRows(0);
            require(end.getQueryId().equals(last));
            long lower = 1;
            if (first.isPresent()) {
                var start = first.get().equals(last) ? page : pages.read(first, 0);
                requireSameCut(page, start);
                if (start.getRowsCount() == 0) return List.of();
                lower = start.getRows(0).getOrdinal();
                require(lower > 0 && first.get().equals(start.getRows(0).getQueryId()));
            }
            if (lower > end.getOrdinal()) return List.of();
            return collect(page, lower, first, false).checkpoints();
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot verify the committed CDC interval", failure);
        }
    }

    List<CdcWriteCheckpoint> committedCdcEventHead() {
        return head().map(Selection::checkpoints).orElseGet(List::of);
    }

    Optional<CdcEventProgress> committedCdcEventProgress() {
        return head().map(selection -> {
            var event = selection.first();
            var base = selection.base();
            return new CdcEventProgress(selection.checkpoints(), event.getSourceVersion(), event.getCommittedRows(),
                    event.getCommittedStages(), event.getCommittedBytes(), base.getVersion(), base.getRows());
        });
    }

    private Optional<Selection> head() {
        originals.clear();
        if (definition.progress().isEmpty()) return Optional.empty();
        try {
            var page = pages.read(Optional.empty(), 0);
            require(page.getRowsCount() > 0 && page.getRows(0).getOrdinal() == page.getTotal());
            var selection = collect(page, 1, Optional.empty(), true);
            return selection.first().getCommittedRows() > 0 ? Optional.of(selection) : Optional.empty();
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot verify the committed CDC event head", failure);
        }
    }

    private record Selection(List<CdcWriteCheckpoint> checkpoints, StreamEventPublication first,
            StreamEventBase base) {}

    private static void requireSameCut(StreamCommitPage original, StreamCommitPage next) throws IOException {
        require(original.getTotal() == next.getTotal() && original.getBase().equals(next.getBase()));
    }

    private Selection collect(StreamCommitPage start, long lower, Optional<String> first, boolean head)
            throws IOException {
        require(start.hasBase() && digest(start.getBase().getDigest()));
        var result = new ArrayDeque<CdcWriteCheckpoint>();
        var verified = new HashMap<String, HistoryReceipt>();
        var target = definition.table();
        var table = new QualifiedTableName(target.catalog(), target.schema(), target.table());
        long ordinal = start.getRows(0).getOrdinal();
        require(ordinal > 0 && ordinal <= start.getTotal());
        var chain = new Chain(ordinal == start.getTotal());
        long sourceVersion = start.getBase().getVersion();
        var page = start;
        while (true) {
            requireSameCut(start, page);
            require(page.getRowsCount() > 0);
            for (var row : page.getRowsList()) {
                if (result.size() == MAX_CDC_HISTORY_BATCHES) {
                    throw new IllegalArgumentException("CDC history range exceeds its batch bound");
                }
                require(row.getOrdinal() == ordinal);
                var checkpoint = chain.accept(row, ordinal == start.getTotal());
                // Versions may advance from v2 to v3. Walking backwards must never observe a newer base.
                require(row.getEvent().getSourceVersion() <= sourceVersion);
                sourceVersion = row.getEvent().getSourceVersion();
                result.addFirst(checkpoint);
                verified.put(row.getQueryId(), new HistoryReceipt(scope.tenant(), table,
                        row.getEvent().getSourceVersion(), checkpoint));
                if (ordinal == lower || head && !checkpoint.provenEmptyEvents()) {
                    require(first.isEmpty() || first.get().equals(row.getQueryId()));
                    originals.putAll(verified);
                    return new Selection(List.copyOf(result), row.getEvent(), start.getBase());
                }
                ordinal--;
            }
            page = pages.read(Optional.empty(), ordinal + 1);
        }
    }

    /**
     * Match the original commit even when another owner already advanced the checkpoint.
     * Every page is selected at the same progress revision. Nothing is written on acknowledgement.
     */
    CdcWriteCheckpoint committed(String fingerprint) throws IOException {
        return originalCommit(fingerprint).checkpoint();
    }

    record OriginalCommit(long ordinal, CdcWriteCheckpoint checkpoint) {}

    OriginalCommit originalCommit(String fingerprint) throws IOException {
        if (!fingerprint.matches("[0-9a-f]{64}")) throw new IllegalArgumentException("Invalid CDC fingerprint");
        var chain = new Chain(true);
        var first = pages.read(Optional.empty(), 0);
        long ordinal = first.getTotal();
        var page = first;
        while (ordinal > 0) {
            requireSameCut(first, page);
            require(page.getRowsCount() > 0);
            for (var row : page.getRowsList()) {
                require(ordinal > 0 && row.getOrdinal() == ordinal);
                var checkpoint = chain.original(row, ordinal == first.getTotal());
                if (fingerprint.equals(checkpoint.commitFingerprint())) return new OriginalCommit(ordinal, checkpoint);
                ordinal--;
            }
            if (ordinal > 0) page = pages.read(Optional.empty(), ordinal + 1);
        }
        throw new SecurityException("No exact committed CDC receipt");
    }

    /** Walk backwards. A control batch carries the last data fingerprint without becoming its successor. */
    private final class Chain {
        private final CdcSourceCheckpoint checkpoint = MetaCdcPartitionVector
                .from(definition.enrollment(), definition.progress()).checkpoint();
        private final HashMap<TopicPartitionOffset, Long> offsets = new HashMap<>();
        private final HashSet<String> queries = new HashSet<>();
        private long epoch = definition.epoch();
        private long revision;
        private ByteString previous;
        private final HashSet<ByteString> terminalDigests = new HashSet<>();

        Chain(boolean atHead) {
            // Older intervals omit later advances. Only a walk from the tip must match every current offset.
            if (atHead) offsets.putAll(checkpoint.nextOffsets());
        }

        CdcWriteCheckpoint accept(StreamCommitReceipt row, boolean tip) throws IOException {
            require(row.hasEvent());
            var checkpoint = original(row, tip);
            publication(row, checkpoint);
            return checkpoint;
        }

        private CdcWriteCheckpoint original(StreamCommitReceipt row, boolean tip) throws IOException {
            var progress = definition.progress().orElseThrow();
            require(digest(row.getFingerprint()) && !row.getQueryId().isBlank()
                    && queries.add(row.getQueryId()) && row.getApplied() > 0
                    && (revision == 0 || row.getApplied() < revision)
                    && (tip ? progress.getAppliedRevision() == row.getApplied()
                    && progress.getCommitFingerprint().equals(row.getFingerprint())
                    : row.getApplied() < progress.getAppliedRevision()));
            revision = row.getApplied();
            var fingerprint = HexFormat.of().formatHex(row.getFingerprint().toByteArray());
            var identity = CdcWriteTranscript.decode(row.getTranscript().toByteArray(), fingerprint);
            var enrollment = definition.enrollment().orElseThrow();
            var physical = identity.physicalSource().orElseThrow();
            var fence = identity.fence().orElseThrow();
            require(physical.provider().equals(enrollment.getProvider())
                    && physical.incarnation().equals(enrollment.getIncarnation())
                    && identity.streamId().equals(definition.name())
                    && identity.sourceEpoch().equals("stream:" + definition.checkpoint())
                    && fence.streamEpoch() <= epoch);
            epoch = fence.streamEpoch();
            for (int i = identity.ranges().size() - 1; i >= 0; i--) {
                var range = identity.ranges().get(i);
                var key = new TopicPartitionOffset(range.topic(), range.partition());
                var initial = checkpoint.initialPositions().get(key);
                require(initial != null && range.startOffset() >= initial.nextOffset());
                var next = offsets.put(key, range.startOffset());
                require(next == null ? range.endOffset() <= checkpoint.nextOffsets().get(key)
                        : range.endOffset() == next);
            }
            if (row.getOrdinal() == 1) {
                for (var entry : offsets.entrySet()) {
                    require(entry.getValue() == checkpoint.initialPositions().get(entry.getKey()).nextOffset());
                }
            }
            return new CdcWriteCheckpoint(row.getQueryId(), fingerprint, WriteCommitState.COMMITTED, identity);
        }

        private void publication(StreamCommitReceipt row, CdcWriteCheckpoint checkpoint) throws IOException {
            var event = row.getEvent();
            long decoded = checkpoint.cdcSource().eventTimeEvidence().orElseThrow().ranges().stream()
                    .mapToLong(range -> range.decodedEnvelopes()).reduce(0L, Math::addExact);
            // Meta hashes the exact Worker seal, this commit's fingerprint and its terminal receipts.
            // Source continuity comes from the enrolled provider/incarnation and previous_event chain.
            require(event.getCommittedRows() == decoded && digest(event.getSourceDigest())
                    && terminalDigests.add(event.getSourceDigest())
                    && (event.getSourceVersion() == 2 || event.getSourceVersion() == 3)
                    && (!event.hasPreviousEvent() || row.getOrdinal() > 1 && digest(event.getPreviousEvent())));
            if (checkpoint.provenEmptyEvents()) {
                require(event.getCommittedStages() == 0 && event.getCommittedBytes() == 0
                        && (previous == null || previous.equals(event.getPreviousEvent())));
            } else {
                require(event.getCommittedStages() > 0 && event.getCommittedStages() <= decoded
                        && event.getCommittedBytes() > 0 && (previous == null || previous.equals(row.getFingerprint())));
            }
            previous = event.getPreviousEvent();
        }
    }

    private static boolean digest(ByteString bytes) {
        return bytes.size() == DIGEST_BYTES && !ZERO.equals(bytes);
    }

    private static void require(boolean condition) throws IOException {
        if (!condition) throw new IOException("Inconsistent CDC publication history");
    }
}
