package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.commit.CdcCommitEventTimeEvidence;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.StreamDefinitionClient.Definition;
import org.pangrova.metastore.client.StreamDefinitionClient.Scope;
import org.pangrova.metastore.client.StreamDefinitionClient.Table;
import org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory;
import org.pangrova.protocol.meta.v1.StreamCommitPage;
import org.pangrova.protocol.meta.v1.StreamCommitProgress;
import org.pangrova.protocol.meta.v1.StreamCommitReceipt;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamEventBase;
import org.pangrova.protocol.meta.v1.StreamEventPublication;
import org.pangrova.protocol.meta.v1.StreamInitialOffset;
import org.pangrova.protocol.meta.v1.StreamPartitionProgress;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MetaCdcHistoryTest {
    private static final Scope SCOPE = new Scope("tenant", "alice", 1);
    private static final UUID CHECKPOINT = new UUID(4, 7);
    private static final ByteString DIGEST = ByteString.copyFrom(HexFormat.of().parseHex("ab".repeat(32)));

    @Test
    void explicitIntervalsUseDurablePositionsAcrossPagesAndNeverTruncate() {
        var history = history(receipts(65, 65));
        var result = history.committedCdcRange(Optional.of("q2"), "q65");
        assertEquals(64, result.size());
        assertEquals("q2", result.get(0).queryId());
        assertEquals("q65", result.get(63).queryId());
        assertThrows(IllegalArgumentException.class, () -> history.committedCdcRange(Optional.empty(), "q65"));
        assertTrue(history.committedCdcRange(Optional.of("q4"), "q2").isEmpty());
        assertTrue(history.committedCdcRange(Optional.of("missing"), "q4").isEmpty());
        assertTrue(history.committedCdcRange(Optional.empty(), "missing").isEmpty());
        assertEquals(4, history.committedCdcRange(Optional.empty(), "q4").size());
    }

    @Test
    void eachWorkerBatchHasItsOwnTerminalDigestAndTheBaseCanAdvanceOnlyForwards() {
        var rows = receipts(10, 10);
        for (int index = 4; index < rows.size(); index++) {
            var original = rows.get(index).toBuilder();
            original.getEventBuilder().setSourceVersion(3);
            rows.set(index, original.build());
        }
        var pages = pages(rows);
        var history = new MetaCdcHistory(SCOPE, definition(rows), (query, before) -> {
            var page = pages.read(query, before).toBuilder();
            page.getBaseBuilder().setVersion(3).setRows(4);
            return page.build();
        });
        assertEquals(10, history.committedCdcRange(Optional.empty(), "q10").size());
        var original = rows.get(2);
        var reused = original.toBuilder();
        reused.getEventBuilder().setSourceDigest(rows.get(9).getEvent().getSourceDigest());
        rows.set(2, reused.build());
        assertThrows(CatalogBackendException.class, () -> history.committedCdcRange(Optional.empty(), "q10"));
        var newer = original.toBuilder();
        newer.getEventBuilder().setSourceVersion(3);
        rows.set(2, newer.build());
        assertThrows(CatalogBackendException.class, () -> history.committedCdcRange(Optional.empty(), "q10"));
    }

    @Test
    void progressUsesActualLastDataAndAllTrailingControlsEvenAcrossPages() {
        var history = history(receipts(11, 3));
        var progress = history.committedCdcEventProgress().orElseThrow();
        assertEquals(9, progress.checkpoints().size());
        assertEquals("q3", progress.checkpoints().get(0).queryId());
        assertEquals(1, progress.committedRows());
        assertEquals(2, progress.sourceVersion());
        assertEquals(2, progress.baseVersion());
        assertEquals(0, progress.baseRowCount());
        assertEquals(progress.checkpoints(), history.committedCdcEventHead());
        assertTrue(history(receipts(5, 0)).committedCdcEventHead().isEmpty());
    }

    @Test
    void headRequiresExactCommittedOffsetsWhileAnOlderIntervalCanEndEarlier() {
        var rows = receipts(8, 3);
        var original = definition(rows);
        var progress = original.progress().orElseThrow().toBuilder();
        progress.getPointsBuilder(0).setNext(9);
        var history = withOffsets(rows, original.enrollment().orElseThrow(), progress.build());
        assertEquals(4, history.committedCdcRange(Optional.empty(), "q4").size());
        assertThrows(CatalogBackendException.class, history::committedCdcEventProgress);
        assertTrue(history.original(caller("tenant", "alice"),
                new QualifiedTableName("lake", "sales", "orders"), "q3").isEmpty());
        assertThrows(CatalogBackendException.class, () -> history.committedCdcRange(Optional.of("q8"), "q8"));

        progress.getPointsBuilder(0).setNext(3);
        var behind = withOffsets(rows, original.enrollment().orElseThrow(), progress.build());
        assertThrows(CatalogBackendException.class, () -> behind.committedCdcRange(Optional.of("q4"), "q4"));
    }

    @Test
    void historyAndLateAcknowledgementCannotCrossTheOriginalPartitionBoundary() {
        var rows = receipts(8, 3);
        var original = definition(rows);
        var fingerprint = HexFormat.of().formatHex(rows.get(0).getFingerprint().toByteArray());
        var enrollment = original.enrollment().orElseThrow().toBuilder();
        enrollment.getPartitionsBuilder(0).setBegin(1).setNext(1);
        var moved = withOffsets(rows, enrollment.build(), original.progress().orElseThrow());
        assertThrows(CatalogBackendException.class, () -> moved.committedCdcRange(Optional.empty(), "q8"));
        assertThrows(IOException.class, () -> moved.committed(fingerprint));

        var progress = original.progress().orElseThrow().toBuilder();
        enrollment.getPartitionsBuilder(0).setPartition(1);
        progress.getPointsBuilder(0).setPartition(1);
        var other = withOffsets(rows, enrollment.build(), progress.build());
        assertThrows(CatalogBackendException.class, other::committedCdcEventHead);
        assertThrows(CatalogBackendException.class, () -> other.committedCdcRange(Optional.of("q3"), "q3"));
    }

    @Test
    void completeWalkRequiresAReceiptForEachAdvancedPartitionButAllowsIdleEnrollment() throws IOException {
        var rows = receipts(8, 3);
        var original = definition(rows);
        var fingerprint = HexFormat.of().formatHex(rows.get(0).getFingerprint().toByteArray());
        var enrollment = original.enrollment().orElseThrow().toBuilder().addPartitions(StreamInitialOffset.newBuilder()
                .setTopic("orders").setPartition(1).setOrigin(1).setBegin(5).setEnd(100).setNext(5)).build();
        var idle = withOffsets(rows, enrollment, original.progress().orElseThrow());
        assertEquals(8, idle.committedCdcRange(Optional.empty(), "q8").size());
        assertEquals("q1", idle.committed(fingerprint).queryId());
        var advanced = original.progress().orElseThrow().toBuilder().addPoints(StreamPartitionProgress.newBuilder()
                .setTopic("orders").setPartition(1).setNext(6)).build();
        var missing = withOffsets(rows, enrollment, advanced);
        assertThrows(CatalogBackendException.class, () -> missing.committedCdcRange(Optional.empty(), "q8"));
        assertThrows(IOException.class, () -> missing.committed(fingerprint));
    }

    @Test
    void aChangedFingerprintMissingPredecessorOrNonEventReceiptCannotBecomeHistory() {
        var rows = receipts(8, 8);
        var original = rows.get(4);
        for (var invalid : List.of(original.toBuilder().setFingerprint(DIGEST).build(),
                original.toBuilder().clearEvent().build(),
                original.toBuilder().setOrdinal(3).build(),
                original.toBuilder().setEvent(original.getEvent().toBuilder().clearPreviousEvent()).build(),
                original.toBuilder().setEvent(original.getEvent().toBuilder().setCommittedRows(2)).build())) {
            rows.set(4, invalid);
            var history = history(rows);
            assertThrows(CatalogBackendException.class, () -> history.committedCdcRange(Optional.empty(), "q8"));
        }
    }

    @Test
    void revocationOrBaseMovementBetweenPagesCannotReturnAPartialSuffix() {
        var rows = receipts(8, 1);
        var initial = pages(rows);
        var revoked = new MetaCdcHistory(SCOPE, definition(rows), (id, before) -> {
            if (before > 0) throw new IOException("revoked");
            return initial.read(id, before);
        });
        assertThrows(CatalogBackendException.class, revoked::committedCdcEventProgress);
        var moved = new MetaCdcHistory(SCOPE, definition(rows), (id, before) -> {
            var page = initial.read(id, before);
            if (before == 0) return page;
            return page.toBuilder().setBase(page.getBase().toBuilder().setVersion(3).setRows(1)).build();
        });
        assertThrows(CatalogBackendException.class, moved::committedCdcEventHead);
    }

    @Test
    void onlyVerifiedEventsInThisReadAreReusableWithoutAnotherRequest() {
        var rows = receipts(8, 3);
        var pages = pages(rows);
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        var selected = new MetaCdcHistory(SCOPE, definition(rows), (id, before) -> {
            calls.incrementAndGet();
            return pages.read(id, before);
        });
        var caller = caller("tenant", "alice");
        var name = new QualifiedTableName("lake", "sales", "orders");
        assertTrue(selected.original(caller, name, "q3").isEmpty());
        var interval = selected.committedCdcRange(Optional.empty(), "q8");
        for (var checkpoint : interval) {
            var original = selected.original(caller, name, checkpoint.queryId()).orElseThrow();
            assertEquals(name, original.table());
            assertEquals("tenant", original.tenantId());
            assertEquals(checkpoint, original.checkpoint());
            assertEquals(2, original.baseSnapshotId());
        }
        assertTrue(selected.original(caller("other", "alice"), name, "q3").isEmpty());
        assertTrue(selected.original(caller("tenant", "bob"), name, "q3").isEmpty());
        assertTrue(selected.original(caller, new QualifiedTableName("lake", "sales", "other"), "q3").isEmpty());
        assertEquals(2, calls.get());
        selected.committedCdcRange(Optional.of("q2"), "q2");
        assertTrue(selected.original(caller, name, "q3").isEmpty());
        rows.set(1, rows.get(1).toBuilder().clearEvent().build());
        assertThrows(CatalogBackendException.class, () -> selected.committedCdcRange(Optional.empty(), "q8"));
        assertTrue(selected.original(caller, name, "q2").isEmpty());
        assertTrue(selected.original(caller, name, "q8").isEmpty());
    }

    private static QuerySession caller(String tenant, String principal) {
        return new QuerySession("history-reader", Map.of(),
                new UserIdentity(principal, Set.of(), Map.of(), Instant.EPOCH), tenant, Optional.empty(),
                new OtelExecutionTraceContextFactory().capture(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()), Map.of(), false,
                java.util.OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
    }

    @Test
    void lateAcknowledgementReadsItsOriginalReceiptWithoutRewindingNewerOffsets() throws IOException {
        var rows = receipts(11, 5);
        var fingerprint = HexFormat.of().formatHex(rows.get(1).getFingerprint().toByteArray());
        var history = history(rows);
        var accepted = history.committed(fingerprint);
        assertEquals("q2", accepted.queryId());
        assertEquals(accepted, history.committed(fingerprint));
        assertEquals(Map.of(new org.pangrova.streaming.api.checkpoint.TopicPartitionOffset("orders", 0), 11L),
                MetaStreamCheckpoints.vector(definition(rows)));
        assertThrows(SecurityException.class, () -> history.committed("09".repeat(32)));
    }

    @Test
    void acknowledgementRequiresContinuousHistoryAtTheSelectedHead() {
        var rows = receipts(11, 5);
        var wanted = HexFormat.of().formatHex(rows.get(0).getFingerprint().toByteArray());
        var changed = new MetaCdcHistory(SCOPE, definition(rows), (id, before) -> {
            var page = pages(rows).read(id, before);
            return before == 0 ? page : page.toBuilder().setTotal(12).build();
        });
        assertThrows(IOException.class, () -> changed.committed(wanted));
        var gap = new ArrayList<>(rows);
        gap.set(3, rows.get(2).toBuilder().setOrdinal(4).setApplied(104).build());
        assertThrows(IOException.class, () -> history(gap).committed(wanted));
    }

    private static MetaCdcHistory history(List<StreamCommitReceipt> rows) {
        return new MetaCdcHistory(SCOPE, definition(rows), pages(rows));
    }

    private static MetaCdcHistory withOffsets(List<StreamCommitReceipt> rows, StreamEnrollment enrollment,
            StreamCommitProgress progress) {
        var row = definition(rows);
        var selected = new Definition(row.name(), row.checkpoint(), row.epoch(), row.suspended(), row.table(),
                row.original(), row.digest(), row.created(), row.updated(), Optional.of(enrollment), Optional.of(progress));
        return new MetaCdcHistory(SCOPE, selected, pages(rows));
    }

    static Definition definition(List<StreamCommitReceipt> rows) {
        var tip = rows.get(rows.size() - 1);
        var enrollment = StreamEnrollment.newBuilder().setProvider("kafka").setIncarnation("cluster/topic")
                .addPartitions(StreamInitialOffset.newBuilder().setTopic("orders").setOrigin(1).setEnd(100)).build();
        var progress = StreamCommitProgress.newBuilder().setTableUuid(DIGEST.substring(0, 16))
                .setCommitFingerprint(tip.getFingerprint()).setAppliedRevision(tip.getApplied())
                .addPoints(StreamPartitionProgress.newBuilder().setTopic("orders").setNext(rows.size())).build();
        return new Definition("events", CHECKPOINT, 5, false, new Table("lake", "sales", "orders"),
                new ExactObjectRevision(StorageType.S3, "13".repeat(32), "prefix/definition", "v1", 512),
                "42".repeat(32), Instant.EPOCH, Instant.EPOCH, Optional.of(enrollment), Optional.of(progress));
    }

    static MetaCdcHistory.Pages pages(List<StreamCommitReceipt> rows) {
        return (query, before) -> {
            int end = before == 0 ? rows.size() : Math.toIntExact(before) - 1;
            if (query.isPresent()) {
                while (end > 0 && !rows.get(end - 1).getQueryId().equals(query.get())) end--;
            }
            var page = StreamCommitPage.newBuilder().setTotal(rows.size())
                    .setBase(StreamEventBase.newBuilder().setVersion(2).setDigest(DIGEST));
            for (int i = end; i > Math.max(0, end - 6); i--) page.addRows(rows.get(i - 1));
            return page.build();
        };
    }

    static List<StreamCommitReceipt> receipts(int count, int lastData) {
        var rows = new ArrayList<StreamCommitReceipt>();
        var auth = new WriteAuthorizationReceipt(new byte[]{1}, new WriteDeclarationSnapshot(
                new QualifiedTableName("lake", "sales", "orders"), "01".repeat(32), "02".repeat(32), false));
        ByteString previous = null;
        for (int i = 1; i <= count; i++) {
            int decoded = i <= lastData ? 1 : 0;
            var range = new CdcSourceCommitIdentity.OffsetRange("orders", 0, i - 1, i);
            var evidence = new CdcCommitEventTimeEvidence.RangeEvidence(range, 1, 1 - decoded, decoded, decoded,
                    Optional.empty(), Optional.empty());
            var source = new CdcSourceCommitIdentity("events", "stream:" + CHECKPOINT, List.of(range),
                    Optional.of(new CdcCommitEventTimeEvidence("debezium", List.of(evidence))), Optional.empty(),
                    Optional.of(new CdcSourceIncarnation("kafka", "cluster/topic")),
                    Optional.of(new CdcSourceCommitIdentity.PublicationFence(4, 9)));
            var intent = new WriteCommitFingerprint.Intent("q" + i, "tenant", "lake", "sales.orders",
                    "CDC_EVENT_APPEND", 2, new byte[]{2}, "alice", auth, null, source);
            var fragments = List.of(new byte[]{3});
            var hash = ByteString.copyFrom(HexFormat.of().parseHex(WriteCommitFingerprint.compute(intent, fragments)));
            var digest = org.pangrova.common.crypto.Sha256Digests.sha256();
            digest.update("PANGROVA-META-EVENT-TERMINALS-V17\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            digest.update(DIGEST.toByteArray());
            digest.update(hash.toByteArray());
            var event = StreamEventPublication.newBuilder().setSourceVersion(2)
                    .setSourceDigest(ByteString.copyFrom(digest.digest()))
                    .setCommittedRows(decoded).setCommittedBytes(decoded * 128L).setCommittedStages(decoded);
            if (previous != null) event.setPreviousEvent(previous);
            rows.add(StreamCommitReceipt.newBuilder().setOrdinal(i).setApplied(100 + i).setQueryId("q" + i)
                    .setEvent(event).setFingerprint(hash)
                    .setTranscript(ByteString.copyFrom(WriteCommitFingerprint.cdcEvidence(intent, fragments))).build());
            if (decoded != 0) previous = hash;
        }
        return rows;
    }
}
