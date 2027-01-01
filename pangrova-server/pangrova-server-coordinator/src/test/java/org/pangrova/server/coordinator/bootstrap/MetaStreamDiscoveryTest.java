package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcSourceInventory.PartitionExtent;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metastore.api.MetadataPage;
import org.pangrova.metastore.client.StreamCheckpointClient;
import org.pangrova.metastore.client.StreamDefinitionClient;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetaStreamDiscoveryTest {
    @Test
    void idleLatestFreezesExactlyOnceAndNeverAdvancesFromALaterObservation() {
        var reader = new Source();
        var row = MetaStreamDiscovery.observe(reader, "kafka", Optional.empty(), Optional.empty(), () -> {});
        assertThat(row.getPartitions(0).getNext()).isEqualTo(10);
        assertThat(reader.decisions).isEqualTo(1);
        reader.end = 20;
        assertThat(MetaStreamDiscovery.observe(reader, "kafka", Optional.of(row), Optional.empty(), () -> {})).isEqualTo(row);
        assertThat(reader.decisions).isEqualTo(1);
        reader.begin = 11;
        assertThatThrownBy(() -> MetaStreamDiscovery.observe(reader, "kafka", Optional.of(row), Optional.empty(), () -> {}))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("expired");
        var advanced = org.pangrova.protocol.meta.v1.StreamCommitProgress.newBuilder()
                .addPoints(org.pangrova.protocol.meta.v1.StreamPartitionProgress.newBuilder()
                        .setTopic("orders").setPartition(0).setNext(12)).build();
        assertThat(MetaStreamDiscovery.observe(reader, "kafka", Optional.of(row), Optional.of(advanced),
                () -> {})).isEqualTo(row);
        reader.begin = 0;
        reader.incarnation = "new-topic";
        assertThatThrownBy(() -> MetaStreamDiscovery.observe(reader, "kafka", Optional.of(row), Optional.empty(), () -> {}))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("physical source changed");
        assertThat(reader.decisions).isEqualTo(1);
    }

    @Test
    void physicalSourceMismatchPrecedesDecodingTheCommittedPositions() {
        var reader = new Source();
        var row = MetaStreamDiscovery.observe(reader, "kafka", Optional.empty(), Optional.empty(), () -> {});
        var originalIncarnation = reader.incarnation;
        var invalidProgress = org.pangrova.protocol.meta.v1.StreamCommitProgress.newBuilder()
                .addPoints(org.pangrova.protocol.meta.v1.StreamPartitionProgress.newBuilder()
                        .setTopic("orders").setPartition(1).setNext(12)).build();

        reader.incarnation = "different-source";
        assertThatThrownBy(() -> MetaStreamDiscovery.observe(reader, "kafka", Optional.of(row),
                Optional.of(invalidProgress), () -> {}))
                .isInstanceOf(IllegalStateException.class).hasMessage("CDC physical source changed");

        reader.incarnation = originalIncarnation;
        assertThatThrownBy(() -> MetaStreamDiscovery.observe(reader, "kafka", Optional.of(row),
                Optional.of(invalidProgress), () -> {}))
                .isInstanceOf(IllegalStateException.class).hasMessage("Invalid CDC committed checkpoint");
    }

    @Test
    void sourceReplacementAndLeadershipLossAbortBeforePublication() {
        var reader = new Source();
        reader.replace = true;
        assertThatThrownBy(() -> MetaStreamDiscovery.observe(reader, "kafka", Optional.empty(), Optional.empty(), () -> {}))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("source changed");
        assertThatThrownBy(() -> MetaStreamDiscovery.observe(reader, "kafka", Optional.empty(), Optional.empty(),
                () -> { throw new IllegalStateException("term retired"); }))
                .isInstanceOf(IllegalStateException.class).hasMessage("term retired");
        assertThat(reader.decisions).isEqualTo(1);
    }

    @Test
    void boundedRunningPagesVisitEveryCheckpointInOrderAndFinishOnlyAtEmptyNext() {
        var scope = new StreamDefinitionClient.Scope("tenant", "creator", 1);
        var rows = java.util.stream.IntStream.rangeClosed(1, 10)
                .mapToObj(i -> new StreamCheckpointClient.Current(scope, "stream-" + i,
                        new java.util.UUID(0, i), 0)).toList();
        var scan = new MetaStreamDiscovery.Scan();
        var next = rows.get(7).cursor();
        var page = new MetadataPage<>(rows.subList(0, 8), Optional.of(next),
                java.time.Instant.ofEpochSecond(100));
        var visits = new java.util.ArrayList<String>();
        scan.visit(page, () -> {}, row -> {
            assertThat(scan.cursor()).contains(row.cursor());
            visits.add(row.name());
        });
        assertThat(scan.cursor()).contains(next);
        assertThat(visits).containsExactlyElementsOf(rows.subList(0, 8).stream()
                .map(StreamCheckpointClient.Current::name).toList());

        var tail = new MetadataPage<StreamCheckpointClient.Current, ByteString>(
                rows.subList(8, 10), Optional.empty(), java.time.Instant.ofEpochSecond(101));
        scan.visit(tail, () -> {}, row -> {
            assertThat(scan.cursor()).contains(row.cursor());
            visits.add(row.name());
        });
        assertThat(visits).containsExactlyElementsOf(rows.stream().map(StreamCheckpointClient.Current::name).toList());
        assertThat(scan.cursor()).isEmpty();
    }

    @Test
    void emptyVisiblePageKeepsItsAuthoritativeContinuation() {
        var scope = new StreamDefinitionClient.Scope("tenant", "creator", 1);
        var continuation = new StreamCheckpointClient.Current(scope, "invisible", new java.util.UUID(0, 9), 0)
                .cursor();
        var scan = new MetaStreamDiscovery.Scan();
        assertThat(scan.begin(7)).isTrue();
        var page = new MetadataPage<StreamCheckpointClient.Current, ByteString>(List.of(),
                Optional.of(continuation), java.time.Instant.ofEpochSecond(100));
        var visits = new java.util.ArrayList<String>();
        scan.visit(page, () -> {}, row -> visits.add(row.name()));
        assertThat(visits).isEmpty();
        assertThat(scan.begin(7)).isFalse();
        assertThat(scan.cursor()).contains(continuation);
        assertThat(scan.begin(8)).isTrue();
        assertThat(scan.cursor()).isEmpty();
    }

    @Test
    void expiredPageResumesAfterTheVisitedCheckpointAndLeadershipStartsANewScan() {
        var scope = new StreamDefinitionClient.Scope("tenant", "creator", 1);
        var id = java.util.UUID.fromString("00112233-4455-6677-8899-aabbccddeeff");
        var first = new StreamCheckpointClient.Current(scope, "a", id, 0);
        var later = java.util.UUID.fromString("ff112233-4455-6677-8899-aabbccddeeff");
        var second = new StreamCheckpointClient.Current(scope, "b", later, 0);
        var scan = new MetaStreamDiscovery.Scan();
        var page = new MetadataPage<StreamCheckpointClient.Current, ByteString>(List.of(first, second),
                Optional.empty(), java.time.Instant.EPOCH);
        var visits = new java.util.ArrayList<String>();
        assertThatThrownBy(() -> scan.visit(page, () -> {
            if (!visits.isEmpty()) throw new IllegalStateException("expired");
        }, row -> visits.add(row.name()))).hasMessage("expired");
        assertThat(scan.cursor()).contains(ByteString.copyFrom(
                java.util.HexFormat.of().parseHex("00112233445566778899aabbccddeeff")));
        assertThat(new MetaStreamDiscovery.Scan().cursor()).isEmpty();
        var remaining = new MetadataPage<StreamCheckpointClient.Current, ByteString>(List.of(second),
                Optional.empty(), page.expiresAt());
        scan.visit(remaining, () -> {}, row -> visits.add(row.name()));
        assertThat(visits).containsExactly("a", "b");
        assertThat(scan.cursor()).isEmpty();
    }

    @Test
    void pageReturnedAfterRestartCannotBorrowTheNextIntervalEvenUnderTheSameTerm() {
        var scope = new StreamDefinitionClient.Scope("tenant", "creator", 1);
        var row = new StreamCheckpointClient.Current(scope, "a", new java.util.UUID(0, 9), 0);
        var page = new MetadataPage<StreamCheckpointClient.Current, ByteString>(
                List.of(row), Optional.empty(), Instant.MAX);
        var previous = new MetaStreamDiscovery.Scan();
        var current = new MetaStreamDiscovery.Scan();
        previous.begin(7);
        current.begin(7);
        var visits = new AtomicInteger();
        assertThatThrownBy(() -> previous.visit(page, () -> previous.requireActive(current),
                ignored -> visits.incrementAndGet())).isInstanceOf(IllegalStateException.class);
        assertThat(previous.cursor()).isEmpty();
        assertThat(visits).hasValue(0);
        current.visit(page, () -> current.requireActive(current), ignored -> visits.incrementAndGet());
        assertThat(visits).hasValue(1);
    }

    @Test
    void terminalLookupSurvivesAnOutageAndOnlyReleasesTheRenewedOriginalOnce() {
        var original = new ExecutionAnchor("window", "a", "first", 1, Instant.EPOCH, Instant.ofEpochSecond(60));
        var renewed = new ExecutionAnchor("window", "a", "first", 1, Instant.EPOCH, Instant.ofEpochSecond(90));
        var calls = new AtomicInteger();
        var current = new AtomicReference<>(original);
        var released = new java.util.ArrayList<ExecutionAnchor>();
        var receipts = new MetaScheduledCdc.PendingTerminals();
        receipts.retain(original, () -> {
            if (calls.incrementAndGet() == 1) throw new IllegalStateException("unconfirmed");
            current.set(renewed);
        });
        assertThatThrownBy(() -> receipts.resolveOne(id -> Optional.of(current.get()), released::add, () -> { }))
                .hasMessage("unconfirmed");
        assertThat(released).isEmpty();
        assertThatThrownBy(() -> receipts.resolveOne(id -> Optional.of(current.get()), grant -> {
            released.add(grant);
            throw new IllegalStateException("lost release response");
        }, () -> { })).hasMessage("lost release response");
        receipts.resolveOne(id -> Optional.of(current.get()), released::add, () -> { });
        assertThat(released).containsExactly(renewed);
        assertThat(calls.get()).isEqualTo(2);
    }

    @Test
    void committedWindowRechecksOnlyTheProofAndHandsOffTheFirstTerminalOnce() {
        var original = new ExecutionAnchor("window", "a", "first", 1, Instant.EPOCH, Instant.ofEpochSecond(60));
        var receipts = new MetaScheduledCdc.PendingTerminals();
        var reads = new AtomicInteger();
        var submissions = new AtomicInteger();
        var releases = new java.util.ArrayList<ExecutionAnchor>();
        assertThatThrownBy(() -> receipts.verifyPublication(original, () -> { }, guard -> {
            if (reads.incrementAndGet() == 1) throw new IllegalStateException("checkpoint unavailable");
        }, () -> {
            submissions.incrementAndGet();
            receipts.retain(original, () -> { });
            throw new IllegalStateException("lost terminal response");
        })).hasMessage("checkpoint unavailable");
        assertThat(submissions).hasValue(0);
        assertThatThrownBy(() -> receipts.resolveOne(id -> Optional.of(original), releases::add, () -> { }))
                .hasMessage("lost terminal response");
        assertThat(releases).isEmpty();
        receipts.resolveOne(id -> Optional.of(original), releases::add, () -> { });
        receipts.resolveOne(id -> Optional.of(original), releases::add, () -> { });
        assertThat(reads).hasValue(2);
        assertThat(submissions).hasValue(1);
        assertThat(releases).containsExactly(original);
    }

    @Test
    void publicationProofUsesTheNewScanOnlyWhileTheOriginalExecutionIsStillOwned() {
        var original = new ExecutionAnchor("window", "a", "first", 1, Instant.EPOCH, Instant.ofEpochSecond(60));
        var receipts = new MetaScheduledCdc.PendingTerminals();
        var scans = new AtomicReference<>(new MetaStreamDiscovery.Scan());
        var first = scans.get();
        var reads = new AtomicInteger();
        var submissions = new AtomicInteger();
        assertThatThrownBy(() -> receipts.verifyPublication(original, () -> first.requireActive(scans.get()), guard -> {
            if (reads.incrementAndGet() < 3) scans.set(new MetaStreamDiscovery.Scan());
            guard.run();
        }, submissions::incrementAndGet)).hasMessage("Stream discovery interval ended");
        var second = scans.get();
        assertThatThrownBy(() -> receipts.resolveOne(id -> Optional.of(original),
                grant -> { throw new AssertionError(grant); }, () -> second.requireActive(scans.get())))
                .hasMessage("Stream discovery interval ended");
        var third = scans.get();
        receipts.resolveOne(id -> Optional.of(original), grant -> { throw new AssertionError(grant); },
                () -> third.requireActive(scans.get()));
        assertThat(reads).hasValue(3);
        assertThat(submissions).hasValue(1);
    }

    @Test
    void takeoverDuringCommittedWindowProofCannotSubmitATerminal() {
        var original = new ExecutionAnchor("window", "a", "first", 1, Instant.EPOCH, Instant.ofEpochSecond(60));
        var current = new AtomicReference<>(original);
        var receipts = new MetaScheduledCdc.PendingTerminals();
        var submissions = new AtomicInteger();
        var reads = new AtomicInteger();
        assertThatThrownBy(() -> receipts.verifyPublication(original, () -> { }, guard -> {
            if (reads.incrementAndGet() == 1) throw new IllegalStateException("read failed");
            current.set(new ExecutionAnchor("window", "b", "next", 2, Instant.EPOCH, Instant.ofEpochSecond(90)));
        }, submissions::incrementAndGet)).hasMessage("read failed");
        receipts.resolveOne(id -> Optional.of(current.get()), grant -> { throw new AssertionError(grant); }, () -> { });
        assertThat(reads).hasValue(2);
        assertThat(submissions).hasValue(0);
    }

    @Test
    void takeoverBeforeOrDuringTerminalLookupCannotReleaseTheSuccessor() {
        var original = new ExecutionAnchor("window", "a", "first", 1, Instant.EPOCH, Instant.ofEpochSecond(60));
        var successor = new ExecutionAnchor("window", "a", "next", 2, Instant.EPOCH, Instant.ofEpochSecond(90));
        var current = new AtomicReference<>(original);
        var released = new java.util.ArrayList<ExecutionAnchor>();
        var receipts = new MetaScheduledCdc.PendingTerminals();
        receipts.retain(original, () -> current.set(successor));
        receipts.retain(original, () -> { throw new AssertionError("An old process cannot confirm for a new owner"); });
        receipts.resolveOne(id -> Optional.of(current.get()), released::add, () -> { });
        receipts.resolveOne(id -> Optional.of(current.get()), released::add, () -> { });
        assertThat(released).isEmpty();
    }

    private static final class Source implements CdcSourceReader {
        private static final TopicPartitionOffset KEY = new TopicPartitionOffset("orders", 0);
        private String incarnation = "original-topic";
        private long begin;
        private long end = 10;
        private boolean replace;
        private int decisions;

        @Override public Optional<CdcSourceInventory> exactInventory() {
            return Optional.of(new CdcSourceInventory("kafka", incarnation,
                    List.of(new PartitionExtent(KEY.topic(), KEY.partition(), begin, end))));
        }

        @Override public Map<TopicPartitionOffset, CdcInitialPosition> initialPositions(
                Collection<TopicPartitionOffset> partitions) {
            assertThat(partitions).isEqualTo(Set.of(KEY));
            decisions++;
            if (replace) incarnation = "replacement-topic";
            return Map.of(KEY, new CdcInitialPosition(CdcInitialPositionOrigin.LATEST, begin, end, end));
        }

        @Override public List<SourceRecord> pollBatch(int maxRecords, Duration timeout) {
            throw new AssertionError("discovery must never consume records");
        }

        @Override public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
            throw new AssertionError("discovery cannot commit");
        }

        @Override public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) {
            throw new AssertionError("discovery cannot seek");
        }

        @Override public void close() {}
    }
}
