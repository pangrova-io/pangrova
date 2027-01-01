package org.pangrova.coordinator.streaming;

// behaviour: streaming.cdc-offset-acknowledgement

import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcSourceInventory.PartitionExtent;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.coordinator.testinfra.CoordinatorWriteReceiptFixtures;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.StreamLifecycleState;

import org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal;
import org.pangrova.protocol.meta.v1.StreamCommitProgress;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.protocol.meta.v1.StreamInitialOffset;
import org.pangrova.protocol.meta.v1.StreamPartitionProgress;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Reopen an immutable committed vector through the journal's original acknowledgement path. */
class CdcCommittedOffsetReceiptIntegrationTest {
    private static final TopicPartitionOffset FIRST = new TopicPartitionOffset("orders", 0);
    private static final TopicPartitionOffset SECOND = new TopicPartitionOffset("orders", 1);

    private static StreamEnrollment enrollment(StreamState state) {
        var source = CoordinatorWriteReceiptFixtures.fixtureSource(state);
        return StreamEnrollment.newBuilder().setProvider(source.provider()).setIncarnation(source.incarnation())
                .addPartitions(StreamInitialOffset.newBuilder().setTopic("orders").setPartition(0)
                        .setBegin(2).setEnd(8).setNext(2).setOrigin(1))
                .addPartitions(StreamInitialOffset.newBuilder().setTopic("orders").setPartition(1)
                        .setBegin(0).setEnd(8).setNext(6).setOrigin(3)).build();
    }

    private static StreamPartitionProgress point(int partition, long next) {
        return StreamPartitionProgress.newBuilder().setTopic("orders").setPartition(partition).setNext(next).build();
    }

    @Test
    void lostAcknowledgementReopensOnlyTheOriginalSourceAndNeverRepublishes() throws Exception {
        var state = stream();
        var entry = intent(state, List.of(new CdcSourceCommitIdentity.OffsetRange("orders", 0, 2, 4)));
        var journal = new InMemoryWriteCommitJournal();
        var published = new java.util.concurrent.atomic.AtomicInteger();
        var attempts = new java.util.concurrent.atomic.AtomicInteger();
        var receipt = StreamCommitProgress.newBuilder().setCommitFingerprint(
                        com.google.protobuf.ByteString.copyFrom(java.util.HexFormat.of().parseHex(entry.commitFingerprint())))
                .addPoints(point(0, 4)).build();
        var writer = new CdcWriteCommitCoordinator(journal, original -> published.incrementAndGet(),
                (issued, fingerprint) -> {
                    assertThat(issued).isEqualTo(entry.cdcSource());
                    assertThat(journal.isDeferredWorkAcknowledged(fingerprint)).isTrue();
                    assertThat(fingerprint).isEqualTo(
                            java.util.HexFormat.of().formatHex(receipt.getCommitFingerprint().toByteArray()));
                    if (attempts.incrementAndGet() == 1) throw new IllegalStateException("lost acknowledgement");
                    var vector = MetaCdcPartitionVector.from(Optional.of(enrollment(state)), Optional.of(receipt));
                    assertThat(vector.checkpoint().source()).isEqualTo(issued.physicalSource());
                    assertThat(vector.checkpoint().nextOffsets()).containsExactlyInAnyOrderEntriesOf(
                            Map.of(FIRST, 4L, SECOND, 6L));
                    assertThat(vector.checkpoint().initialPositions().get(FIRST).nextOffset()).isEqualTo(2L);
                });
        assertThatThrownBy(() -> writer.commit(entry)).hasMessage("lost acknowledgement");
        assertThat(journal.isCommitted(entry.queryId())).isTrue();
        journal.purge(entry.queryId());
        assertThat(journal.getEntry(entry.queryId())).isEmpty();
        var pool = Executors.newFixedThreadPool(2);
        var ready = new CountDownLatch(2);
        try {
            var call = (java.util.concurrent.Callable<Boolean>) () -> {
                ready.countDown();
                assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
                writer.commit(entry);
                return true;
            };
            var first = pool.submit(call);
            var second = pool.submit(call);
            assertThat(first.get(10, TimeUnit.SECONDS)).isTrue();
            assertThat(second.get(10, TimeUnit.SECONDS)).isTrue();
        } finally {
            pool.shutdownNow();
            assertThat(pool.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
        assertThat(published).hasValue(1);
        assertThat(attempts).hasValue(3);
    }

    @Test
    void duplicateUnknownOrRegressedPartitionsRejectTheWholeObservation() {
        var original = enrollment(stream());
        var valid = point(0, 4);
        for (var invalid : List.of(point(0, 5), point(1, 5), point(2, 9))) {
            var rows = StreamCommitProgress.newBuilder().addPoints(valid).addPoints(invalid).build();
            assertThatThrownBy(() -> MetaCdcPartitionVector.from(Optional.of(original), Optional.of(rows)))
                    .isInstanceOf(IllegalStateException.class);
        }
        var progress = Optional.of(StreamCommitProgress.newBuilder().addPoints(valid).build());
        assertThatThrownBy(() -> MetaCdcPartitionVector.from(Optional.empty(), progress))
                .isInstanceOf(IllegalStateException.class);
        var foreign = new CdcSourceInventory("kafka", "recreated-topic",
                List.of(new PartitionExtent("orders", 0, 0, 8), new PartitionExtent("orders", 1, 0, 8)));
        assertThatThrownBy(() -> MetaCdcPartitionVector.forObservedSource(
                "kafka", foreign, Optional.of(original), progress)).hasMessageContaining("physical source changed");
        assertThat(MetaCdcPartitionVector.from(Optional.of(original), Optional.empty()).checkpoint().nextOffsets())
                .containsExactlyInAnyOrderEntriesOf(Map.of(FIRST, 2L, SECOND, 6L));
    }

    private static StreamState stream() {
        return new StreamState("receipt-" + UUID.randomUUID(), "tenant", "checkpoint-" + UUID.randomUUID(),
                StreamLifecycleState.RUNNING, "fixture.schema.table", "kafka", Map.of("topic", "orders"),
                "debezium-json", Map.of(), "creator", "owner", 1L, 1, null,
                0L, 0L, 0L, null, Instant.EPOCH, Instant.EPOCH);
    }

    private static WriteCommitEntry intent(StreamState stream, List<CdcSourceCommitIdentity.OffsetRange> ranges) {
        var source = new CdcSourceCommitIdentity(stream.streamName(), stream.checkpointId(), ranges,
                Optional.empty(), Optional.empty(), Optional.of(CoordinatorWriteReceiptFixtures.fixtureSource(stream)));
        return CoordinatorWriteReceiptFixtures.cdcIntent(stream, source);
    }

}
