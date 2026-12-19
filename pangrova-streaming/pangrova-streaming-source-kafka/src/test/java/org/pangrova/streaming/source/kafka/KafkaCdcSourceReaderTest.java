package org.pangrova.streaming.source.kafka;

import org.pangrova.streaming.source.kafka.enums.InitialOffsetPolicy;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.pangrova.common.exception.SourceUnavailableException;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.api.source.CdcBufferBudget;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.source.CdcTraversedPosition;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual pinned Kafka SDK MockConsumer contract; the separate Testcontainers suite uses a broker. */
class KafkaCdcSourceReaderTest {
    private static final String TOPIC = "orders";
    private static final TopicPartition FIRST = new TopicPartition(TOPIC, 0);
    private static final TopicPartition SECOND = new TopicPartition(TOPIC, 1);
    private static final TopicPartitionOffset FIRST_OFFSET = new TopicPartitionOffset(TOPIC, 0);
    private static final TopicPartitionOffset SECOND_OFFSET = new TopicPartitionOffset(TOPIC, 1);

    @Test
    void clientNeverImplicitlyResetsKnownPositions() {
        var initial = Map.of(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        var props = KafkaCdcSourceReader.consumerProperties("local", "group", initial);
        assertThat(props.getProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG)).isEqualTo("none");
        assertThat(props.getProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG)).isEqualTo("false");
        assertThat(KafkaCdcSourceReader.initialPolicy(initial))
                .isEqualTo(InitialOffsetPolicy.EARLIEST);
        assertThat(KafkaCdcSourceReader.initialPolicy(Map.of()))
                .isEqualTo(InitialOffsetPolicy.LATEST);
    }

    @Test
    void admissionAndDataConsumerRequireCommittedTransactionVisibility() {
        var factory = new KafkaCdcSourceFactory();
        var required = Map.of("bootstrap.servers", "localhost:9092", "topic", TOPIC);
        factory.validate(required);
        factory.validateTaskSource(TOPIC, required);
        assertThat(KafkaCdcSourceReader.consumerProperties("local", "group", required))
                .containsEntry(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        var explicit = new java.util.HashMap<>(required);
        explicit.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        factory.validate(explicit);
        assertThat(KafkaCdcSourceReader.consumerProperties("local", "group", explicit))
                .containsEntry(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        explicit.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        assertThatThrownBy(() -> factory.validate(explicit))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("isolation.level");
        assertThatThrownBy(() -> KafkaCdcSourceReader.consumerProperties("local", "group", explicit))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("isolation.level");
    }

    @Test
    void firstReadChoosesOnlyExplicitInitialPolicy() {
        var earliest = consumer(3, 10);
        try (var reader = reader(earliest, InitialOffsetPolicy.EARLIEST)) {
            earliest.rebalance(List.of(FIRST, SECOND));
            assertThat(earliest.position(FIRST)).isEqualTo(3);
            assertThat(earliest.position(SECOND)).isZero();
        }
        var latest = consumer(3, 10);
        try (var reader = reader(latest, InitialOffsetPolicy.LATEST)) {
            latest.rebalance(List.of(FIRST, SECOND));
            assertThat(latest.position(FIRST)).isEqualTo(10);
            assertThat(latest.position(SECOND)).isEqualTo(10);
        }
        var none = consumer(3, 10);
        try (var reader = reader(none, InitialOffsetPolicy.NONE)) {
            assertThatThrownBy(() -> none.rebalance(List.of(FIRST)))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("No initial Kafka offset");
        }
    }

    @Test
    void existingGroupReceiptNeverFallsBackToInitialPolicy() {
        var valid = consumer(3, 10);
        try (var reader = reader(valid, InitialOffsetPolicy.LATEST)) {
            valid.commitSync(Map.of(FIRST, new OffsetAndMetadata(6)));
            valid.rebalance(List.of(FIRST));
            assertThat(valid.position(FIRST)).isEqualTo(6);
        }
        var expired = consumer(5, 10);
        try (var reader = reader(expired, InitialOffsetPolicy.EARLIEST)) {
            expired.commitSync(Map.of(FIRST, new OffsetAndMetadata(2)));
            assertThatThrownBy(() -> expired.rebalance(List.of(FIRST)))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("history has expired");
            assertThatThrownBy(() -> reader.pollBatch(10, Duration.ZERO))
                    .isInstanceOf(SourceUnavailableException.class)
                    .hasMessageContaining("initial subscription position");
        }
    }

    @Test
    void positiveInitialObservationDoesNotConsumeOrResetAnExistingCheckpoint() {
        var consumer = consumer(3, 10);
        try (var reader = reader(consumer, InitialOffsetPolicy.EARLIEST)) {
            assertThat(reader.initialPositions(List.of(FIRST_OFFSET, SECOND_OFFSET)))
                    .containsExactlyInAnyOrderEntriesOf(Map.of(
                            FIRST_OFFSET, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 3, 10, 3),
                            SECOND_OFFSET, new CdcInitialPosition(CdcInitialPositionOrigin.EARLIEST, 0, 10, 0)));
            assertThat(consumer.assignment()).isEmpty();
            assertThat(consumer.subscription()).containsExactly(TOPIC);
            // The SDK MockConsumer returns a synthetic zero for unassigned committed entries.
            // Establish the actual test assignment before asserting its committed offset behavior.
            consumer.rebalance(List.of(FIRST, SECOND));
            consumer.commitSync(Map.of(FIRST, new OffsetAndMetadata(6)));
            assertThat(reader.initialPositions(List.of(FIRST_OFFSET))).containsExactlyEntriesOf(Map.of(
                    FIRST_OFFSET, new CdcInitialPosition(CdcInitialPositionOrigin.GROUP_COMMITTED, 3, 10, 6)));
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 6L));
            assertThatThrownBy(() -> reader.initialPositions(List.of(FIRST_OFFSET)))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("explicit checkpoint");
            assertThat(consumer.position(FIRST)).isEqualTo(6);
        }
        var latest = consumer(3, 10);
        try (var reader = reader(latest, InitialOffsetPolicy.LATEST)) {
            assertThat(reader.initialPositions(List.of(FIRST_OFFSET))).containsExactlyEntriesOf(Map.of(
                    FIRST_OFFSET, new CdcInitialPosition(CdcInitialPositionOrigin.LATEST, 3, 10, 10)));
            latest.rebalance(List.of(FIRST));
            latest.commitSync(Map.of(FIRST, new OffsetAndMetadata(2)));
            assertThatThrownBy(() -> reader.initialPositions(List.of(FIRST_OFFSET)))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("history has expired");
        }
    }

    @Test
    void exactCheckpointAssignmentDoesNotUseGroupOrOtherPartitions() {
        var consumer = consumer(0, 10);
        try (var reader = reader(consumer, InitialOffsetPolicy.LATEST)) {
            consumer.commitSync(Map.of(FIRST, new OffsetAndMetadata(9), SECOND, new OffsetAndMetadata(9)));
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 2L));
            assertThat(consumer.subscription()).isEmpty();
            assertThat(consumer.assignment()).containsExactly(FIRST);
            assertThat(consumer.position(FIRST)).isEqualTo(2);
            consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 3, new byte[]{1}, new byte[]{2}));
            assertThat(reader.pollBatch(10, Duration.ZERO)).extracting(SourceRecord::offset).containsExactly(3L);
            // A subsequent bounded task owns a different partition, not an inherited group assignment.
            reader.seekToOffsets(Map.of(SECOND_OFFSET, 4L));
            assertThat(consumer.assignment()).containsExactly(SECOND);
            assertThat(consumer.position(SECOND)).isEqualTo(4);
        }
    }

    @Test
    void completedPartitionsStopConsumingTheSharedPollBudgetUntilNextExactSeek() {
        var consumer = consumer(0, 10);
        try (var reader = reader(consumer, InitialOffsetPolicy.EARLIEST)) {
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 0L, SECOND_OFFSET, 0L));
            consumer.addRecord(record(0));
            assertThat(reader.pollBatch(1, Duration.ZERO)).extracting(SourceRecord::offset).containsExactly(0L);
            reader.pauseCompletedPartitions(List.of(FIRST_OFFSET));

            // The real SDK consumer must not hand the now irrelevant records to the Worker.
            consumer.addRecord(record(1));
            consumer.addRecord(record(2));
            consumer.addRecord(new ConsumerRecord<>(TOPIC, 1, 0L, new byte[]{1}, new byte[]{2}));
            assertThat(reader.pollBatch(1, Duration.ZERO)).extracting(SourceRecord::partition).containsExactly(1);
            assertThat(consumer.assignment()).containsExactlyInAnyOrder(FIRST, SECOND);
            assertThat(consumer.paused()).containsExactly(FIRST);
            assertThat(consumer.position(FIRST)).isEqualTo(1);
            assertThat(reader.traversedPositions(List.of(SECOND_OFFSET))).containsExactlyEntriesOf(Map.of(
                    SECOND_OFFSET, new CdcTraversedPosition(0, 1, 0, 10)));

            reader.seekToOffsets(Map.of(FIRST_OFFSET, 1L, SECOND_OFFSET, 1L));
            assertThat(consumer.paused()).isEmpty();
            assertThat(consumer.position(FIRST)).isEqualTo(1);
        }
    }

    @Test
    void compactedInteriorHolesAndTruncatedPollSeekBackRemainValid() {
        var consumer = consumer(0, 10);
        try (var reader = reader(consumer, InitialOffsetPolicy.EARLIEST)) {
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 1L));
            consumer.addRecord(record(3));
            consumer.addRecord(record(5));
            assertThat(reader.pollBatch(1, Duration.ZERO)).extracting(SourceRecord::offset).containsExactly(3L);
            assertThat(consumer.position(FIRST)).isEqualTo(4);
            assertThat(reader.traversedPositions(List.of(FIRST_OFFSET))).containsExactlyEntriesOf(Map.of(
                    FIRST_OFFSET, new CdcTraversedPosition(1, 4, 0, 10)));
            assertThat(reader.traversedPositions(List.of(FIRST_OFFSET))).isEmpty();
            // Kafka refetches the unconsumed record; MockConsumer's in-memory queue is supplied again.
            consumer.addRecord(record(5));
            assertThat(reader.pollBatch(1, Duration.ZERO)).extracting(SourceRecord::offset).containsExactly(5L);
            assertThat(consumer.position(FIRST)).isEqualTo(6);
            assertThat(reader.traversedPositions(List.of(FIRST_OFFSET))).containsExactlyEntriesOf(Map.of(
                    FIRST_OFFSET, new CdcTraversedPosition(4, 6, 0, 10)));
        }
    }

    @Test
    void ordinaryLargeRecordsUseBoundedDeliveryPagesWithoutSkippingOffsets() {
        var consumer = consumer(0, 10);
        var budget = new CdcBufferBudget(96 * 1024L, 128 * 1024L);
        var props = KafkaCdcSourceReader.consumerProperties("local", "group", Map.of(
                ConsumerConfig.FETCH_MAX_BYTES_CONFIG, "1000000",
                ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "65536"), budget);
        assertThat(props.getProperty(ConsumerConfig.FETCH_MAX_BYTES_CONFIG))
                .isEqualTo(Long.toString(budget.payloadBytes()));
        assertThat(props.getProperty(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG)).isEqualTo("65536");

        byte[] payload = "normal-picture-feature".repeat(3000).getBytes(java.nio.charset.StandardCharsets.UTF_8);
        try (var reader = reader(consumer, InitialOffsetPolicy.EARLIEST)) {
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 0L));
            var first = new ConsumerRecord<>(TOPIC, 0, 0L, new byte[]{1}, payload);
            var second = new ConsumerRecord<>(TOPIC, 0, 1L, new byte[]{2}, payload);
            consumer.addRecord(first);
            consumer.addRecord(second);
            var firstPage = reader.pollBatch(10, budget.payloadBytes(), Duration.ZERO);
            assertThat(firstPage).singleElement().satisfies(record -> {
                assertThat(record.offset()).isZero();
                assertThat(record.value()).isEqualTo(payload);
                assertThat(record.payloadBytes()).isEqualTo(payload.length + 1L);
            });
            assertThat(consumer.position(FIRST)).isOne();
            assertThat(reader.traversedPositions(List.of(FIRST_OFFSET))).containsExactlyEntriesOf(Map.of(
                    FIRST_OFFSET, new CdcTraversedPosition(0, 1, 0, 10)));

            // The SDK's MockConsumer has no broker refetch; replay its original unconsumed record.
            consumer.addRecord(second);
            assertThat(reader.pollBatch(10, budget.payloadBytes(), Duration.ZERO))
                    .extracting(SourceRecord::offset).containsExactly(1L);
            assertThat(reader.traversedPositions(List.of(FIRST_OFFSET))).containsExactlyEntriesOf(Map.of(
                    FIRST_OFFSET, new CdcTraversedPosition(1, 2, 0, 10)));
        }
    }

    @Test
    void emptyPollUsesActualPositionAndNeverTheLogEnd() {
        var consumer = consumer(0, 10);
        try (var reader = reader(consumer, InitialOffsetPolicy.EARLIEST)) {
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 2L));
            assertThat(reader.traversedPositions(List.of(FIRST_OFFSET))).isEmpty();
            assertThat(reader.pollBatch(10, Duration.ZERO)).isEmpty();
            assertThat(reader.traversedPositions(List.of(FIRST_OFFSET))).containsExactlyEntriesOf(Map.of(
                    FIRST_OFFSET, new CdcTraversedPosition(2, 2, 0, 10)));
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 4L));
            assertThat(reader.traversedPositions(List.of(FIRST_OFFSET))).isEmpty();
        }
    }

    @Test
    void retentionOrTruncationBetweenPollAndTraversalInvalidatesTheProof() {
        var consumer = consumer(0, 10);
        try (var reader = reader(consumer, InitialOffsetPolicy.EARLIEST)) {
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 2L));
            consumer.addRecord(record(3));
            assertThat(reader.pollBatch(10, Duration.ZERO)).hasSize(1);
            consumer.updateBeginningOffsets(Map.of(FIRST, 3L));
            assertThatThrownBy(() -> reader.traversedPositions(List.of(FIRST_OFFSET)))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("changed during traversal");
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 4L));
            assertThat(reader.pollBatch(10, Duration.ZERO)).isEmpty();
            consumer.updateEndOffsets(Map.of(FIRST, 9L));
            assertThatThrownBy(() -> reader.traversedPositions(List.of(FIRST_OFFSET)))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("changed during traversal");
        }
    }

    @Test
    void expiredTruncatedOrUnknownCheckpointFailsWithoutSubscriptionFallback() {
        var consumer = consumer(3, 10);
        try (var reader = reader(consumer, InitialOffsetPolicy.EARLIEST)) {
            assertThatThrownBy(() -> reader.seekToOffsets(Map.of(FIRST_OFFSET, 2L)))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("history has expired");
            assertThatThrownBy(() -> reader.pollBatch(10, Duration.ZERO))
                    .isInstanceOf(SourceUnavailableException.class)
                    .hasMessageContaining("assignment is not established");
            assertThatThrownBy(() -> reader.seekToOffsets(Map.of(FIRST_OFFSET, 11L)))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("beyond the current log end");
            var unknown = new TopicPartitionOffset(TOPIC, 2);
            assertThatThrownBy(() -> reader.seekToOffsets(Map.of(FIRST_OFFSET, 3L, unknown, 0L)))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("bounds are unavailable");
            assertThat(consumer.assignment()).isEmpty();
        }
    }

    @Test
    void retentionOrTruncationAfterExplicitSeekCannotBeAcknowledgedAsAnInteriorHole() {
        var consumer = consumer(0, 10);
        try (var reader = reader(consumer, InitialOffsetPolicy.EARLIEST)) {
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 2L));
            consumer.updateBeginningOffsets(Map.of(FIRST, 4L));
            assertThatThrownBy(() -> reader.pollBatch(10, Duration.ZERO))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("history has expired");
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 8L));
            consumer.updateEndOffsets(Map.of(FIRST, 6L));
            assertThatThrownBy(() -> reader.pollBatch(10, Duration.ZERO))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("beyond the current log end");
        }
    }

    @Test
    void actualSdkOutOfRangeDuringPollFailsUntilNewExactSeek() {
        var consumer = consumer(0, 10);
        try (var reader = reader(consumer, InitialOffsetPolicy.LATEST)) {
            reader.seekToOffsets(Map.of(FIRST_OFFSET, 2L));
            consumer.setPollException(new OffsetOutOfRangeException(Map.of(FIRST, 2L)));
            assertThatThrownBy(() -> reader.pollBatch(10, Duration.ZERO))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("no longer covers");
            assertThatThrownBy(() -> reader.pollBatch(10, Duration.ZERO))
                    .isInstanceOf(SourceUnavailableException.class)
                    .hasMessageContaining("assignment is not established");
        }
    }

    private static KafkaCdcSourceReader reader(MockConsumer<byte[], byte[]> mock,
            InitialOffsetPolicy initial) {
        return new KafkaCdcSourceReader(TOPIC, initial, mock);
    }

    private static MockConsumer<byte[], byte[]> consumer(long firstBeginning, long firstEnd) {
        var mock = new MockConsumer<byte[], byte[]>(OffsetResetStrategy.NONE);
        mock.updateBeginningOffsets(Map.of(FIRST, firstBeginning, SECOND, 0L));
        mock.updateEndOffsets(Map.of(FIRST, firstEnd, SECOND, 10L));
        return mock;
    }

    private static ConsumerRecord<byte[], byte[]> record(long offset) {
        return new ConsumerRecord<>(TOPIC, 0, offset, new byte[]{1}, new byte[]{2});
    }
}
