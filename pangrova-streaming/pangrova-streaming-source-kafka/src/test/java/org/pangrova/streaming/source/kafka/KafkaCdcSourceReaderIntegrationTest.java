package org.pangrova.streaming.source.kafka;

import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.api.source.CdcBufferBudget;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.source.CdcTraversedPosition;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.RecordsToDelete;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.pangrova.common.exception.SourceUnavailableException;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Integration test verifying Kafka offset seek-back on truncation.
 *
 * <p>When maxRecords is less than the number of records returned by poll(),
 * the consumer must seek back so that truncated records are not lost and
 * are delivered on subsequent polls.</p>
 */
@Testcontainers
class KafkaCdcSourceReaderIntegrationTest extends ContainerTestBase {

    private String topic;
    private String groupId;

    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"))
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1");

    private KafkaCdcSourceReader reader;
    private KafkaProducer<byte[], byte[]> producer;

    @BeforeEach
    void setUp() throws Exception {
        topic = "seek-back-" + UUID.randomUUID();
        groupId = "recovery-" + UUID.randomUUID();
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1)))
                    .all().get(30, TimeUnit.SECONDS);
        }
        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        producer = new KafkaProducer<>(producerProps);

        Map<String, String> extraConfig = new HashMap<>();
        extraConfig.put("auto.offset.reset", "earliest");
        reader = new KafkaCdcSourceReader(
                KAFKA.getBootstrapServers(), topic, groupId, extraConfig);
    }

    @AfterEach
    void tearDown() {
        if (reader != null) {
            reader.close();
        }
        if (producer != null) {
            producer.close();
        }
    }

    @Test
    void exposesTheExactSubscribedPartitionInventory() {
        assertThat(reader.partitions()).containsExactly(
                new TopicPartitionOffset(topic, 0),
                new TopicPartitionOffset(topic, 1));
    }

    @Test
    void actualPhysicalInventoryIsStableAcrossWritesAndPartitionGrowth() throws Exception {
        var first = observeInventory();
        assertThat(first.partitions()).containsExactly(
                new CdcSourceInventory.PartitionExtent(topic, 0, 0, 0),
                new CdcSourceInventory.PartitionExtent(topic, 1, 0, 0));
        for (int index = 0; index < 3; index++) {
            producer.send(new ProducerRecord<>(topic, 0, null, new byte[]{(byte) index}))
                    .get(30, TimeUnit.SECONDS);
        }
        var written = observeInventory();
        assertThat(written.incarnation()).isEqualTo(first.incarnation());
        assertThat(written.partitions()).containsExactly(
                new CdcSourceInventory.PartitionExtent(topic, 0, 0, 3),
                new CdcSourceInventory.PartitionExtent(topic, 1, 0, 0));
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createPartitions(Map.of(topic, NewPartitions.increaseTo(3))).all().get(30, TimeUnit.SECONDS);
        }
        var expanded = observeInventory();
        assertThat(expanded.incarnation()).isEqualTo(first.incarnation());
        assertThat(expanded.partitions()).containsExactly(
                new CdcSourceInventory.PartitionExtent(topic, 0, 0, 3),
                new CdcSourceInventory.PartitionExtent(topic, 1, 0, 0),
                new CdcSourceInventory.PartitionExtent(topic, 2, 0, 0));
        assertThat(first.sameMembership(expanded)).isFalse();
    }

    @Test
    void recreatedFixtureTopicWithIdenticalOffsetsHasADifferentPhysicalIncarnation() throws Exception {
        var before = observeInventory();
        reader.close();
        reader = null;
        producer.close();
        producer = null;
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.deleteTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (true) {
                try {
                    admin.describeTopics(List.of(topic)).all().get(10, TimeUnit.SECONDS);
                } catch (ExecutionException absent) {
                    if (absent.getCause() instanceof UnknownTopicOrPartitionException) {
                        break;
                    }
                    throw absent;
                }
                if (System.nanoTime() >= deadline) {
                    throw new AssertionError("Deleted fixture topic is still described by its broker");
                }
            }
            // The controller releases a deleted topic name asynchronously after the brokers stop
            // describing it, so the recreate only succeeds once the name itself is free again.
            while (true) {
                try {
                    admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1))).all().get(30, TimeUnit.SECONDS);
                    break;
                } catch (ExecutionException notYetReleased) {
                    if (!(notYetReleased.getCause() instanceof TopicExistsException)
                            || System.nanoTime() >= deadline) {
                        throw notYetReleased;
                    }
                }
            }
        }
        var after = observeInventory();
        assertThat(after.partitions()).isEqualTo(before.partitions());
        assertThat(after.incarnation()).isNotEqualTo(before.incarnation());
    }

    @Test
    void actualDataReaderNeverCreatesAMissingFixtureTopic() throws Exception {
        String missing = "missing-inventory-" + UUID.randomUUID();
        var properties = Map.of("bootstrap.servers", KAFKA.getBootstrapServers(), "topic", missing,
                "group.id", groupId, "allow.auto.create.topics", "true");
        try (var missingReader = new KafkaCdcSourceFactory().open("fixture-checkpoint", properties)) {
            assertThatThrownBy(missingReader::exactInventory).isInstanceOf(SourceUnavailableException.class);
        }
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            assertThat(admin.listTopics().names().get(10, TimeUnit.SECONDS)).doesNotContain(missing);
        }
    }

    private CdcSourceInventory observeInventory() {
        try (var dataReader = new KafkaCdcSourceFactory().open("fixture-checkpoint", Map.of(
                "bootstrap.servers", KAFKA.getBootstrapServers(), "topic", topic,
                "group.id", groupId, "auto.offset.reset", "earliest"))) {
            return dataReader.exactInventory().orElseThrow();
        }
    }

    @Test
    void realBrokerDeliversLargeRecordsWithinBytePagesWithoutLosingTheTail() throws Exception {
        var budget = new CdcBufferBudget(96 * 1024L, 128 * 1024L);
        byte[] payload = "normal-feature-record".repeat(3000).getBytes(StandardCharsets.UTF_8);
        for (int index = 0; index < 3; index++) {
            producer.send(new ProducerRecord<>(topic, 0, new byte[]{(byte) index}, payload))
                    .get(30, TimeUnit.SECONDS);
        }
        var partition = new TopicPartitionOffset(topic, 0);
        try (var bounded = new KafkaCdcSourceFactory().open("bounded-checkpoint", Map.of(
                "bootstrap.servers", KAFKA.getBootstrapServers(), "topic", topic,
                "group.id", groupId + "-bounded", "auto.offset.reset", "earliest"), budget)) {
            bounded.seekToOffsets(Map.of(partition, 0L));
            var received = new ArrayList<Long>();
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (received.size() < 3 && System.nanoTime() < deadline) {
                var page = bounded.pollBatch(10, budget.payloadBytes(), Duration.ofSeconds(1));
                assertThat(page.stream().mapToLong(SourceRecord::payloadBytes).sum()).isLessThanOrEqualTo(
                        budget.payloadBytes());
                for (var record : page) {
                    assertThat(record.value()).isEqualTo(payload);
                    received.add(record.offset());
                }
                bounded.traversedPositions(List.of(partition));
            }
            assertThat(received).containsExactly(0L, 1L, 2L);
        }
    }

    @Test
    void truncatedRecordsAreNotLost() {
        assertThat(reader.currentLag()).isEmpty();
        int totalRecords = 10;
        int maxRecordsPerPoll = 5;

        for (int i = 0; i < totalRecords; i++) {
            byte[] value = ("record-" + i).getBytes(StandardCharsets.UTF_8);
            producer.send(new ProducerRecord<>(topic, value));
        }
        producer.flush();

        List<SourceRecord> allConsumed = new ArrayList<>();
        int maxAttempts = 20;
        int attempts = 0;

        while (allConsumed.size() < totalRecords && attempts < maxAttempts) {
            List<SourceRecord> batch = reader.pollBatch(maxRecordsPerPoll, Duration.ofSeconds(5));
            if (!batch.isEmpty()) {
                allConsumed.addAll(batch);
                Map<TopicPartitionOffset, Long> offsets = extractMaxOffsets(batch);
                reader.commitOffsets(offsets);
            }
            attempts++;
        }

        assertThat(allConsumed)
                .as("All %d records should be consumed across multiple polls with maxRecords=%d",
                        totalRecords, maxRecordsPerPoll)
                .hasSize(totalRecords);

        assertThat(reader.currentLag()).hasValue(0L);
        List<String> values = allConsumed.stream()
                .map(r -> new String(r.value(), StandardCharsets.UTF_8))
                .toList();
        for (int i = 0; i < totalRecords; i++) {
            assertThat(values).contains("record-" + i);
        }
    }

    @Test
    void restartCheckpointsOverrideKafkaOffsetsBeforeFirstAssignment() throws Exception {
        for (int partition = 0; partition < 2; partition++) {
            for (int offset = 0; offset < 5; offset++) {
                producer.send(new ProducerRecord<>(topic, partition, null,
                        (partition + ":" + offset).getBytes(StandardCharsets.UTF_8)))
                        .get(30, TimeUnit.SECONDS);
            }
        }
        List<SourceRecord> original = pollAtLeast(10, 10);
        assertThat(original).hasSize(10);
        reader.commitOffsets(extractMaxOffsets(original));
        reader.close();
        reader = new KafkaCdcSourceReader(KAFKA.getBootstrapServers(), topic, groupId,
                Map.of("auto.offset.reset", "earliest"));

        // This is the production startup order: JDBC recovery precedes the first poll.
        reader.seekToOffsets(Map.of(new TopicPartitionOffset(topic, 0), 2L,
                new TopicPartitionOffset(topic, 1), 4L));

        assertThat(pollAtLeast(4, 10).stream().map(record -> record.partition() + ":" + record.offset()))
                .containsExactlyInAnyOrder("0:2", "0:3", "0:4", "1:4");
    }

    @Test
    void explicitSeekAlsoAppliesToAlreadyAssignedPartitions() throws Exception {
        for (int offset = 0; offset < 5; offset++) {
            producer.send(new ProducerRecord<>(topic, 0, null, new byte[] {(byte) offset}))
                    .get(30, TimeUnit.SECONDS);
        }
        assertThat(pollAtLeast(2, 2)).hasSize(2);

        reader.seekToOffsets(Map.of(new TopicPartitionOffset(topic, 0), 4L));

        assertThat(pollAtLeast(1, 10)).extracting(SourceRecord::offset).containsExactly(4L);
    }

    @Test
    void unassignedInitialObserverUsesTheActualGroupReceipt() throws Exception {
        for (int offset = 0; offset < 5; offset++) {
            producer.send(new ProducerRecord<>(topic, 0, null, new byte[]{(byte) offset}))
                    .get(30, TimeUnit.SECONDS);
        }
        var partition = new TopicPartitionOffset(topic, 0);
        reader.seekToOffsets(Map.of(partition, 0L));
        assertThat(pollAtLeast(2, 2)).hasSize(2);
        reader.commitOffsets(Map.of(partition, 2L));
        reader.close();
        reader = new KafkaCdcSourceReader(KAFKA.getBootstrapServers(), topic, groupId,
                Map.of("auto.offset.reset", "latest"));
        assertThat(reader.initialPositions(List.of(partition))).containsExactlyEntriesOf(Map.of(
                partition, new CdcInitialPosition(CdcInitialPositionOrigin.GROUP_COMMITTED, 0, 5, 2)));
        reader.seekToOffsets(Map.of(partition, 2L));
        assertThat(pollAtLeast(3, 10)).extracting(SourceRecord::offset).containsExactly(2L, 3L, 4L);
    }

    @Test
    void defaultReaderExcludesOpenTransactionsAndTraversesAbortedTail() throws Exception {
        Map<String, Object> transactional = Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName(),
                ProducerConfig.TRANSACTIONAL_ID_CONFIG, "cdc-abort-" + UUID.randomUUID());
        var key = new TopicPartitionOffset(topic, 0);
        try (var transaction = new KafkaProducer<byte[], byte[]>(transactional)) {
            transaction.initTransactions();
            transaction.beginTransaction();
            for (int i = 0; i < 3; i++) {
                transaction.send(new ProducerRecord<>(topic, 0, null, new byte[]{(byte) i}))
                        .get(30, TimeUnit.SECONDS);
            }
            // Acknowledged writes are not yet a usable checkpoint while their transaction is open.
            assertThat(reader.endOffsets(List.of(key)).get(key)).isZero();
            transaction.abortTransaction();
        }
        long end = reader.endOffsets(List.of(key)).get(key);
        assertThat(end).isGreaterThan(0L);
        reader.seekToOffsets(Map.of(key, 0L));
        long traversed = 0L;
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (traversed < end && System.nanoTime() < deadline) {
            assertThat(reader.pollBatch(10, Duration.ofSeconds(1))).isEmpty();
            CdcTraversedPosition proof = reader.traversedPositions(List.of(key)).get(key);
            assertThat(proof.fromOffset()).isEqualTo(traversed);
            traversed = proof.nextOffset();
            assertThat(proof.endOffset()).isGreaterThanOrEqualTo(end);
        }
        assertThat(traversed).isEqualTo(end);
    }

    @Test
    void explicitCheckpointCannotResetAfterRealBrokerRetention() throws Exception {
        for (int offset = 0; offset < 6; offset++) {
            producer.send(new ProducerRecord<>(topic, 0, null, new byte[]{(byte) offset}))
                    .get(30, TimeUnit.SECONDS);
        }
        reader.seekToOffsets(Map.of(new TopicPartitionOffset(topic, 0), 1L));
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            var partition = new TopicPartition(topic, 0);
            var deleted = admin.deleteRecords(Map.of(partition, RecordsToDelete.beforeOffset(3L)))
                    .lowWatermarks().get(partition).get(30, TimeUnit.SECONDS);
            assertThat(deleted.lowWatermark()).isGreaterThanOrEqualTo(3L);
        }
        assertThatThrownBy(() -> reader.pollBatch(10, Duration.ofSeconds(1)))
                .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("history has expired");
        assertThatThrownBy(() -> reader.seekToOffsets(Map.of(new TopicPartitionOffset(topic, 0), 1L)))
                .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("history has expired");
        reader.seekToOffsets(Map.of(new TopicPartitionOffset(topic, 0), 3L));
        assertThat(pollAtLeast(3, 10)).allSatisfy(record -> assertThat(record.partition()).isZero())
                .extracting(SourceRecord::offset).containsExactly(3L, 4L, 5L);
    }

    @Test
    void explicitWorkerSubsetNeverConsumesOtherPartitions() throws Exception {
        for (int partition = 0; partition < 2; partition++) {
            producer.send(new ProducerRecord<>(topic, partition, null, new byte[]{(byte) partition}))
                    .get(30, TimeUnit.SECONDS);
        }
        reader.seekToOffsets(Map.of(new TopicPartitionOffset(topic, 1), 0L));
        assertThat(pollAtLeast(1, 10)).singleElement()
                .satisfies(record -> assertThat(record.partition()).isEqualTo(1));
        assertThat(reader.pollBatch(10, Duration.ofSeconds(1))).isEmpty();
    }

    @Test
    void pausedCompletedPartitionKeepsItsAssignmentWithoutConsumingTheNextPollBudget() throws Exception {
        for (int offset = 0; offset < 32; offset++) {
            producer.send(new ProducerRecord<>(topic, 0, null, new byte[]{(byte) offset}))
                    .get(30, TimeUnit.SECONDS);
        }
        var first = new TopicPartitionOffset(topic, 0);
        var second = new TopicPartitionOffset(topic, 1);
        reader.seekToOffsets(Map.of(first, 0L, second, 0L));
        assertThat(pollAtLeast(1, 1)).singleElement().satisfies(record -> {
            assertThat(record.partition()).isZero();
            assertThat(record.offset()).isZero();
        });
        reader.pauseCompletedPartitions(List.of(first));
        producer.send(new ProducerRecord<>(topic, 1, null, new byte[]{1})).get(30, TimeUnit.SECONDS);
        assertThat(pollAtLeast(1, 1)).singleElement().satisfies(record -> {
            assertThat(record.partition()).isEqualTo(1);
            assertThat(record.offset()).isZero();
        });
        assertThat(reader.endOffsets(List.of(first, second)))
                .containsExactlyInAnyOrderEntriesOf(Map.of(first, 32L, second, 1L));
        reader.seekToOffsets(Map.of(first, 1L, second, 1L));
        assertThat(pollAtLeast(1, 1)).singleElement().satisfies(record -> {
            assertThat(record.partition()).isZero();
            assertThat(record.offset()).isEqualTo(1);
        });
    }

    @Test
    void recoveryCannotSilentlyQueueOffsetsForAnotherTopic() {
        assertThatThrownBy(() -> reader.seekToOffsets(Map.of(new TopicPartitionOffset("other", 0), 1L)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> reader.seekToOffsets(Map.of(new TopicPartitionOffset(topic, 0), -1L)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    private List<SourceRecord> pollAtLeast(int count, int maxBatchSize) {
        var records = new ArrayList<SourceRecord>();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (records.size() < count && System.nanoTime() < deadline) {
            records.addAll(reader.pollBatch(maxBatchSize, Duration.ofSeconds(1)));
        }
        return records;
    }

    private Map<TopicPartitionOffset, Long> extractMaxOffsets(List<SourceRecord> batch) {
        Map<TopicPartitionOffset, Long> offsets = new HashMap<>();
        for (SourceRecord record : batch) {
            TopicPartitionOffset key = new TopicPartitionOffset(record.topic(), record.partition());
            offsets.merge(key, record.offset() + 1, Math::max);
        }
        return offsets;
    }
}
