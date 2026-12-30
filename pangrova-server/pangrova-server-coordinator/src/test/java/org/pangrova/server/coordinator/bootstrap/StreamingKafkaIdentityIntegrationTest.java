package org.pangrova.server.coordinator.bootstrap;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.coordinator.streaming.CdcTaskPlanner;
import org.pangrova.coordinator.streaming.MetaCdcPartitionVector;
import org.pangrova.protocol.meta.v1.StreamEnrollment;
import org.pangrova.streaming.api.enums.StreamLifecycleState;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@Testcontainers
class StreamingKafkaIdentityIntegrationTest extends ContainerTestBase {
    @Container
    private static final KafkaContainer KAFKA = new KafkaContainer(
            DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @Test
    void sameNameNewCreationDoesNotInheritThePreviousKafkaConsumerGroupOffsets() throws Exception {
        verifyDistinctCreation(KAFKA.getBootstrapServers());
    }

    static void verifyDistinctCreation(String bootstrap) throws Exception {
        String topic = "identity-" + UUID.randomUUID();
        createTopic(bootstrap, topic);
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap,
                "key.serializer", ByteArraySerializer.class.getName(),
                "value.serializer", ByteArraySerializer.class.getName()))) {
            for (int i = 0; i < 5; i++) {
                producer.send(new ProducerRecord<>(topic, new byte[] {(byte) i})).get(30, TimeUnit.SECONDS);
            }
        }
        var original = state(bootstrap, topic);
        try (var reader = CdcSourceRegistry.discover(StreamingKafkaIdentityIntegrationTest.class.getClassLoader()).open(original)) {
            var records = consume(reader, 5);
            assertThat(records).hasSize(5);
            Map<TopicPartitionOffset, Long> offsets = new HashMap<>();
            for (var record : records) {
                offsets.merge(new TopicPartitionOffset(record.topic(), record.partition()),
                        record.offset() + 1, Math::max);
            }
            reader.commitOffsets(offsets);
        }
        var replacement = state(bootstrap, topic);
        assertThat(replacement.streamName()).isEqualTo(original.streamName());
        assertThat(replacement.checkpointId()).isNotEqualTo(original.checkpointId());
        try (var reader = CdcSourceRegistry.discover(StreamingKafkaIdentityIntegrationTest.class.getClassLoader()).open(replacement)) {
            assertThat(consume(reader, 5)).extracting(SourceRecord::offset).containsExactly(0L, 1L, 2L, 3L, 4L);
        }
    }

    @Test
    void latestFirstPositionIsFrozenEvenWhenTheStreamIsInitiallyIdle() throws Exception {
        verifyIdleInitialPosition(KAFKA.getBootstrapServers());
    }

    static void verifyIdleInitialPosition(String bootstrap) throws Exception {
        String topic = "initial-" + UUID.randomUUID();
        createTopic(bootstrap, topic);
        var state = state(bootstrap, topic).toBuilder().streamName(topic)
                .sourceProperties(Map.of("bootstrap.servers", bootstrap, "topic", topic,
                        "auto.offset.reset", "latest")).build();
        var registry = CdcSourceRegistry.discover(StreamingKafkaIdentityIntegrationTest.class.getClassLoader());
        var partition = new TopicPartitionOffset(topic, 0);
        produce(bootstrap, topic, 3);
        byte[] stored;
        try (var reader = registry.open(state)) {
            var initial = observe(state, reader, Optional.empty());
            var observed = CdcTaskPlanner.SourceOffsets.observe(reader);
            var frozen = positions(observed, initial);
            assertThat(frozen).containsExactlyEntriesOf(Map.of(partition, 3L));
            assertThat(observed.isIdle(frozen)).isTrue();
            stored = initial.toByteArray();
        }
        produce(bootstrap, topic, 2);
        try (var reader = registry.open(state)) {
            var initial = StreamEnrollment.parseFrom(stored);
            var recovered = observe(state, reader, Optional.of(initial));
            assertThat(recovered).isEqualTo(initial);
            var observed = CdcTaskPlanner.SourceOffsets.observe(reader);
            var frozen = positions(observed, recovered);
            assertThat(frozen).containsExactlyEntriesOf(Map.of(partition, 3L));
            assertThat(observed.isIdle(frozen)).isFalse();
            reader.seekToOffsets(frozen);
            assertThat(consume(reader, 2)).extracting(SourceRecord::offset).containsExactly(3L, 4L);
        }
    }

    private static StreamEnrollment observe(StreamState state, CdcSourceReader reader,
            Optional<StreamEnrollment> prior) {
        return MetaStreamDiscovery.observe(reader, state.sourceProvider(), prior, Optional.empty(),
                () -> assertThat(state.lifecycleState()).isEqualTo(StreamLifecycleState.RUNNING));
    }

    private static Map<TopicPartitionOffset, Long> positions(CdcTaskPlanner.SourceOffsets observation,
            StreamEnrollment frozen) {
        return MetaCdcPartitionVector.forObservedSource("kafka", observation.inventory(),
                Optional.of(frozen), Optional.empty()).checkpoint().nextOffsets();
    }

    @Test
    void canalInsertAndUpdateShareTheOriginalFrozenKafkaRange() throws Exception {
        String bootstrap = KAFKA.getBootstrapServers();
        String topic = "publication-" + UUID.randomUUID();
        createTopic(bootstrap, topic);
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap,
                "key.serializer", ByteArraySerializer.class.getName(),
                "value.serializer", ByteArraySerializer.class.getName()))) {
            for (String row : List.of("""
                    {"type":"INSERT","database":"raw","table":"events","es":1700000000000,
                     "data":[{"id":4,"region":"z","value":10}]}
                    """, """
                    {"type":"UPDATE","database":"raw","table":"events","es":1700000001000,
                     "data":[{"id":2,"region":"q","value":9}],"old":[{"region":"x","value":8}]}
                    """)) {
                producer.send(new ProducerRecord<>(topic, 0, null, row.getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                        .get(30, TimeUnit.SECONDS);
            }
        }
        var current = state(bootstrap, topic).toBuilder().sourceFormat("canal-json").build();
        var partition = new TopicPartitionOffset(topic, 0);
        var registry = CdcSourceRegistry.discover(StreamingKafkaIdentityIntegrationTest.class.getClassLoader());
        try (var reader = registry.open(current)) {
            var observed = CdcTaskPlanner.SourceOffsets.observe(reader);
            var frozen = observe(current, reader, Optional.empty());
            var start = positions(observed, frozen);
            assertThat(start).containsExactlyEntriesOf(Map.of(partition, 0L));
            assertThat(observed.endOffsets()).containsExactlyEntriesOf(Map.of(partition, 2L));
            reader.seekToOffsets(start);
            assertThat(consume(reader, 2)).extracting(SourceRecord::offset).containsExactly(0L, 1L);
            assertThat(observe(current, reader, Optional.of(frozen))).isEqualTo(frozen);
        }
    }

    @Test
    void sameNameTopicReplacementCannotReassociateAnExistingCheckpoint() throws Exception {
        verifyPhysicalReplacement(KAFKA.getBootstrapServers());
    }

    static void verifyPhysicalReplacement(String bootstrap) throws Exception {
        String topic = "physical-" + UUID.randomUUID();
        createTopic(bootstrap, topic);
        produce(bootstrap, topic, 3);
        var original = state(bootstrap, topic).toBuilder().streamName(topic).build();
        var registry = CdcSourceRegistry.discover(StreamingKafkaIdentityIntegrationTest.class.getClassLoader());
        var partition = new TopicPartitionOffset(topic, 0);
        CdcTaskPlanner.SourceOffsets observed;
        StreamEnrollment originalEnrollment;
        try (var reader = registry.open(original)) {
            observed = CdcTaskPlanner.SourceOffsets.observe(reader);
            originalEnrollment = observe(original, reader, Optional.empty());
            assertThat(positions(observed, originalEnrollment)).containsExactlyEntriesOf(Map.of(partition, 0L));
            assertThat(consume(reader, 3)).extracting(SourceRecord::offset).containsExactly(0L, 1L, 2L);
        }
        // The independently created replacement owns the same numeric log extents, not the same physical source.
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.deleteTopics(List.of(topic)).all().get(30, TimeUnit.SECONDS);
            org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30)).until(() ->
                    !admin.listTopics().names().get(5, TimeUnit.SECONDS).contains(topic));
        }
        createTopic(bootstrap, topic);
        produce(bootstrap, topic, 3);
        try (var reader = registry.open(original)) {
            var replacement = CdcTaskPlanner.SourceOffsets.observe(reader);
            assertThat(replacement.endOffsets()).isEqualTo(observed.endOffsets());
            assertThat(replacement.inventory().physicalSource()).isNotEqualTo(observed.inventory().physicalSource());
            assertThatThrownBy(() -> observe(original, reader, Optional.of(originalEnrollment)))
                    .isInstanceOf(IllegalStateException.class).hasMessage("CDC physical source changed");
            assertThat(positions(observed, originalEnrollment)).containsExactlyEntriesOf(Map.of(partition, 0L));
            assertThat(originalEnrollment.getIncarnation()).isEqualTo(observed.inventory().incarnation());
        }
        var newCheckpoint = state(bootstrap, topic).toBuilder().streamName(topic).build();
        assertThat(newCheckpoint.checkpointId()).isNotEqualTo(original.checkpointId());
        try (var reader = registry.open(newCheckpoint)) {
            var current = CdcTaskPlanner.SourceOffsets.observe(reader);
            var frozen = observe(newCheckpoint, reader, Optional.empty());
            assertThat(positions(current, frozen)).containsExactlyEntriesOf(Map.of(partition, 0L));
            assertThat(current.inventory().physicalSource()).isNotEqualTo(observed.inventory().physicalSource());
            assertThat(consume(reader, 3)).extracting(SourceRecord::offset).containsExactly(0L, 1L, 2L);
        }
    }

    private static void createTopic(String bootstrap, String topic) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
    }

    private static void produce(String bootstrap, String topic, int count) throws Exception {
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap,
                "key.serializer", ByteArraySerializer.class.getName(),
                "value.serializer", ByteArraySerializer.class.getName()))) {
            for (int i = 0; i < count; i++) {
                producer.send(new ProducerRecord<>(topic, 0, null, new byte[]{(byte) i})).get(30, TimeUnit.SECONDS);
            }
        }
    }

    private static List<SourceRecord> consume(CdcSourceReader reader, int count) {
        var records = new ArrayList<SourceRecord>();
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (records.size() < count && System.nanoTime() < deadline) {
            records.addAll(reader.pollBatch(10, Duration.ofSeconds(1)));
        }
        return records;
    }

    private static StreamState state(String bootstrap, String topic) {
        return StreamState.builder().sourceProvider("kafka").streamName("same-stream").tenantId("tenant")
                .lifecycleState(StreamLifecycleState.RUNNING).targetTable("catalog.db.target")
                .sourceFormat("debezium-json").sourceProperties(Map.of(
                        "bootstrap.servers", bootstrap, "topic", topic,
                        "auto.offset.reset", "earliest"))
                .createdAt(Instant.EPOCH).updatedAt(Instant.EPOCH).build();
    }
}
