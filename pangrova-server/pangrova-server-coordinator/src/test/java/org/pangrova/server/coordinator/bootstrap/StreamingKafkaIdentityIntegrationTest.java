package org.pangrova.server.coordinator.bootstrap;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;
import org.pangrova.coordinator.streaming.CdcTaskPlanner;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamOffsetStore;
import org.pangrova.persistence.streaming.postgresql.JdbcStreamStateStore;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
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
        verifyIdleInitialPosition(KAFKA.getBootstrapServers(), MigratedPostgres.create());
    }

    static void verifyIdleInitialPosition(String bootstrap, javax.sql.DataSource db) throws Exception {
        String topic = "initial-" + UUID.randomUUID();
        createTopic(bootstrap, topic);
        var states = new JdbcStreamStateStore(db);
        var offsets = new JdbcStreamOffsetStore(db);
        var state = state(bootstrap, topic).toBuilder().streamName(topic)
                .sourceProperties(Map.of("bootstrap.servers", bootstrap, "topic", topic,
                        "auto.offset.reset", "latest")).build();
        assertThat(states.createState(state)).isTrue();
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap,
                "key.serializer", ByteArraySerializer.class.getName(),
                "value.serializer", ByteArraySerializer.class.getName()))) {
            for (int i = 0; i < 3; i++) {
                producer.send(new ProducerRecord<>(topic, 0, null, new byte[]{(byte) i})).get(30, TimeUnit.SECONDS);
            }
            try (var reader = CdcSourceRegistry.discover(StreamingKafkaIdentityIntegrationTest.class.getClassLoader()).open(state)) {
                var initial = JournaledCdcRuntime.freezeSourceCheckpoint(state, reader,
                        CdcTaskPlanner.SourceOffsets.observe(reader), offsets.loadOffsets(state.streamName()), offsets,
                        () -> assertThat(states.loadState(state.streamName())).contains(state));
                assertThat(initial.positions()).containsEntry(new TopicPartitionOffset(topic, 0), 3L);
                assertThat(initial.source().isIdle(initial.positions())).isTrue();
                assertThat(offsets.loadOffsets(state.streamName())).isEqualTo(initial.positions());
            }
            // Reopening after an idle observation must not choose the newer latest position.
            for (int i = 3; i < 5; i++) {
                producer.send(new ProducerRecord<>(topic, 0, null, new byte[]{(byte) i})).get(30, TimeUnit.SECONDS);
            }
            try (var reader = CdcSourceRegistry.discover(StreamingKafkaIdentityIntegrationTest.class.getClassLoader()).open(state)) {
                var recovered = JournaledCdcRuntime.freezeSourceCheckpoint(state, reader,
                        CdcTaskPlanner.SourceOffsets.observe(reader), offsets.loadOffsets(state.streamName()), offsets,
                        () -> assertThat(states.loadState(state.streamName())).contains(state));
                assertThat(recovered.positions()).containsEntry(new TopicPartitionOffset(topic, 0), 3L);
                assertThat(recovered.source().isIdle(recovered.positions())).isFalse();
                reader.seekToOffsets(Map.of(new TopicPartitionOffset(topic, 0), 3L));
                assertThat(consume(reader, 2)).extracting(SourceRecord::offset).containsExactly(3L, 4L);
            }
        }
    }

    @Test
    void realKafkaRangePublishesExactlyOnceInOfficialIcebergAndPostgres(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path warehouse) throws Exception {
        verifyRealPublication(KAFKA.getBootstrapServers(), (org.postgresql.ds.PGSimpleDataSource) MigratedPostgres.create(),
                warehouse);
    }

    static void verifyRealPublication(String bootstrap, org.postgresql.ds.PGSimpleDataSource db,
            java.nio.file.Path warehouse) throws Exception {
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
        org.pangrova.coordinator.streaming.CdcCheckpointPublicationIntegrationTest.verifyRealKafkaPublication(
                db, warehouse, bootstrap, topic);
    }

    @Test
    void sameNameTopicReplacementCannotReassociateAnExistingCheckpoint() throws Exception {
        verifyPhysicalReplacement(KAFKA.getBootstrapServers(), MigratedPostgres.create());
    }

    static void verifyPhysicalReplacement(String bootstrap, javax.sql.DataSource db) throws Exception {
        String topic = "physical-" + UUID.randomUUID();
        createTopic(bootstrap, topic);
        produce(bootstrap, topic, 3);
        var states = new JdbcStreamStateStore(db);
        var offsets = new JdbcStreamOffsetStore(db);
        var original = state(bootstrap, topic).toBuilder().streamName(topic).build();
        assertThat(states.createState(original)).isTrue();
        var registry = CdcSourceRegistry.discover(StreamingKafkaIdentityIntegrationTest.class.getClassLoader());
        var partition = new TopicPartitionOffset(topic, 0);
        CdcTaskPlanner.SourceOffsets observed;
        try (var reader = registry.open(original)) {
            observed = CdcTaskPlanner.SourceOffsets.observe(reader);
            var frozen = JournaledCdcRuntime.freezeSourceCheckpoint(original, reader, observed, Map.of(), offsets,
                    () -> assertThat(states.loadState(original.streamName())).contains(original));
            assertThat(frozen.positions()).containsExactlyEntriesOf(Map.of(partition, 0L));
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
            assertThatThrownBy(() -> JournaledCdcRuntime.freezeSourceCheckpoint(original, reader, replacement,
                    offsets.loadOffsets(original.streamName()), offsets,
                    () -> assertThat(states.loadState(original.streamName())).contains(original)))
                    .hasMessageContaining("original physical incarnation");
            assertThat(offsets.loadOffsets(original.streamName())).containsExactlyEntriesOf(Map.of(partition, 0L));
        }
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT source_incarnation FROM ingestion_stream_state WHERE stream_name=? AND checkpoint_id=?
                """)) {
            statement.setString(1, original.streamName());
            statement.setString(2, original.checkpointId());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(observed.inventory().incarnation());
            }
        }
        assertThat(states.delete(original)).isTrue();
        var newCheckpoint = state(bootstrap, topic).toBuilder().streamName(topic).build();
        assertThat(newCheckpoint.checkpointId()).isNotEqualTo(original.checkpointId());
        assertThat(states.createState(newCheckpoint)).isTrue();
        try (var reader = registry.open(newCheckpoint)) {
            var current = CdcTaskPlanner.SourceOffsets.observe(reader);
            var frozen = JournaledCdcRuntime.freezeSourceCheckpoint(newCheckpoint, reader, current, Map.of(), offsets,
                    () -> assertThat(states.loadState(topic)).contains(newCheckpoint));
            assertThat(frozen.positions()).containsExactlyEntriesOf(Map.of(partition, 0L));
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
