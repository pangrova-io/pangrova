package org.pangrova.coordinator.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.KeyField;
import org.pangrova.streaming.api.enums.CdcSourceScalarType;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.TransactionPosition;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.coordinator.streaming.CdcFixedKeyCohort.ObservedChange;
import org.pangrova.coordinator.streaming.CdcFixedKeyCohort.Scope;
import org.pangrova.streaming.cdc.CdcRangeIngestSpec;
import org.pangrova.streaming.cdc.CdcRangeAllocator;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** A private, read-only source qualification observation using one known stable producer declaration. */
final class CdcDeclaredSourceObservationFixture {

    private static final String SOURCE_TABLE = "raw.events";

    private CdcDeclaredSourceObservationFixture() { }

    private record Change(long id, Integer before, int after, String transaction, long ordinal,
            byte[] key, byte[] value) {}

    private record Position(int partition, long offset) {}

    private record Produced(Map<Position, Change> records, Map<Long, Integer> keyOwners,
            String keyDeclarationSha256) { }

    record ObservedCohort(Scope scope, List<ObservedChange> changes) { }

    static void verify(String bootstrap) throws Exception {
        observe(bootstrap);
    }

    static ObservedCohort observe(String bootstrap) throws Exception {
        var observed = new ArrayList<ObservedChange>();
        String topic = "cdc-declared-observation-" + UUID.randomUUID();
        var changes = changes();
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 3, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
        var sources = CdcSourceRegistry.discover(CdcDeclaredSourceObservationFixture.class.getClassLoader());
        var converter = CdcRecordConverterRegistry.discover(CdcDeclaredSourceObservationFixture.class.getClassLoader())
                .get("debezium-json");
        try (var reader = sources.open("kafka", UUID.randomUUID().toString(),
                Map.of("bootstrap.servers", bootstrap, "topic", topic, "auto.offset.reset", "earliest",
                        "max.poll.records", "2"))) {
            // The fixture owns the source producer and independently freezes membership before sending.
            var producerEpoch = reader.exactInventory().orElseThrow();
            var produced = produce(bootstrap, topic, changes, converter);
            assertThat(new HashSet<>(produced.keyOwners().values())).hasSize(3);
            var inventory = reader.exactInventory().orElseThrow();
            assertThat(inventory.sameMembership(producerEpoch)).isTrue();
            assertThat(inventory.partitions()).hasSize(3);
            Map<TopicPartitionOffset, Long> starts = new HashMap<>();
            Map<TopicPartitionOffset, Long> ends = new HashMap<>();
            for (var partition : inventory.partitions()) {
                var key = new TopicPartitionOffset(partition.topic(), partition.partition());
                starts.put(key, partition.beginOffset());
                ends.put(key, partition.endOffset());
            }
            reader.seekToOffsets(starts);
            Map<TopicPartitionOffset, Long> traversed = new HashMap<>(starts);
            var seen = new HashSet<Position>();
            var observedKeys = new HashMap<Long, Integer>();
            var schemaDigests = new HashSet<String>();
            long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
            while (!traversed.equals(ends) && System.nanoTime() < deadline) {
                for (var record : reader.pollBatch(2, 128 * 1024, Duration.ofMillis(250))) {
                    var position = new Position(record.partition(), record.offset());
                    assertThat(seen.add(position)).isTrue();
                    var expected = Objects.requireNonNull(produced.records().get(position));
                    // The ordinary row decoder and the optional metadata observation are distinct calls.
                    var original = converter.decode(record).requireSourceRecord(record);
                    assertThat(original.envelopes()).singleElement().satisfies(event -> {
                        assertThat(event.tableName()).isEqualTo(SOURCE_TABLE);
                        assertThat(event.operation()).isEqualTo(
                                expected.before() == null ? CdcOperation.INSERT : CdcOperation.UPDATE);
                        assertThat(((Number) event.after().get("id")).longValue()).isEqualTo(expected.id());
                        assertThat(event.after().get("value")).isEqualTo(expected.after());
                        if (expected.before() != null) {
                            assertThat(((Number) event.before().get("id")).longValue()).isEqualTo(expected.id());
                            assertThat(event.before().get("value")).isEqualTo(expected.before());
                        }
                    });
                    var evidence = converter.observeDeclaredSourceEvidence(record);
                    var key = evidence.transportKey().orElseThrow();
                    assertThat(key.schemaName()).contains("raw.events.Key");
                    assertThat(key.fields()).containsExactly(new KeyField("id", CdcSourceScalarType.INT64, false, expected.id()));
                    assertThat(key.encodedKeySha256()).isEqualTo(Sha256Digests.sha256Hex(record.key()));
                    assertThat(evidence.transaction()).contains(new TransactionPosition(
                            expected.transaction(), expected.ordinal(), expected.ordinal()));
                    schemaDigests.add(key.declarationSha256());
                    Integer previous = observedKeys.putIfAbsent(expected.id(), record.partition());
                    assertThat(previous == null || previous == record.partition()).isTrue();
                    assertThat(converter.decode(record)).isEqualTo(original);
                    observed.add(new ObservedChange(new TopicPartitionOffset(record.topic(), record.partition()),
                            record.offset(), record.payloadBytes(), key, original.envelopes().get(0)));
                }
                // Positive traversal advances the exact bounded observation past committed control offsets.
                reader.traversedPositions(starts.keySet()).forEach((key, position) -> {
                    assertThat(position.nextOffset()).isLessThanOrEqualTo(ends.get(key));
                    traversed.put(key, position.nextOffset());
                });
            }
            assertThat(traversed).isEqualTo(ends);
            assertThat(seen).containsExactlyInAnyOrderElementsOf(produced.records().keySet());
            assertThat(observedKeys).isEqualTo(produced.keyOwners());
            assertThat(schemaDigests).hasSize(1);
            var completed = reader.exactInventory().orElseThrow();
            assertThat(completed.sameMembership(inventory)).isTrue();
            assertThat(schemaDigests).containsExactly(produced.keyDeclarationSha256());
            var ranges = new CdcRangeAllocator(starts, ends, 1000).allocate();
            var admitted = new CdcRangeIngestSpec("fixed-key-fixture", "controlled-producer-epoch",
                    inventory.physicalSource(), ranges, 2, Duration.ofMillis(250), Duration.ofSeconds(45));
            // This observer has neither staged nor published a target, nor acknowledged any offsets.
            return new ObservedCohort(new Scope(admitted, inventory, completed, SOURCE_TABLE,
                    produced.keyDeclarationSha256(), traversed), List.copyOf(observed));
        }
    }

    private static Produced produce(String bootstrap, String topic, List<Change> changes,
            CdcRecordConverter converter) throws Exception {
        Map<Position, Change> expected = new HashMap<>();
        Map<Long, Integer> owners = new HashMap<>();
        var declarations = new HashSet<String>();
        Map<String, Object> properties = Map.of(
                "bootstrap.servers", bootstrap, "transactional.id", "fixture-" + UUID.randomUUID(),
                "enable.idempotence", true, "partitioner.ignore.keys", false,
                "key.serializer", ByteArraySerializer.class.getName(),
                "value.serializer", ByteArraySerializer.class.getName());
        var configured = new ProducerConfig(properties);
        assertThat(configured.getClass(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG)).isEqualTo(ByteArraySerializer.class);
        assertThat(configured.getBoolean(ProducerConfig.PARTITIONER_IGNORE_KEYS_CONFIG)).isFalse();
        assertThat(configured.getClass(ProducerConfig.PARTITIONER_CLASS_CONFIG)).isNull();
        try (var producer = new KafkaProducer<byte[], byte[]>(properties)) {
            producer.initTransactions();
            for (int start = 0; start < changes.size();) {
                String transaction = changes.get(start).transaction();
                producer.beginTransaction();
                while (start < changes.size() && changes.get(start).transaction().equals(transaction)) {
                    var change = changes.get(start++);
                    // Use the actual Kafka default keyed partitioner with a fixed membership and stable keys.
                    var outgoing = new ProducerRecord<>(topic, change.key(), change.value());
                    assertThat(outgoing.partition()).isNull();
                    var metadata = producer.send(outgoing).get(30, TimeUnit.SECONDS);
                    var wire = new SourceRecord(topic, metadata.partition(), metadata.offset(),
                            change.key(), change.value(), metadata.timestamp());
                    assertThat(converter.decode(wire).requireSourceRecord(wire).envelopes())
                            .singleElement().satisfies(event -> assertThat(event.tableName()).isEqualTo(SOURCE_TABLE));
                    declarations.add(converter.observeDeclaredSourceEvidence(wire).transportKey()
                            .orElseThrow().declarationSha256());
                    Integer prior = owners.putIfAbsent(change.id(), metadata.partition());
                    assertThat(prior == null || prior == metadata.partition()).isTrue();
                    assertThat(expected.put(new Position(metadata.partition(), metadata.offset()), change)).isNull();
                }
                producer.commitTransaction();
            }
        }
        assertThat(declarations).hasSize(1);
        return new Produced(Map.copyOf(expected), Map.copyOf(owners), declarations.iterator().next());
    }

    // The wire key and value pairs were generated with released Kafka Connect 3.7 JsonConverter.
    private static List<Change> changes() throws Exception {
        try (var input = Objects.requireNonNull(CdcDeclaredSourceObservationFixture.class
                .getResourceAsStream("/cdc/declared-source-observation.json"))) {
            var records = new ObjectMapper().readTree(input);
            var changes = new ArrayList<Change>();
            for (var record : records) {
                changes.add(new Change(record.path("id").longValue(),
                        record.path("before").isNull() ? null : record.path("before").intValue(),
                        record.path("after").intValue(), record.path("transaction").textValue(),
                        record.path("ordinal").longValue(), record.path("key").textValue().getBytes(StandardCharsets.UTF_8),
                        record.path("value").textValue().getBytes(StandardCharsets.UTF_8)));
            }
            return List.copyOf(changes);
        }
    }
}
