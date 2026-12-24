package org.pangrova.testing.integration.e2e.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.connector.api.write.ExactValueCoercion;
import org.pangrova.streaming.api.cdc.CdcDecodedRecord;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.enums.CdcSourceScalarType;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.cdc.CdcRecordConverterRegistry;
import org.pangrova.streaming.coordinator.CdcSourceRegistry;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Produces one bounded transactional Debezium-json cohort on a fresh topic and freezes what the
 * official converter observes per offset. {@link #observingConverters()} hands the admitted execution
 * the same converter, so every decode is compared against that frozen expectation and
 * {@link #assertObserved()} proves each offset was consumed exactly once.
 */
final class CdcDeclaredKeyJournalFixture {
    private static final String FORMAT = "debezium-json";
    private static final String SOURCE_TABLE = "raw.events";
    private final Map<String, String> properties;
    private final CdcSourceInventory producerMembership;
    private final Map<Position, Expected> expected;
    private final Map<Position, Expected> observed = new ConcurrentHashMap<>();

    private record Position(String topic, int partition, long offset) { }

    private record Expected(CdcDeclaredSourceEvidence declaration, CdcEnvelope envelope) { }

    private CdcDeclaredKeyJournalFixture(Map<String, String> properties, CdcSourceInventory producerMembership,
            Map<Position, Expected> expected) {
        this.properties = Map.copyOf(properties);
        this.producerMembership = producerMembership;
        this.expected = Map.copyOf(expected);
    }

    static CdcDeclaredKeyJournalFixture produce(String bootstrap) throws Exception {
        String topic = "cdc-fixed-journal-" + UUID.randomUUID();
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
        var properties = Map.of("bootstrap.servers", bootstrap, "topic", topic, "auto.offset.reset", "earliest",
                "max.poll.records", "1");
        var registry = CdcSourceRegistry.discover(CdcDeclaredKeyJournalFixture.class.getClassLoader());
        try (var reader = registry.open("kafka", UUID.randomUUID().toString(), properties)) {
            var before = reader.exactInventory().orElseThrow();
            var expected = produceRecords(bootstrap, topic);
            // A committed producer transaction can precede read_committed last-stable-offset visibility.
            // Keep the reader on its owning thread and preserve the exact membership and extent assertions.
            var after = await().pollInSameThread().pollInterval(Duration.ofMillis(20))
                    .atMost(Duration.ofSeconds(10)).until(() -> reader.exactInventory().orElseThrow(), inventory -> {
                        assertThat(inventory.sameMembership(before)).isTrue();
                        assertThat(inventory.partitions()).hasSize(1);
                        long end = inventory.partitions().get(0).endOffset();
                        assertThat(end).isLessThanOrEqualTo(3);
                        return end == 3;
                    });
            assertThat(after.partitions()).singleElement().satisfies(partition -> assertThat(partition.endOffset())
                    .isEqualTo(3));
            return new CdcDeclaredKeyJournalFixture(properties, after, expected);
        }
    }

    private static Map<Position, Expected> produceRecords(String bootstrap, String topic) throws Exception {
        Map<String, Object> producerProperties = Map.of("bootstrap.servers", bootstrap,
                "transactional.id", "fixture-" + UUID.randomUUID(), "enable.idempotence", true,
                "partitioner.ignore.keys", false, "key.serializer", ByteArraySerializer.class.getName(),
                "value.serializer", ByteArraySerializer.class.getName());
        var config = new ProducerConfig(producerProperties);
        assertThat(config.getClass(ProducerConfig.PARTITIONER_CLASS_CONFIG)).isNull();
        assertThat(config.getBoolean(ProducerConfig.PARTITIONER_IGNORE_KEYS_CONFIG)).isFalse();
        assertThat(config.getClass(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG)).isEqualTo(ByteArraySerializer.class);
        var expected = new HashMap<Position, Expected>();
        var converter = officialConverters().get(FORMAT);
        // Wire envelopes generated with the released Kafka Connect 3.7 schema-bearing JsonConverter.
        try (var input = Objects.requireNonNull(CdcDeclaredKeyJournalFixture.class
                    .getResourceAsStream("/cdc/fixed-source-merge.json"));
                var producer = new KafkaProducer<byte[], byte[]>(producerProperties)) {
            producer.initTransactions();
            producer.beginTransaction();
            for (var row : new ObjectMapper().readTree(input)) {
                var outgoing = new ProducerRecord<>(topic, row.path("key").textValue().getBytes(StandardCharsets.UTF_8),
                        row.path("value").textValue().getBytes(StandardCharsets.UTF_8));
                assertThat(outgoing.partition()).isNull();
                var actual = producer.send(outgoing).get(30, TimeUnit.SECONDS);
                var wire = new SourceRecord(topic, actual.partition(), actual.offset(), outgoing.key(),
                        outgoing.value(), actual.timestamp());
                var expectedValue = observe(converter, wire, converter.decode(wire));
                assertThat(expected.put(position(wire), expectedValue)).isNull();
            }
            producer.commitTransaction();
        }
        assertThat(expected).hasSize(2);
        assertThat(expected.values().stream().map(value -> value.declaration().transportKey().orElseThrow()
                .declarationSha256()).distinct()).hasSize(1);
        return Map.copyOf(expected);
    }

    Map<String, String> properties() { return properties; }

    String format() { return FORMAT; }

    void assertInventory(CdcSourceInventory inventory) {
        assertThat(inventory).isEqualTo(producerMembership);
    }

    CdcRecordConverterRegistry observingConverters() {
        var delegate = officialConverters().get(FORMAT);
        return new CdcRecordConverterRegistry(List.of(new CdcRecordConverter() {
            @Override public String formatId() { return delegate.formatId(); }

            @Override public CdcDecodedRecord decode(SourceRecord record) {
                var decoded = delegate.decode(record);
                var actual = observe(delegate, record, decoded);
                var position = position(record);
                assertThat(actual).isEqualTo(expected.get(position));
                assertThat(observed.putIfAbsent(position, actual)).isNull();
                return decoded;
            }

            @Override public CdcDeclaredSourceEvidence observeDeclaredSourceEvidence(SourceRecord record) {
                return delegate.observeDeclaredSourceEvidence(record);
            }
        }));
    }

    void assertObserved() {
        assertThat(observed).containsExactlyInAnyOrderEntriesOf(expected);
    }

    private static Expected observe(CdcRecordConverter converter, SourceRecord record, CdcDecodedRecord decoded) {
        var envelopes = decoded.requireSourceRecord(record).envelopes();
        assertThat(envelopes).hasSize(1);
        var event = envelopes.get(0);
        assertThat(event.tableName()).isEqualTo(SOURCE_TABLE);
        var declaration = converter.observeDeclaredSourceEvidence(record);
        var key = declaration.transportKey().orElseThrow();
        assertThat(key.fields()).singleElement().satisfies(field -> {
            assertThat(field.name()).isEqualTo("id");
            assertThat(field.type()).isEqualTo(CdcSourceScalarType.INT64);
            assertThat(ExactValueCoercion.toLong(field.value(), "id"))
                    .isEqualTo(ExactValueCoercion.toLong(event.before().get("id"), "id"));
        });
        if (event.after() != null) {
            assertThat(ExactValueCoercion.toLong(event.after().get("id"), "id"))
                    .isEqualTo(ExactValueCoercion.toLong(event.before().get("id"), "id"));
        }
        assertThat(declaration.transaction()).isPresent();
        return new Expected(declaration, event);
    }

    private static Position position(SourceRecord record) {
        return new Position(record.topic(), record.partition(), record.offset());
    }

    private static CdcRecordConverterRegistry officialConverters() {
        return CdcRecordConverterRegistry.discover(CdcDeclaredKeyJournalFixture.class.getClassLoader());
    }
}
