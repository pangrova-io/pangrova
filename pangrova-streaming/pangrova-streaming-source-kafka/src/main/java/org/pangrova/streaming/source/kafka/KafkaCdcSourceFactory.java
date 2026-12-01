package org.pangrova.streaming.source.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.CdcSourceFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/** Creates a dedicated byte-record Kafka consumer with publication-controlled offset commits. */
public final class KafkaCdcSourceFactory implements CdcSourceFactory {
    static final String IDENTIFIER = "kafka";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public int apiVersion() {
        return API_VERSION;
    }

    @Override
    public void validate(Map<String, String> properties) {
        require(properties, "bootstrap.servers");
        require(properties, "topic");
        if (properties.containsKey("group.id")) {
            require(properties, "group.id");
        }
        validateDeserializer(properties, ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG);
        validateDeserializer(properties, ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG);
        KafkaCdcSourceReader.initialPolicy(properties);
        if (!"false".equalsIgnoreCase(properties.getOrDefault("enable.auto.commit", "false"))) {
            throw new IllegalArgumentException("Kafka CDC requires enable.auto.commit=false");
        }
    }

    private static void validateDeserializer(Map<String, String> properties, String key) {
        if (!ByteArrayDeserializer.class.getName().equals(properties.getOrDefault(key,
                ByteArrayDeserializer.class.getName()))) {
            throw new IllegalArgumentException("Kafka CDC requires a byte array deserializer for " + key);
        }
    }

    private static String require(Map<String, String> properties, String key) {
        String value = properties.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("Kafka source requires a nonblank '" + key + "'");
        }
        return value;
    }

    @Override
    public CdcSourceReader open(String checkpointId, Map<String, String> properties) {
        var source = sourceConfig(checkpointId, properties);
        return new KafkaCdcSourceReader(
                source.bootstrapServers(), source.topic(), source.groupId(), source.properties());
    }

    // Standalone physical inventory qualification. Not an enrollment API or a source checkpoint reset.
    CdcSourceInventory observeConfiguredInventory(
            String checkpointId, Map<String, String> properties, Duration timeout) {
        var source = sourceConfig(checkpointId, properties);
        return KafkaSourceInventoryObserver.observeConfigured(source.bootstrapServers(), source.topic(),
                source.groupId(), source.properties(), timeout);
    }

    private SourceConfig sourceConfig(String checkpointId, Map<String, String> properties) {
        validate(properties);
        var kafka = new HashMap<>(properties);
        String topic = kafka.remove("topic");
        return new SourceConfig(kafka.get("bootstrap.servers"), topic,
                kafka.getOrDefault("group.id", "pangrova-cdc-" + checkpointId), kafka);
    }

    private record SourceConfig(String bootstrapServers, String topic, String groupId, Map<String, String> properties) {
        SourceConfig {
            properties = Map.copyOf(properties);
        }
    }
}
