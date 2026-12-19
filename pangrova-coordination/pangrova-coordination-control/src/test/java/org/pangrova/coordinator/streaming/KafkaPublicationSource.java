package org.pangrova.coordinator.streaming;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Real, isolated two-partition source of a single committed producer transaction. */
record KafkaPublicationSource(String bootstrap, String topic) {

    static KafkaPublicationSource produce(String bootstrap, List<String> messages) throws Exception {
        if (messages.size() < 2) {
            throw new IllegalArgumentException("The fixture requires records in both partitions");
        }
        String topic = "cdc-publication-" + UUID.randomUUID();
        try (var admin = AdminClient.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, 2, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
        try (var producer = new KafkaProducer<byte[], byte[]>(Map.of(
                "bootstrap.servers", bootstrap, "transactional.id", "fixture-" + UUID.randomUUID(),
                "key.serializer", ByteArraySerializer.class.getName(),
                "value.serializer", ByteArraySerializer.class.getName()))) {
            producer.initTransactions();
            producer.beginTransaction();
            for (int index = 0; index < messages.size(); index++) {
                producer.send(new ProducerRecord<>(topic, index % 2, new byte[] {(byte) index},
                        messages.get(index).getBytes(StandardCharsets.UTF_8))).get(30, TimeUnit.SECONDS);
            }
            producer.commitTransaction();
        }
        return new KafkaPublicationSource(bootstrap, topic);
    }

    Map<String, String> properties() {
        return Map.of("bootstrap.servers", bootstrap, "topic", topic, "auto.offset.reset", "earliest");
    }
}
