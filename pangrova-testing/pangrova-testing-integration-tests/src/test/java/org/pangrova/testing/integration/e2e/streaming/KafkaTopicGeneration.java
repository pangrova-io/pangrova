package org.pangrova.testing.integration.e2e.streaming;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.errors.LeaderNotAvailableException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;

/** Establishes the exact empty replacement generation in an isolated Kafka fixture. */
final class KafkaTopicGeneration {
    private static final long ADMIN_TIMEOUT_SECONDS = 10L;

    private KafkaTopicGeneration() {
    }

    static Uuid recreateEmpty(Admin admin, NewTopic topic, Duration transitionTimeout) throws Exception {
        String name = topic.name();
        if (topic.numPartitions() <= 0) {
            throw new IllegalArgumentException("Kafka fixture requires explicit partitions");
        }
        Uuid previous = admin.describeTopics(List.of(name)).allTopicNames()
                .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS).get(name).topicId();
        if (Uuid.ZERO_UUID.equals(previous)) {
            throw new IllegalStateException("Original Kafka topic has no generation identity");
        }
        admin.deleteTopics(List.of(name)).all().get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

        // The delete future and a missing list entry do not prove that the
        // controller has released the name. Only an actual create receipt does.
        Uuid replacement = await().atMost(transitionTimeout).until(
                () -> tryCreate(admin, topic), Objects::nonNull);
        if (Uuid.ZERO_UUID.equals(replacement) || previous.equals(replacement)) {
            throw new IllegalStateException("Kafka recreation did not produce a distinct topic identity");
        }

        Map<TopicPartition, OffsetSpec> endOffsets = new HashMap<>();
        for (int partition = 0; partition < topic.numPartitions(); partition++) {
            endOffsets.put(new TopicPartition(name, partition), OffsetSpec.latest());
        }
        // A create acknowledgement is also asynchronous relative to broker
        // metadata. Require the acknowledged identity and zero end offsets.
        await().atMost(transitionTimeout).until(
                () -> replacementReady(admin, name, previous, replacement, endOffsets));
        return replacement;
    }

    private static Uuid tryCreate(Admin admin, NewTopic topic) throws Exception {
        try {
            return admin.createTopics(List.of(topic)).topicId(topic.name())
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof TopicExistsException) {
                // The controller may still have the old topic marked for deletion.
                return null;
            }
            throw failure;
        }
    }

    private static boolean replacementReady(Admin admin, String name, Uuid previous,
            Uuid replacement, Map<TopicPartition, OffsetSpec> endOffsets) throws Exception {
        try {
            var description = admin.describeTopics(List.of(name)).allTopicNames()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS).get(name);
            if (description == null || previous.equals(description.topicId())
                    || Uuid.ZERO_UUID.equals(description.topicId())) {
                return false;
            }
            if (!replacement.equals(description.topicId())) {
                throw new IllegalStateException("Unexpected Kafka replacement topic identity");
            }
            if (description.partitions().size() != endOffsets.size()) {
                throw new IllegalStateException("Unexpected Kafka replacement partition count");
            }
            for (var partition : description.partitions()) {
                if (!endOffsets.containsKey(new TopicPartition(name, partition.partition()))
                        || partition.leader() == null || partition.leader().isEmpty()) {
                    return false;
                }
            }
            var offsets = admin.listOffsets(endOffsets).all()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            return offsets.keySet().equals(endOffsets.keySet())
                    && offsets.values().stream().allMatch(offset -> offset.offset() == 0L);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof UnknownTopicOrPartitionException
                    || failure.getCause() instanceof LeaderNotAvailableException) {
                // The acknowledged generation is not yet visible on the broker.
                return false;
            }
            throw failure;
        }
    }
}
