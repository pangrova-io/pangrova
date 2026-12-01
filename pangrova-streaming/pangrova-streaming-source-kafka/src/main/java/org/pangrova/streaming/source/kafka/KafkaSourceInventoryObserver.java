package org.pangrova.streaming.source.kafka;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.DescribeClusterOptions;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.ClusterResource;
import org.apache.kafka.common.ClusterResourceListener;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.SourceUnavailableException;
import org.pangrova.common.lifecycle.ResourceCloser;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * Standalone read-only qualification of a configured Kafka source's physical
 * cluster/topic incarnation and complete partition extents.
 *
 * <p>This observation is not a durable checkpoint association or a Worker
 * admission token. In particular, ordinary source readers do not infer an
 * incarnation for an existing checkpoint from a new observation.</p>
 */
final class KafkaSourceInventoryObserver {
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    private KafkaSourceInventoryObserver() {}

    static CdcSourceInventory observeConfigured(String bootstrapServers, String topic, String groupId,
            Map<String, String> configuration, Duration timeout) {
        var config = Map.copyOf(configuration);
        var deadline = new Deadline(timeout);
        Consumer<byte[], byte[]> consumer = null;
        Admin admin = null;
        Throwable primary = null;
        var cluster = new ConsumerClusterWitness();
        try {
            // The official SDK registers a supplied deserializer's ClusterResourceListener.
            // This metadata-only client never polls data, but observes its own actual cluster ID.
            consumer = new KafkaConsumer<>(metadataConsumerProperties(bootstrapServers, groupId, config),
                    new ByteArrayDeserializer(), cluster);
            admin = Admin.create(adminProperties(bootstrapServers, config));
            return observe(admin, consumer, cluster::clusterId, topic, deadline.remaining());
        } catch (KafkaException failure) {
            var unavailable = new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka configured inventory clients are unavailable for topic=" + topic, failure);
            primary = unavailable;
            throw unavailable;
        } catch (RuntimeException | Error failure) {
            primary = failure;
            throw failure;
        } finally {
            ResourceCloser.closeAll(primary,
                    ResourceCloser.present(admin, resource -> resource.close(CLOSE_TIMEOUT)),
                    ResourceCloser.present(consumer, resource -> resource.close(CLOSE_TIMEOUT)));
        }
    }

    static Properties metadataConsumerProperties(String bootstrapServers, String groupId,
            Map<String, String> configuration) {
        var result = KafkaCdcSourceReader.consumerProperties(bootstrapServers, groupId, configuration);
        // A standalone observation must never create a source topic if it disappears mid-observation.
        result.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        return result;
    }

    static Properties adminProperties(String bootstrapServers, Map<String, String> configuration) {
        var result = new Properties();
        result.putAll(configuration);
        // Preserve the exact configured common security properties and custom authentication
        // callback settings. Only settings explicitly known to be consumer-only are removed.
        var adminNames = AdminClientConfig.configNames();
        ConsumerConfig.configNames().stream().filter(name -> !adminNames.contains(name))
                .forEach(result::remove);
        result.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        return result;
    }

    private static CdcSourceInventory observe(Admin admin, Consumer<byte[], byte[]> consumer,
            Supplier<String> consumerCluster, String topic, Duration timeout) {
        return observe(remaining -> describe(admin, topic, remaining), consumer, consumerCluster, topic, timeout);
    }

    /** The actual SDK response values are isolated from transport so qualification can be tested locally. */
    @FunctionalInterface
    interface MetadataReader {
        BrokerDescription describe(Duration remaining);
    }

    record BrokerDescription(String clusterId, TopicDescription topic) {}

    static CdcSourceInventory observe(MetadataReader descriptions, Consumer<byte[], byte[]> consumer,
            Supplier<String> consumerCluster, String topic, Duration timeout) {
        Objects.requireNonNull(descriptions, "descriptions");
        Objects.requireNonNull(consumer, "consumer");
        Objects.requireNonNull(consumerCluster, "consumerCluster");
        if (topic == null || topic.isBlank()) {
            throw new IllegalArgumentException("Kafka inventory requires an exact configured topic");
        }
        var deadline = new Deadline(timeout);
        try {
            var before = identity(descriptions.describe(deadline.remaining()), topic);
            requireConsumerMembership(consumer, before, topic, deadline);
            var first = bounds(consumer, before.partitions(), deadline);
            // A direct partitionsFor lookup may precede the consumer metadata-listener
            // update. The actual offset queries must also have observed their cluster.
            requireSameConsumerCluster(consumerCluster, before);
            var latest = bounds(consumer, before.partitions(), deadline);
            requireConsumerMembership(consumer, before, topic, deadline);
            var after = identity(descriptions.describe(deadline.remaining()), topic);
            requireSameConsumerCluster(consumerCluster, after);
            if (!before.equals(after)) {
                throw unavailable("Kafka physical source or partition membership changed during observation");
            }
            // An advancing retention floor or log end is legitimate. A backwards extent
            // indicates that these observations cannot qualify one continuous source.
            List<CdcSourceInventory.PartitionExtent> extents = new ArrayList<>(before.partitions().size());
            for (var partition : before.partitions()) {
                long begin = latest.begin().get(partition);
                long end = latest.end().get(partition);
                if (begin < first.begin().get(partition) || end < first.end().get(partition)) {
                    throw unavailable("Kafka source extent regressed during observation");
                }
                extents.add(new CdcSourceInventory.PartitionExtent(
                        partition.topic(), partition.partition(), begin, end));
            }
            deadline.remaining();
            return new CdcSourceInventory(KafkaCdcSourceFactory.IDENTIFIER, before.incarnation(), extents);
        } catch (SourceUnavailableException unavailable) {
            throw unavailable;
        } catch (KafkaException | IllegalStateException failure) {
            throw new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka exact source inventory is unavailable for topic=" + topic, failure);
        }
    }

    private static BrokerDescription describe(Admin admin, String topic, Duration timeout) {
        var deadline = new Deadline(timeout);
        var cluster = admin.describeCluster(new DescribeClusterOptions().timeoutMs(deadline.millis())).clusterId();
        var descriptions = admin.describeTopics(List.of(topic),
                new DescribeTopicsOptions().timeoutMs(deadline.millis())).allTopicNames();
        String clusterId = await(cluster, deadline);
        var observed = await(descriptions, deadline);
        if (observed == null || !observed.keySet().equals(Set.of(topic))) {
            throw unavailable("Kafka did not describe the exact configured topic");
        }
        return new BrokerDescription(clusterId, observed.get(topic));
    }

    private static <T> T await(KafkaFuture<T> response, Deadline deadline) {
        try {
            return response.get(deadline.remaining().toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka metadata observation was interrupted", interrupted);
        } catch (ExecutionException | TimeoutException failure) {
            throw new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka exact physical source metadata is unavailable", failure);
        }
    }

    private static Identity identity(BrokerDescription description, String expectedTopic) {
        if (description == null || description.clusterId() == null || description.clusterId().isBlank()
                || Uuid.ZERO_UUID.toString().equals(description.clusterId()) || description.topic() == null
                || !expectedTopic.equals(description.topic().name()) || description.topic().topicId() == null
                || Uuid.ZERO_UUID.equals(description.topic().topicId()) || description.topic().partitions() == null) {
            throw unavailable("Kafka physical cluster or topic identity is unknown");
        }
        var partitions = new HashSet<TopicPartition>();
        for (var partition : description.topic().partitions()) {
            if (partition == null || partition.partition() < 0
                    || !partitions.add(new TopicPartition(expectedTopic, partition.partition()))) {
                throw unavailable("Kafka returned invalid or duplicate topic partitions");
            }
        }
        if (partitions.isEmpty()) {
            throw unavailable("Kafka physical source inventory has no partitions");
        }
        return new Identity(description.clusterId(), description.topic().topicId(), partitions);
    }

    private static void requireSameConsumerCluster(Supplier<String> consumerCluster, Identity identity) {
        if (!identity.clusterId().equals(consumerCluster.get())) {
            throw unavailable("Kafka consumer and Admin describe different physical clusters");
        }
    }

    /** Positive actual consumer metadata callback; any observed identity change remains terminal for this proof. */
    static final class ConsumerClusterWitness extends ByteArrayDeserializer implements ClusterResourceListener {
        private String observed;
        private boolean changed;

        @Override
        public synchronized void onUpdate(ClusterResource cluster) {
            String next = cluster == null ? null : cluster.clusterId();
            if (observed != null && !observed.equals(next)) {
                changed = true;
            }
            observed = next;
        }

        synchronized String clusterId() {
            if (changed || observed == null || observed.isBlank() || Uuid.ZERO_UUID.toString().equals(observed)) {
                throw unavailable("Kafka consumer physical cluster is unknown or changed");
            }
            return observed;
        }
    }

    private static void requireConsumerMembership(Consumer<byte[], byte[]> consumer, Identity identity,
            String topic, Deadline deadline) {
        var observed = consumer.partitionsFor(topic, deadline.remaining());
        if (observed == null) {
            throw unavailable("Kafka consumer partition inventory is unknown");
        }
        var membership = new HashSet<TopicPartition>();
        for (var partition : observed) {
            if (partition == null || !topic.equals(partition.topic()) || partition.partition() < 0
                    || !membership.add(new TopicPartition(topic, partition.partition()))) {
                throw unavailable("Kafka consumer returned invalid or duplicate partitions");
            }
        }
        if (!membership.equals(identity.partitions())) {
            throw unavailable("Kafka consumer and exact physical topic membership differ");
        }
    }

    private static Bounds bounds(Consumer<byte[], byte[]> consumer, Set<TopicPartition> membership,
            Deadline deadline) {
        var begin = consumer.beginningOffsets(membership, deadline.remaining());
        var end = consumer.endOffsets(membership, deadline.remaining());
        if (begin == null || end == null || !begin.keySet().equals(membership) || !end.keySet().equals(membership)) {
            throw unavailable("Kafka consumer did not return all exact source bounds");
        }
        for (var partition : membership) {
            Long first = begin.get(partition);
            Long last = end.get(partition);
            if (first == null || last == null || first < 0 || last < first) {
                throw unavailable("Kafka returned invalid source extent");
            }
        }
        return new Bounds(Map.copyOf(begin), Map.copyOf(end));
    }

    private record Identity(String clusterId, Uuid topicId, Set<TopicPartition> partitions) {
        Identity {
            partitions = Set.copyOf(partitions);
        }

        private String incarnation() {
            // The exact cluster identifier is length framed; provider-specific topic UUID is canonical.
            return "kafka-cluster:" + clusterId.length() + ":" + clusterId + ":topic:" + topicId;
        }
    }

    private record Bounds(Map<TopicPartition, Long> begin, Map<TopicPartition, Long> end) {}

    private static final class Deadline {
        private final long started = System.nanoTime();
        private final long budget;

        private Deadline(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative() || timeout.isZero()
                    || timeout.compareTo(Duration.ofMillis(Integer.MAX_VALUE)) > 0) {
                throw new IllegalArgumentException("Kafka exact inventory timeout must be positive and bounded");
            }
            budget = timeout.toNanos();
        }

        private Duration remaining() {
            long remaining = budget - (System.nanoTime() - started);
            if (remaining <= 0) {
                throw unavailable("Kafka exact source inventory observation timed out");
            }
            return Duration.ofNanos(remaining);
        }

        private int millis() {
            return (int) Math.max(1L, Math.min(Integer.MAX_VALUE, remaining().toMillis()));
        }
    }

    private static SourceUnavailableException unavailable(String message) {
        return new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE, message);
    }
}
