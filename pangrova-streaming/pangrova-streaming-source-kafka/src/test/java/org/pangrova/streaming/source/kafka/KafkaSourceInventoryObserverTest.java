package org.pangrova.streaming.source.kafka;

import org.pangrova.streaming.source.kafka.enums.InitialOffsetPolicy;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.ClusterResource;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.Uuid;
import org.junit.jupiter.api.Test;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.exception.SourceUnavailableException;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Actual Kafka SDK metadata DTO and MockConsumer contract; real Admin RPC requires the hosted broker fixture. */
class KafkaSourceInventoryObserverTest {
    private static final String TOPIC = "orders";
    private static final String CLUSTER = "test-cluster";
    private static final TopicPartition FIRST = new TopicPartition(TOPIC, 0);
    private static final TopicPartition SECOND = new TopicPartition(TOPIC, 1);
    private static final Node LEADER = new Node(1, "local", 9092);
    private static final Duration TIMEOUT = Duration.ofSeconds(2);

    @Test
    void exactIdentityAndAllExtentsComeFromTwoActualSdkObservations() {
        var topicId = Uuid.randomUuid();
        try (var consumer = initialize(new MockConsumer<byte[], byte[]>(OffsetResetStrategy.NONE))) {
            var calls = new AtomicInteger();
            var inventory = KafkaSourceInventoryObserver.observe(remaining -> {
                calls.incrementAndGet();
                return description(CLUSTER, topicId, 1, 0);
            }, consumer, () -> CLUSTER, TOPIC, TIMEOUT);
            assertThat(calls).hasValue(2);
            assertThat(inventory.provider()).isEqualTo("kafka");
            assertThat(inventory.incarnation()).isEqualTo("kafka-cluster:" + CLUSTER.length()
                    + ":" + CLUSTER + ":topic:" + topicId);
            assertThat(inventory.partitions()).containsExactly(
                    new CdcSourceInventory.PartitionExtent(TOPIC, 0, 2, 10),
                    new CdcSourceInventory.PartitionExtent(TOPIC, 1, 0, 7));
            // The qualification never joins the source group, polls records, or assigns tasks.
            assertThat(consumer.assignment()).isEmpty();
            assertThat(consumer.subscription()).isEmpty();
        }
    }

    @Test
    void legitimateGrowingExtentsKeepIdentityAndReturnTheSecondExactBounds() {
        var topicId = Uuid.randomUuid();
        try (var consumer = initialize(new ChangingBoundsConsumer(3, 12))) {
            var inventory = KafkaSourceInventoryObserver.observe(remaining ->
                    description(CLUSTER, topicId, 0, 1), consumer, () -> CLUSTER, TOPIC, TIMEOUT);
            assertThat(inventory.partitions()).containsExactly(
                    new CdcSourceInventory.PartitionExtent(TOPIC, 0, 3, 12),
                    new CdcSourceInventory.PartitionExtent(TOPIC, 1, 0, 7));
        }
    }

    @Test
    void sameNameAndOffsetsCannotQualifyAChangedTopicOrCluster() {
        try (var consumer = initialize(new MockConsumer<byte[], byte[]>(OffsetResetStrategy.NONE))) {
            var first = Uuid.randomUuid();
            var second = Uuid.randomUuid();
            var calls = new AtomicInteger();
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(remaining ->
                    description(CLUSTER, calls.getAndIncrement() == 0 ? first : second, 0, 1),
                    consumer, () -> CLUSTER, TOPIC, TIMEOUT))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("physical source");
            calls.set(0);
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(remaining ->
                    description(calls.getAndIncrement() == 0 ? CLUSTER : "another-cluster", first, 0, 1),
                    consumer, () -> CLUSTER, TOPIC, TIMEOUT))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("different physical clusters");
        }
    }

    @Test
    void unknownOrZeroPhysicalIdentityAndMembershipNeverQualifies() {
        try (var consumer = initialize(new MockConsumer<byte[], byte[]>(OffsetResetStrategy.NONE))) {
            var id = Uuid.randomUuid();
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(remaining ->
                    description(CLUSTER, Uuid.ZERO_UUID, 0, 1), consumer, () -> CLUSTER, TOPIC, TIMEOUT))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("identity is unknown");
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(remaining ->
                    description("", id, 0, 1), consumer, () -> CLUSTER, TOPIC, TIMEOUT))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("identity is unknown");
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(remaining ->
                    description(CLUSTER, id, 0), consumer, () -> CLUSTER, TOPIC, TIMEOUT))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("membership differ");
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(remaining ->
                    description(CLUSTER, id, 0, 0), consumer, () -> CLUSTER, TOPIC, TIMEOUT))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("duplicate topic partitions");
            var calls = new AtomicInteger();
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(remaining ->
                    calls.getAndIncrement() == 0 ? description(CLUSTER, id, 0, 1)
                            : description(CLUSTER, id, 0, 1, 2),
                    consumer, () -> CLUSTER, TOPIC, TIMEOUT))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("membership changed");
        }
    }

    @Test
    void regressingOrMissingActualConsumerExtentsFailClosed() {
        var id = Uuid.randomUuid();
        try (var consumer = initialize(new ChangingBoundsConsumer(1, 9))) {
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(remaining ->
                    description(CLUSTER, id, 0, 1), consumer, () -> CLUSTER, TOPIC, TIMEOUT))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("extent regressed");
        }
        try (var consumer = new MockConsumer<byte[], byte[]>(OffsetResetStrategy.NONE)) {
            consumer.updatePartitions(TOPIC, List.of(partition(0), partition(1)));
            consumer.updateBeginningOffsets(Map.of(FIRST, 0L));
            consumer.updateEndOffsets(Map.of(FIRST, 5L, SECOND, 7L));
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(remaining ->
                    description(CLUSTER, id, 0, 1), consumer, () -> CLUSTER, TOPIC, TIMEOUT))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("inventory is unavailable");
        }
    }

    @Test
    void actualConsumerMetadataCallbackMustAgreeWithAdminAndCannotForgetAChangedCluster() {
        var witness = new KafkaSourceInventoryObserver.ConsumerClusterWitness();
        assertThatThrownBy(witness::clusterId).isInstanceOf(SourceUnavailableException.class)
                .hasMessageContaining("unknown or changed");
        witness.onUpdate(new ClusterResource(CLUSTER));
        assertThat(witness.clusterId()).isEqualTo(CLUSTER);
        try (var consumer = initialize(new MockConsumer<byte[], byte[]>(OffsetResetStrategy.NONE))) {
            var id = Uuid.randomUuid();
            assertThat(KafkaSourceInventoryObserver.observe(remaining -> description(CLUSTER, id, 0, 1),
                    consumer, witness::clusterId, TOPIC, TIMEOUT).partitions()).hasSize(2);
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(
                    remaining -> description("different-admin", id, 0, 1),
                    consumer, witness::clusterId, TOPIC, TIMEOUT))
                    .isInstanceOf(SourceUnavailableException.class).hasMessageContaining("different physical clusters");
            witness.onUpdate(new ClusterResource("changed-cluster"));
            witness.onUpdate(new ClusterResource(CLUSTER));
            assertThatThrownBy(witness::clusterId).isInstanceOf(SourceUnavailableException.class)
                    .hasMessageContaining("unknown or changed");
        }
    }

    @Test
    void adminConfigurationPreservesSourceSecurityAndRemovesOnlyKnownConsumerSettings() {
        var source = Map.of(
                "bootstrap.servers", "old:9092",
                "security.protocol", "SASL_SSL",
                "sasl.mechanism", "PLAIN",
                "ssl.truststore.location", "test-truststore",
                "sasl.login.callback.handler.class", "fixture-handler",
                "custom.authentication.setting", "fixture-value",
                ConsumerConfig.GROUP_ID_CONFIG, "group",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "true");
        var admin = KafkaSourceInventoryObserver.adminProperties("actual:9092", source);
        assertThat(admin.getProperty(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG)).isEqualTo("actual:9092");
        assertThat(admin).containsEntry("security.protocol", "SASL_SSL")
                .containsEntry("sasl.mechanism", "PLAIN")
                .containsEntry("ssl.truststore.location", "test-truststore")
                .containsEntry("sasl.login.callback.handler.class", "fixture-handler")
                .containsEntry("custom.authentication.setting", "fixture-value");
        assertThat(admin).doesNotContainKeys(ConsumerConfig.GROUP_ID_CONFIG, ConsumerConfig.AUTO_OFFSET_RESET_CONFIG);
        var consumer = KafkaCdcSourceReader.consumerProperties("actual:9092", "group", source);
        assertThat(consumer.getProperty(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG)).isEqualTo("false");
        assertThat(consumer.getProperty(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG)).isEqualTo("false");
        assertThat(consumer.getProperty("ssl.truststore.location")).isEqualTo("test-truststore");
    }

    @Test
    void injectedDeterministicConsumerHasNoPhysicalRpcAttestation() {
        var consumer = initialize(new MockConsumer<byte[], byte[]>(OffsetResetStrategy.NONE));
        try (var reader = new KafkaCdcSourceReader(TOPIC, InitialOffsetPolicy.EARLIEST,
                consumer)) {
            assertThat(reader.exactInventory()).isEmpty();
        }
    }

    @Test
    void invalidBudgetAndUnknownMetadataCannotReturnAnInventory() {
        try (var consumer = initialize(new MockConsumer<byte[], byte[]>(OffsetResetStrategy.NONE))) {
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(remaining -> {
                throw new AssertionError("Invalid timeout must not observe provider metadata");
            }, consumer, () -> CLUSTER, TOPIC, Duration.ZERO)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> KafkaSourceInventoryObserver.observe(remaining -> {
                throw new org.apache.kafka.common.errors.TimeoutException("fixture unavailable");
            }, consumer, () -> CLUSTER, TOPIC, TIMEOUT)).isInstanceOf(SourceUnavailableException.class)
                    .hasMessageContaining("inventory is unavailable");
        }
    }

    private static KafkaSourceInventoryObserver.BrokerDescription description(
            String cluster, Uuid id, int... partitions) {
        var membership = java.util.Arrays.stream(partitions)
                .mapToObj(partition -> new TopicPartitionInfo(partition, LEADER, List.of(LEADER), List.of(LEADER)))
                .toList();
        return new KafkaSourceInventoryObserver.BrokerDescription(cluster,
                new TopicDescription(TOPIC, false, membership, Set.of(), id));
    }

    private static PartitionInfo partition(int id) {
        return new PartitionInfo(TOPIC, id, LEADER, new Node[]{LEADER}, new Node[]{LEADER});
    }

    private static MockConsumer<byte[], byte[]> initialize(MockConsumer<byte[], byte[]> consumer) {
        consumer.updatePartitions(TOPIC, List.of(partition(0), partition(1)));
        consumer.updateBeginningOffsets(Map.of(FIRST, 2L, SECOND, 0L));
        consumer.updateEndOffsets(Map.of(FIRST, 10L, SECOND, 7L));
        return consumer;
    }

    private static final class ChangingBoundsConsumer extends MockConsumer<byte[], byte[]> {
        private final long nextBegin;
        private final long nextEnd;
        private int reads;

        private ChangingBoundsConsumer(long nextBegin, long nextEnd) {
            super(OffsetResetStrategy.NONE);
            this.nextBegin = nextBegin;
            this.nextEnd = nextEnd;
        }

        @Override
        public synchronized Map<TopicPartition, Long> endOffsets(Collection<TopicPartition> partitions,
                Duration timeout) {
            var result = super.endOffsets(partitions, timeout);
            if (++reads == 1) {
                updateBeginningOffsets(Map.of(FIRST, nextBegin));
                updateEndOffsets(Map.of(FIRST, nextEnd));
            }
            return result;
        }
    }
}
