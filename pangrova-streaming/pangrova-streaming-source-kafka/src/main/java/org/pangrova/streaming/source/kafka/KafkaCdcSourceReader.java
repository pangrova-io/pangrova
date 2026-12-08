package org.pangrova.streaming.source.kafka;

import org.pangrova.streaming.source.kafka.enums.InitialOffsetPolicy;
import org.pangrova.streaming.api.enums.CdcInitialPositionOrigin;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.clients.consumer.NoOffsetForPartitionException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.SourceUnavailableException;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.source.CdcSourceReader;
import org.pangrova.streaming.api.source.CdcBufferBudget;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.source.CdcTraversedPosition;
import org.pangrova.streaming.api.source.SourceRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Objects;
import java.util.Set;
import java.util.Properties;

/**
 * Kafka-backed implementation of {@link CdcSourceReader}.
 *
 * <p>Translates between Kafka consumer types and the Kafka-agnostic SPI types,
 * keeping Kafka client dependency confined to {@code pangrova-streaming-source-kafka}.</p>
 */
final class KafkaCdcSourceReader implements CdcSourceReader {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaCdcSourceReader.class);
    private static final Duration INVENTORY_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);
    private static final int DEFAULT_FETCH_MAX_BYTES = 50 * 1024 * 1024;

    private final Consumer<byte[], byte[]> consumer;
    private final Admin admin;
    private final KafkaSourceInventoryObserver.ConsumerClusterWitness clusterWitness;
    private final String topic;
    private final InitialOffsetPolicy initialPolicy;
    private final CdcBufferBudget bufferBudget;
    // One pipeline thread owns the consumer, its explicit assignment and the next handed positions.
    private final Map<TopicPartition, Long> explicitPositions = new HashMap<>();
    private boolean explicitAssignment;
    private boolean subscriptionFailed;
    private PollTraversal pendingTraversal;

    /**
     * Creates one reader. Reset policy applies only to a genuine first read with no durable offset;
     * Kafka itself is never allowed to silently reset a known position.
     */
    KafkaCdcSourceReader(String bootstrapServers, String topic, String groupId, Map<String, String> extraConfig) {
        this(bootstrapServers, topic, groupId, extraConfig, CdcBufferBudget.standard());
    }

    KafkaCdcSourceReader(String bootstrapServers, String topic, String groupId, Map<String, String> extraConfig,
            CdcBufferBudget budget) {
        this(topic, initialPolicy(extraConfig), openClients(bootstrapServers, topic, groupId, extraConfig, budget),
                budget);
    }

    /** Deterministic SDK consumer tests; deliberately no physical RPC attestation. */
    KafkaCdcSourceReader(String topic, InitialOffsetPolicy initialPolicy, Consumer<byte[], byte[]> consumer) {
        this(topic, initialPolicy, new SourceClients(consumer, null, null), CdcBufferBudget.standard());
    }

    private KafkaCdcSourceReader(String topic, InitialOffsetPolicy initialPolicy, SourceClients clients,
            CdcBufferBudget budget) {
        this.topic = Objects.requireNonNull(topic, "topic");
        this.initialPolicy = Objects.requireNonNull(initialPolicy, "initialPolicy");
        this.bufferBudget = Objects.requireNonNull(budget, "bufferBudget");
        this.consumer = Objects.requireNonNull(clients.consumer(), "consumer");
        this.admin = clients.admin();
        this.clusterWitness = clients.clusterWitness();
        try {
            this.consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    // Publication and explicit source acknowledgement belong to the pipeline.
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    try {
                        initializeSubscription(partitions);
                        subscriptionFailed = false;
                    } catch (RuntimeException | Error failure) {
                        subscriptionFailed = true;
                        throw failure;
                    }
                }
            });
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure,
                    ResourceCloser.present(admin, resource -> resource.close(CLOSE_TIMEOUT)),
                    () -> consumer.close(CLOSE_TIMEOUT));
            if (failure instanceof Error fatal) {
                throw fatal;
            }
            throw new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Failed to subscribe Kafka consumer for topic=" + topic, failure);
        }
    }

    static Properties consumerProperties(String bootstrapServers, String groupId, Map<String, String> extraConfig) {
        return consumerProperties(bootstrapServers, groupId, extraConfig, CdcBufferBudget.standard());
    }

    static Properties consumerProperties(String bootstrapServers, String groupId, Map<String, String> extraConfig,
            CdcBufferBudget budget) {
        Properties props = new Properties();
        if (extraConfig != null) {
            props.putAll(extraConfig);
        }
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, KafkaCdcSourceFactory.requiredIsolation(extraConfig));
        // The reader explicitly chooses positions. A later retention/truncation must surface as an error.
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        // A missing configured physical source must never be silently created.
        props.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, "false");
        // Kafka fetch limits are advisory for the first record batch; the delivery window below
        // also enforces exact handed bytes and restores unread positions.
        boundFetch(props, ConsumerConfig.FETCH_MAX_BYTES_CONFIG, DEFAULT_FETCH_MAX_BYTES, budget.payloadBytes());
        boundFetch(props, ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 1024 * 1024, budget.payloadBytes());
        return props;
    }

    private static void boundFetch(Properties properties, String key, int defaultBytes, long admittedBytes) {
        int configured = Integer.parseInt(properties.getProperty(key, Integer.toString(defaultBytes)));
        if (configured <= 0) throw new IllegalArgumentException("Kafka CDC fetch bytes must be positive: " + key);
        properties.setProperty(key, Long.toString(Math.min(configured, admittedBytes)));
    }

    private static SourceClients openClients(String servers, String topic, String groupId,
            Map<String, String> extraConfig, CdcBufferBudget budget) {
        Consumer<byte[], byte[]> consumer = null;
        Admin admin = null;
        var witness = new KafkaSourceInventoryObserver.ConsumerClusterWitness();
        try {
            // The actual data consumer supplies its own official cluster callback;
            // a second metadata-only consumer cannot prove this reader's identity.
            consumer = new KafkaConsumer<>(consumerProperties(servers, groupId, extraConfig, budget),
                    new ByteArrayDeserializer(), witness);
            admin = Admin.create(KafkaSourceInventoryObserver.adminProperties(servers,
                    extraConfig == null ? Map.of() : extraConfig));
            return new SourceClients(consumer, admin, witness);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeAll(failure,
                    ResourceCloser.present(admin, resource -> resource.close(CLOSE_TIMEOUT)),
                    ResourceCloser.present(consumer, resource -> resource.close(CLOSE_TIMEOUT)));
            if (failure instanceof Error fatal) {
                throw fatal;
            }
            throw new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Failed to create Kafka source clients for topic=" + topic, failure);
        }
    }

    private record SourceClients(Consumer<byte[], byte[]> consumer, Admin admin,
            KafkaSourceInventoryObserver.ConsumerClusterWitness clusterWitness) {}

    @Override
    public Optional<CdcSourceInventory> exactInventory() {
        if (admin == null) {
            // Only the explicitly injected deterministic test consumer lacks RPC attestation.
            return Optional.empty();
        }
        return Optional.of(KafkaSourceInventoryObserver.observe(admin, consumer,
                clusterWitness::clusterId, topic, INVENTORY_TIMEOUT));
    }

    static InitialOffsetPolicy initialPolicy(Map<String, String> extraConfig) {
        String value = extraConfig == null ? "latest"
                : extraConfig.getOrDefault(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        return switch (value) {
            case "earliest" -> InitialOffsetPolicy.EARLIEST;
            case "latest" -> InitialOffsetPolicy.LATEST;
            case "none" -> InitialOffsetPolicy.NONE;
            default -> throw new IllegalArgumentException("Unsupported Kafka initial offset policy: " + value);
        };
    }


    private void initializeSubscription(Collection<TopicPartition> partitions) {
        if (partitions.isEmpty() || explicitAssignment) {
            return;
        }
        observeInitialPositions(Set.copyOf(partitions)).forEach(
                (partition, position) -> consumer.seek(partition, position.nextOffset()));
    }

    @Override
    public Map<TopicPartitionOffset, CdcInitialPosition> initialPositions(
            Collection<TopicPartitionOffset> partitions) {
        if (explicitAssignment) {
            throw unavailable("Kafka initial position cannot replace an explicit checkpoint assignment");
        }
        var keys = new java.util.HashSet<TopicPartition>();
        for (var partition : partitions) {
            if (!topic.equals(partition.topic()) || !keys.add(
                    new TopicPartition(partition.topic(), partition.partition()))) {
                throw new IllegalArgumentException("Invalid initial partition scope for topic=" + topic);
            }
        }
        if (keys.isEmpty()) {
            return Map.of();
        }
        var observed = observeInitialPositions(keys);
        var result = new HashMap<TopicPartitionOffset, CdcInitialPosition>();
        observed.forEach((partition, position) -> result.put(
                new TopicPartitionOffset(partition.topic(), partition.partition()), position));
        return Map.copyOf(result);
    }

    private Map<TopicPartition, CdcInitialPosition> observeInitialPositions(Set<TopicPartition> partitions) {
        var bounds = readBounds(partitions);
        Map<TopicPartition, OffsetAndMetadata> committed;
        try {
            committed = consumer.committed(partitions);
        } catch (KafkaException | IllegalStateException failure) {
            throw new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka committed positions are unavailable for topic=" + topic, failure);
        }
        if (committed == null || !partitions.containsAll(committed.keySet())) {
            throw unavailable("Kafka committed positions are unavailable for topic=" + topic);
        }
        var offsets = new HashMap<TopicPartition, Long>();
        var origins = new HashMap<TopicPartition, CdcInitialPositionOrigin>();
        for (var partition : partitions) {
            var prior = committed.get(partition);
            long start;
            CdcInitialPositionOrigin origin;
            if (prior != null) {
                start = prior.offset();
                origin = CdcInitialPositionOrigin.GROUP_COMMITTED;
            } else {
                switch (initialPolicy) {
                    case EARLIEST -> {
                        start = bounds.beginning().get(partition);
                        origin = CdcInitialPositionOrigin.EARLIEST;
                    }
                    case LATEST -> {
                        start = bounds.end().get(partition);
                        origin = CdcInitialPositionOrigin.LATEST;
                    }
                    case NONE -> throw unavailable("No initial Kafka offset for " + partition);
                    default -> throw new IllegalStateException("Unknown Kafka initial policy");
                }
            }
            offsets.put(partition, start);
            origins.put(partition, origin);
        }
        requireWithinBounds(offsets, bounds);
        var selected = new HashMap<TopicPartition, CdcInitialPosition>();
        offsets.forEach((partition, start) -> selected.put(partition, new CdcInitialPosition(
                origins.get(partition), bounds.beginning().get(partition), bounds.end().get(partition), start)));
        return Map.copyOf(selected);
    }

    private LogBounds readBounds(Collection<TopicPartition> partitions) {
        var requested = Set.copyOf(partitions);
        try {
            var beginning = consumer.beginningOffsets(requested);
            var end = consumer.endOffsets(requested);
            if (!beginning.keySet().equals(requested) || !end.keySet().equals(requested)) {
                throw unavailable("Kafka did not return all requested partition bounds");
            }
            for (var partition : requested) {
                Long first = beginning.get(partition);
                Long last = end.get(partition);
                if (first == null || last == null || first < 0 || last < first) {
                    throw unavailable("Kafka returned invalid bounds for " + partition);
                }
            }
            return new LogBounds(Map.copyOf(beginning), Map.copyOf(end));
        } catch (TimeoutException failure) {
            throw new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka source bounds lookup timed out for topic=" + topic, failure);
        } catch (KafkaException | IllegalStateException failure) {
            throw new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka source bounds are unavailable for topic=" + topic, failure);
        }
    }

    private void requireWithinBounds(Map<TopicPartition, Long> positions, LogBounds bounds) {
        for (var entry : positions.entrySet()) {
            var partition = entry.getKey();
            long position = entry.getValue();
            if (position < bounds.beginning().get(partition)) {
                throw unavailable("Kafka checkpoint history has expired for " + partition + " at offset " + position);
            }
            if (position > bounds.end().get(partition)) {
                throw unavailable("Kafka checkpoint is beyond the current log end for " + partition
                        + " at offset " + position);
            }
        }
    }

    private SourceUnavailableException unavailable(String reason) {
        return new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE, reason);
    }

    private record LogBounds(Map<TopicPartition, Long> beginning, Map<TopicPartition, Long> end) {}

    @Override
    public void pauseCompletedPartitions(Collection<TopicPartitionOffset> partitions) {
        requireExplicitAssignment();
        var completed = partitions.stream()
                .map(partition -> new TopicPartition(partition.topic(), partition.partition()))
                .toList();
        if (!explicitPositions.keySet().containsAll(completed)) {
            throw unavailable("Kafka completed partitions differ from the exact checkpoint assignment");
        }
        consumer.pause(completed);
    }

    @Override
    public OptionalLong currentLag() {
        var assigned = consumer.assignment();
        if (assigned.isEmpty() || (explicitAssignment && explicitPositions.isEmpty())) {
            return OptionalLong.empty();
        }
        long total = 0;
        for (TopicPartition partition : assigned) {
            OptionalLong lag = consumer.currentLag(partition);
            if (lag.isEmpty() || lag.getAsLong() < 0) return OptionalLong.empty();
            if (Long.MAX_VALUE - total < lag.getAsLong()) return OptionalLong.empty();
            total += lag.getAsLong();
        }
        return OptionalLong.of(total);
    }

    @Override
    public List<SourceRecord> pollBatch(int maxRecords, Duration timeout) {
        return pollBatch(maxRecords, bufferBudget.payloadBytes(), timeout);
    }

    @Override
    public List<SourceRecord> pollBatch(int maxRecords, long maxPayloadBytes, Duration timeout) {
        if (maxRecords <= 0 || maxPayloadBytes <= 0) {
            throw new IllegalArgumentException("Kafka CDC poll requires positive count and byte bounds");
        }
        long admittedBytes = Math.min(maxPayloadBytes, bufferBudget.payloadBytes());
        pendingTraversal = null;
        try {
            PollTraversal acquired = null;
            if (explicitAssignment) {
                requireExplicitAssignment();
                var bounds = readBounds(explicitPositions.keySet());
                requireWithinBounds(explicitPositions, bounds);
                acquired = new PollTraversal(Map.copyOf(explicitPositions), bounds);
            } else if (subscriptionFailed) {
                throw unavailable("Kafka initial subscription position was not established for topic=" + topic);
            }
            ConsumerRecords<byte[], byte[]> records = consumer.poll(timeout);
            List<SourceRecord> result = convertRecords(records, maxRecords, admittedBytes);
            if (result.size() < records.count()) {
                seekBackTruncatedPartitions(records, result);
            }
            if (acquired != null) {
                requireExplicitAssignment();
                for (var record : result) {
                    var partition = new TopicPartition(record.topic(), record.partition());
                    Long current = explicitPositions.get(partition);
                    if (current == null || record.offset() < current) {
                        throw unavailable("Kafka returned a record outside the exact checkpoint read position");
                    }
                    explicitPositions.put(partition, Math.addExact(record.offset(), 1L));
                }
                pendingTraversal = acquired;
            }
            return result;
        } catch (OffsetOutOfRangeException | NoOffsetForPartitionException failure) {
            if (explicitAssignment) {
                explicitPositions.clear();
            }
            throw new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka checkpoint no longer covers its source log for topic=" + topic, failure);
        } catch (TimeoutException e) {
            throw new SourceUnavailableException(
                    PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka broker unreachable for topic=" + topic, e);
        } catch (org.apache.kafka.common.errors.WakeupException e) {
            throw new SourceUnavailableException(
                    PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka consumer interrupted for topic=" + topic, e);
        } catch (SourceUnavailableException failure) {
            if (explicitAssignment) {
                explicitPositions.clear();
            }
            throw failure;
        }
    }

    @Override
    public Map<TopicPartitionOffset, CdcTraversedPosition> traversedPositions(
            Collection<TopicPartitionOffset> partitions) {
        var observation = pendingTraversal;
        pendingTraversal = null;
        if (observation == null || partitions.isEmpty()) {
            return Map.of();
        }
        try {
            requireExplicitAssignment();
            var positions = new HashMap<TopicPartition, Long>();
            for (var key : partitions) {
                var partition = new TopicPartition(key.topic(), key.partition());
                if (!explicitPositions.containsKey(partition) || positions.containsKey(partition)) {
                    throw unavailable("Kafka traversal request is outside the exact checkpoint assignment");
                }
                positions.put(partition, consumer.position(partition));
            }
            var after = readBounds(positions.keySet());
            requireExplicitAssignment();
            var result = new HashMap<TopicPartitionOffset, CdcTraversedPosition>();
            for (var entry : positions.entrySet()) {
                var partition = entry.getKey();
                long from = observation.positions().get(partition);
                long next = entry.getValue();
                long begin = after.beginning().get(partition);
                long end = after.end().get(partition);
                // A lower log end/start indicates a changed source. An advanced retention
                // floor must not cross any interval whose read completion is not yet proven.
                if (begin < observation.bounds().beginning().get(partition)
                        || end < observation.bounds().end().get(partition)
                        || begin > from || next < explicitPositions.get(partition) || next > end) {
                    throw unavailable("Kafka source bounds or read position changed during traversal of " + partition);
                }
                result.put(new TopicPartitionOffset(partition.topic(), partition.partition()),
                        new CdcTraversedPosition(from, next, begin, end));
            }
            explicitPositions.putAll(positions);
            return Map.copyOf(result);
        } catch (KafkaException | IllegalStateException failure) {
            explicitPositions.clear();
            throw new SourceUnavailableException(PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka exact traversal positions are unavailable for topic=" + topic, failure);
        } catch (SourceUnavailableException failure) {
            explicitPositions.clear();
            throw failure;
        }
    }

    private record PollTraversal(Map<TopicPartition, Long> positions, LogBounds bounds) {}

    private void requireExplicitAssignment() {
        if (explicitPositions.isEmpty() || !consumer.assignment().equals(explicitPositions.keySet())) {
            throw unavailable("Kafka exact checkpoint assignment is not established for topic=" + topic);
        }
    }

    /**
     * Seeks the consumer back for partitions whose fetched records exceed the delivery window.
     *
     * <p>When poll() returns more records or bytes than admitted, the consumer's internal position
     * has already advanced past all fetched records. Without seeking back, the unconsumed
     * records would be permanently lost. This method computes the first unconsumed offset
     * per partition and seeks the consumer back to that position.</p>
     */
    private void seekBackTruncatedPartitions(ConsumerRecords<byte[], byte[]> allRecords,
                                             List<SourceRecord> consumed) {
        Map<TopicPartition, Long> consumedNextOffsets = new HashMap<>();
        for (SourceRecord record : consumed) {
            TopicPartition tp = new TopicPartition(record.topic(), record.partition());
            consumedNextOffsets.merge(tp, record.offset() + 1, Math::max);
        }

        for (TopicPartition tp : allRecords.partitions()) {
            List<ConsumerRecord<byte[], byte[]>> partitionRecords = allRecords.records(tp);
            if (partitionRecords.isEmpty()) {
                continue;
            }
            Long nextConsumed = consumedNextOffsets.get(tp);
            if (nextConsumed == null) {
                consumer.seek(tp, partitionRecords.get(0).offset());
            } else {
                long lastPolledOffset = partitionRecords.get(partitionRecords.size() - 1).offset();
                if (lastPolledOffset >= nextConsumed) {
                    consumer.seek(tp, nextConsumed);
                }
            }
        }
        LOG.debug("event=seek_back_truncated topic={} consumedCount={} totalPolled={}",
                topic, consumed.size(), allRecords.count());
    }

    private List<SourceRecord> convertRecords(ConsumerRecords<byte[], byte[]> records,
            int maxRecords, long admittedBytes) {
        List<SourceRecord> result = new ArrayList<>(Math.min(records.count(), maxRecords));
        long remaining = admittedBytes;
        for (ConsumerRecord<byte[], byte[]> record : records) {
            if (result.size() >= maxRecords) break;
            var next = new SourceRecord(record.topic(), record.partition(), record.offset(),
                    record.key(), record.value(), record.timestamp());
            if (next.payloadBytes() > remaining) {
                if (result.isEmpty()) {
                    // A failed delivery must not advance an unacknowledged subscription or checkpoint.
                    seekBackTruncatedPartitions(records, List.of());
                    throw unavailable("Kafka record exceeds the admitted CDC delivery bytes for topic=" + topic);
                }
                break;
            }
            result.add(next);
            remaining -= next.payloadBytes();
        }
        return result;
    }

    @Override
    public List<TopicPartitionOffset> partitions() {
        try {
            var description = consumer.partitionsFor(topic);
            if (description == null || description.isEmpty()) {
                throw new SourceUnavailableException(
                        PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                        "Kafka source has no partitions for topic=" + topic);
            }
            return description.stream()
                    .map(info -> new TopicPartitionOffset(info.topic(), info.partition()))
                    .sorted(java.util.Comparator.comparingInt(TopicPartitionOffset::partition))
                    .toList();
        } catch (TimeoutException e) {
            throw new SourceUnavailableException(
                    PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka partition lookup timed out for topic=" + topic, e);
        }
    }

    @Override
    public Map<TopicPartitionOffset, Long> endOffsets(Collection<TopicPartitionOffset> partitions) {
        var requested = partitions.stream().map(offset -> new TopicPartition(offset.topic(), offset.partition()))
                .toList();
        try {
            Map<TopicPartition, Long> actual;
            if (explicitAssignment) {
                requireExplicitAssignment();
                if (!explicitPositions.keySet().containsAll(requested)) {
                    throw unavailable("Kafka end-offset request differs from the exact checkpoint assignment");
                }
                var bounds = readBounds(requested);
                var active = new HashMap<TopicPartition, Long>();
                requested.forEach(partition -> active.put(partition, explicitPositions.get(partition)));
                requireWithinBounds(active, bounds);
                actual = bounds.end();
            } else {
                actual = consumer.endOffsets(requested);
            }
            if (!actual.keySet().equals(Set.copyOf(requested)) || actual.values().stream().anyMatch(
                    offset -> offset == null || offset < 0)) {
                throw unavailable("Kafka did not return all exact end offsets");
            }
            Map<TopicPartitionOffset, Long> result = new HashMap<>();
            actual.forEach((partition, end) -> result.put(
                    new TopicPartitionOffset(partition.topic(), partition.partition()), end));
            return Map.copyOf(result);
        } catch (TimeoutException e) {
            throw new SourceUnavailableException(
                    PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka end-offset lookup timed out for topic=" + topic, e);
        }
    }

    @Override
    public void commitOffsets(Map<TopicPartitionOffset, Long> offsets) {
        Map<TopicPartition, OffsetAndMetadata> kafkaOffsets = new HashMap<>();
        for (var entry : offsets.entrySet()) {
            TopicPartition tp = new TopicPartition(entry.getKey().topic(), entry.getKey().partition());
            kafkaOffsets.put(tp, new OffsetAndMetadata(entry.getValue()));
        }
        try {
            consumer.commitSync(kafkaOffsets);
        } catch (TimeoutException e) {
            throw new SourceUnavailableException(
                    PangrovaErrorCode.STREAM_SOURCE_UNAVAILABLE,
                    "Kafka offset commit timed out for topic=" + topic, e);
        }
    }

    @Override
    public void seekToOffsets(Map<TopicPartitionOffset, Long> offsets) {
        Map<TopicPartition, Long> requested = new HashMap<>();
        for (var entry : offsets.entrySet()) {
            if (!topic.equals(entry.getKey().topic()) || entry.getValue() == null || entry.getValue() < 0) {
                throw new IllegalArgumentException("Invalid recovery offset for subscribed topic=" + topic);
            }
            TopicPartition tp = new TopicPartition(entry.getKey().topic(), entry.getKey().partition());
            requested.put(tp, entry.getValue());
        }
        if (requested.isEmpty()) {
            return;
        }
        // Once an actual checkpoint is requested, never return to unqualified subscription startup.
        explicitAssignment = true;
        pendingTraversal = null;
        explicitPositions.clear();
        requireWithinBounds(requested, readBounds(requested.keySet()));
        if (!consumer.subscription().isEmpty()) {
            consumer.unsubscribe();
        }
        // Bounded tasks own exactly these partitions, independently of other consumers in the group.
        consumer.assign(requested.keySet());
        requested.forEach(consumer::seek);
        // A subsequent exact assignment can reuse the previous partition set.
        consumer.resume(requested.keySet());
        explicitPositions.putAll(requested);
    }

    @Override
    public void close() {
        ResourceCloser.closeAll(null,
                ResourceCloser.present(admin, resource -> resource.close(CLOSE_TIMEOUT)),
                () -> consumer.close(CLOSE_TIMEOUT));
    }
}
