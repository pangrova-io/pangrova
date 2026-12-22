package org.pangrova.streaming.api.source;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Kafka-agnostic SPI for CDC source message consumption.
 *
 * <p>Abstracts batch polling, explicit offset management, and seek-based restart
 * recovery so that {@code pangrova-streaming} can process CDC batches without
 * depending on Kafka client types.</p>
 *
 * <p>This interface is part of the <em>declarative incremental data transformation</em>
 * subsystem. It reads change events from an external source (e.g., Kafka topic fed by
 * Debezium) for CDC-driven incremental ETL and materialized view refresh. It is NOT
 * a general-purpose stream processing source operator.</p>
 *
 * <p>Contains zero Kafka client type references — only primitive types,
 * standard Java types, and SPI-defined records ({@link SourceRecord},
 * {@link TopicPartitionOffset}).</p>
 *
 * <p>One pipeline owns one reader. Poll, seek, and commit are serialized. The owner closes
 * the reader after worker operations drain or when pipeline setup fails.</p>
 */
@Experimental
public interface CdcSourceReader extends AutoCloseable {

    /**
     * Poll a batch of raw records from the source. Between seeks, records from each assigned
     * partition must arrive in strictly increasing offset order within and across polls.
     * Offset gaps and interleaving between different partitions are permitted.
     *
     * @param maxRecords maximum number of records to return
     * @param timeout    maximum time to wait for records
     * @return list of raw records (empty if none available within timeout)
     */
    List<SourceRecord> pollBatch(int maxRecords, Duration timeout);

    /**
     * A complete-record delivery window bounded by both count and logical raw bytes.
     * Providers that can page a fetched cohort must preserve unread positions.
     * The default validates component providers without acknowledging or trimming their results.
     */
    default List<SourceRecord> pollBatch(int maxRecords, long maxPayloadBytes, Duration timeout) {
        if (maxRecords <= 0 || maxPayloadBytes <= 0) {
            throw new IllegalArgumentException("CDC source delivery requires positive count and byte bounds");
        }
        var result = pollBatch(maxRecords, timeout);
        if (result == null || result.size() > maxRecords) {
            throw new IllegalStateException("CDC source exceeded its admitted delivery count");
        }
        long payload = 0;
        for (var record : result) {
            payload = Math.addExact(payload, record.payloadBytes());
            if (payload > maxPayloadBytes) {
                throw new IllegalStateException("CDC source exceeded its admitted delivery bytes");
            }
        }
        return result;
    }

    /**
     * Commit offsets for explicit offset management.
     *
     * <p>After a successful write, the pipeline commits the offsets of the
     * records that were written, enabling at-least-once delivery semantics.</p>
     *
     * @param offsets map of topic-partition to the next offset to consume
     */
    void commitOffsets(Map<TopicPartitionOffset, Long> offsets);

    /**
     * Seek to the exact explicitly owned checkpoint partitions.
     *
     * <p>Used after coordinator restart or HA failover and for admitted bounded tasks.
     * A nonempty request must not silently reset an expired or truncated position,
     * or consume a different partition in place of an explicitly owned one.
     * Initial source positioning without any checkpoint is a separate policy.</p>
     *
     * @param offsets map of topic-partition to the offset to seek to
     */
    void seekToOffsets(Map<TopicPartitionOffset, Long> offsets);

    /**
     * Observe explicit initial positions for exactly the partitions that have no durable checkpoint.
     *
     * <p>The caller must reconcile committed publication receipts first and atomically freeze the
     * observation under the current checkpoint owner before planning or polling. This operation
     * must not advance or reset an existing position. Unsupported providers fail closed.</p>
     */
    default Map<TopicPartitionOffset, CdcInitialPosition> initialPositions(
            Collection<TopicPartitionOffset> partitions) {
        throw new UnsupportedOperationException("Source does not expose qualified initial positions");
    }

    /**
     * Positive read positions from the latest successful poll for requested admitted partitions.
     *
     * <p>Providers must retain exact explicit assignment and validate source log bounds before
     * and after polling, including any seek-back of fetched records not returned to the caller.
     * The caller processes all returned records before using these exclusive positions.
     * Unsupported or unobservable traversal is absent, never inferred from a log end.</p>
     */
    default Map<TopicPartitionOffset, CdcTraversedPosition> traversedPositions(
            Collection<TopicPartitionOffset> partitions) {
        return Map.of();
    }

    /**
     * Stops fetching partitions that have exhausted every admitted range in this Worker task.
     *
     * <p>The owned assignment and source identity are unchanged. This is a read-side
     * flow-control hint only: it neither acknowledges offsets nor establishes traversal.
     * Providers without partition-level flow control may ignore the hint; callers still
     * enforce the exact ranges. A new explicit seek resets any such pause.</p>
     */
    default void pauseCompletedPartitions(Collection<TopicPartitionOffset> partitions) {
    }

    /** Last known unconsumed offset distance across assigned partitions, sampled on the polling thread. */
    default OptionalLong currentLag() {
        return OptionalLong.empty();
    }

    /**
     * Returns the current exclusive end offset of each source partition.
     *
     * <p>The Coordinator uses these ends to admit bounded work. A Worker can detect
     * a source that no longer covers its admitted interval after an empty poll.
     * A log end alone does not establish the reader's consumed position.</p>
     *
     * @param partitions exact topic partitions requested by the admitted task
     * @return current exclusive end offset for each requested partition
     */
    default Map<TopicPartitionOffset, Long> endOffsets(
            Collection<TopicPartitionOffset> partitions) {
        throw new UnsupportedOperationException(
                "Source does not expose exact end offsets");
    }

    /**
     * Returns the exact partitions known for this reader's subscribed source.
     * The Coordinator uses this to allocate one bounded range per partition.
     */
    default List<TopicPartitionOffset> partitions() {
        throw new UnsupportedOperationException(
                "Source does not expose its partition inventory");
    }

    /**
     * Positive provider-attested physical source incarnation and complete partition extents.
     * Absence never qualifies an event-time watermark; ordinary offset ingestion remains independent.
     */
    default Optional<CdcSourceInventory> exactInventory() {
        return Optional.empty();
    }

    @Override
    void close();
}
