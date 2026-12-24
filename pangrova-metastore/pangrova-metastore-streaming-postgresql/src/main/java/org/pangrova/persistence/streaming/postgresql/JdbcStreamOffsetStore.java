package org.pangrova.persistence.streaming.postgresql;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.rollbackAfterFailure;

import org.pangrova.common.cdc.CdcSourceInventory;
import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.exception.StaleEpochException;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.streaming.api.checkpoint.StreamOffsetStore;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.exception.StreamingStoreException;
import org.pangrova.streaming.api.source.CdcInitialPosition;
import org.pangrova.streaming.api.watermark.CdcWatermarkSnapshot;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Durable next-offset authority for journaled CDC.
 *
 * <p>Freezes the initial source observation or advances positions from the exact committed
 * receipt in the current checkpoint transaction. Stream deletion owns offset removal
 * through the state foreign key. No caller-supplied progress or standalone reset.</p>
 */
@ThreadSafe
public final class JdbcStreamOffsetStore implements StreamOffsetStore {

    private static final String ACKNOWLEDGE_OFFSETS = """
            WITH current_revision AS MATERIALIZED (
                SELECT stream_name FROM ingestion_stream_state
                WHERE stream_name = ? AND tenant_id = ? AND checkpoint_id = ? AND epoch = ?
                  AND lifecycle_state = 'RUNNING'
                FOR UPDATE
            ), advanced AS (
                INSERT INTO ingestion_stream_offsets (stream_name, topic, partition_id, committed_offset, updated_at)
                SELECT revision.stream_name, requested.topic, requested.partition_id, requested.committed_offset,
                       statement_timestamp()
                FROM current_revision revision
                CROSS JOIN unnest(?::varchar[], ?::integer[], ?::bigint[])
                    AS requested(topic, partition_id, committed_offset)
                ON CONFLICT (stream_name, topic, partition_id) DO UPDATE
                   SET committed_offset = EXCLUDED.committed_offset, updated_at = EXCLUDED.updated_at
                 WHERE ingestion_stream_offsets.committed_offset < EXCLUDED.committed_offset
            )
            SELECT EXISTS (SELECT 1 FROM current_revision)
            """;

    private static final String READ_OFFSETS = "SELECT topic, partition_id, committed_offset "
            + "FROM ingestion_stream_offsets WHERE stream_name = ? ORDER BY topic, partition_id";
    private static final String LOCK_OFFSETS = READ_OFFSETS + " FOR UPDATE";
    private static final String LOCK_CURRENT_CHECKPOINT = """
            SELECT source_format, source_provider, source_properties, source_incarnation FROM ingestion_stream_state
            WHERE stream_name=? AND tenant_id=? AND checkpoint_id=? AND epoch=? AND lifecycle_state='RUNNING'
                AND coordinator_id IS NOT DISTINCT FROM ?
            FOR UPDATE
            """;
    private static final String READ_COMMITTED_RANGES = """
            SELECT receipt.cdc_event_time_evidence->>'sourceFormat' AS observed_format,
                receipt.cdc_source_provider, receipt.cdc_source_incarnation,
                part.value->>'topic' AS topic, part.value->>'partition' AS partition_id,
                part.value->>'startOffset' AS start_offset, part.value->>'endOffset' AS end_offset,
                (jsonb_typeof(part.value) = 'object'
                    AND jsonb_exists_all(part.value, ARRAY['topic','partition','startOffset','endOffset'])
                    AND part.value - 'topic' - 'partition' - 'startOffset' - 'endOffset' = '{}'::jsonb
                    AND jsonb_typeof(part.value->'topic') = 'string'
                    AND jsonb_typeof(part.value->'partition') = 'number'
                    AND jsonb_typeof(part.value->'startOffset') = 'number'
                    AND jsonb_typeof(part.value->'endOffset') = 'number') AS exact_range
            FROM write_commit_receipts receipt
            CROSS JOIN LATERAL jsonb_array_elements(receipt.cdc_offset_ranges)
                WITH ORDINALITY AS part(value,ordinal)
            WHERE receipt.commit_fingerprint=? AND receipt.tenant_id=? AND receipt.cdc_stream_id=?
                AND receipt.cdc_source_epoch=? AND receipt.cdc_write AND receipt.state='COMMITTED'
                AND (receipt.write_mode<>'CDC_EVENT_APPEND' OR realtime_event_terminal_cohort(
                    receipt.query_id,receipt.commit_fingerprint,receipt.base_snapshot_id,
                    receipt.cdc_event_time_evidence,NULL))
            ORDER BY part.ordinal
            FOR SHARE OF receipt
            """;

    private static final String PROTECT_ORIGINAL_POSITION = """
            WITH requested AS MATERIALIZED (
                SELECT topic, partition_id::text AS partition_id
                FROM unnest(?::varchar[], ?::integer[]) AS p(topic,partition_id)
            )
            SELECT EXISTS (
                SELECT 1 FROM write_commit_receipts r
                CROSS JOIN LATERAL jsonb_array_elements(r.cdc_offset_ranges) AS part
                JOIN requested p ON part->>'topic'=p.topic AND part->>'partition'=p.partition_id
                WHERE r.tenant_id=? AND r.cdc_stream_id=? AND r.cdc_source_epoch=? AND r.cdc_write
                    AND r.state IN ('PENDING','COMMITTED'))
            """;
    private static final String BIND_SOURCE_INCARNATION = """
            UPDATE ingestion_stream_state SET source_incarnation=?
            WHERE stream_name=? AND tenant_id=? AND checkpoint_id=? AND epoch=? AND lifecycle_state='RUNNING'
                AND coordinator_id IS NOT DISTINCT FROM ? AND source_incarnation IS NULL
            """;
    private static final String INSERT_INITIAL_POSITION = """
            INSERT INTO ingestion_stream_offsets
                (stream_name,topic,partition_id,committed_offset,updated_at,initial_position)
            VALUES (?,?,?,?,statement_timestamp(),jsonb_build_object(
                'checkpointId',?::text,'provider',?::text,'origin',?::text,
                'beginOffset',?::bigint,'endOffset',?::bigint,'nextOffset',?::bigint))
            ON CONFLICT (stream_name,topic,partition_id) DO NOTHING
            """;

    private final DataSource dataSource;

    public JdbcStreamOffsetStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource must not be null");
    }

    /**
     * Acknowledge only the exact compact committed receipt while holding the current stream checkpoint row.
     * Returns the full authoritative offset snapshot, including progress already acknowledged by a peer.
     */
    @Override
    public Map<TopicPartitionOffset, Long> acknowledgeCommitted(StreamState expected, String commitFingerprint) {
        Objects.requireNonNull(expected, "expected must not be null");
        if (!Sha256Digests.isSha256Hex(commitFingerprint)) {
            throw new IllegalArgumentException("CDC acknowledgement requires an exact commit fingerprint");
        }
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                String incarnation = lockCurrentCheckpoint(connection, expected);
                var current = new LinkedHashMap<TopicPartitionOffset, Long>();
                var before = new LinkedHashMap<TopicPartitionOffset, Long>();
                var advances = observeCommittedRanges(connection, expected, incarnation,
                        commitFingerprint, current, before);
                if (!advances.isEmpty()) {
                    JdbcCdcWatermarkProgress.apply(connection, expected, commitFingerprint, before);
                    acknowledgeOffsets(connection, expected, advances);
                }
                connection.commit();
                return Map.copyOf(current);
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new StreamingStoreException("Failed to acknowledge committed CDC receipt for stream="
                    + expected.streamName(), failure);
        }
    }

    /**
     * Freeze the exact observed physical source and the complete next-offset vector.
     * An unknown historical checkpoint with progress cannot be reassociated.
     * Subsequent observations, including idle cycles, verify the original immutable identity.
     */
    @Override
    public Map<TopicPartitionOffset, Long> freezeObservedPositions(StreamState expected,
            CdcSourceInventory inventory, Map<TopicPartitionOffset, CdcInitialPosition> observed) {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(inventory, "inventory");
        if (!expected.sourceProvider().equals(inventory.provider())) {
            throw new IllegalArgumentException("CDC observed physical source differs from its configured provider");
        }
        var requested = Map.copyOf(observed);
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                String incarnation = lockCurrentCheckpoint(connection, expected);
                var current = readOffsets(connection, expected.streamName(), true);
                if (incarnation == null) {
                    if (!current.isEmpty()) {
                        throw new IllegalStateException("CDC historical checkpoint physical source is unknown");
                    }
                    bindSourceIncarnation(connection, expected, inventory.incarnation());
                } else if (!incarnation.equals(inventory.incarnation())) {
                    throw new IllegalStateException(
                            "CDC observed source differs from its original physical incarnation");
                }
                var missing = new LinkedHashMap<>(requested);
                missing.keySet().removeAll(current.keySet());
                requireInitialObservations(inventory, missing);
                if (!missing.isEmpty()) {
                    requireNoOriginalPartitionReceipt(connection, expected, missing.keySet());
                    try (var insert = connection.prepareStatement(INSERT_INITIAL_POSITION)) {
                        for (var entry : missing.entrySet()) {
                            bindInitialPosition(insert, expected, entry.getKey(), entry.getValue());
                            insert.addBatch();
                        }
                        insert.executeBatch();
                    }
                }
                var frozen = Map.copyOf(readOffsets(connection, expected.streamName(), true));
                requireCompleteObservedPositions(inventory, frozen);
                connection.commit();
                return frozen;
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new StreamingStoreException("Failed to freeze exact CDC physical source and positions for stream="
                    + expected.streamName(), failure);
        }
    }

    private static void bindSourceIncarnation(Connection connection, StreamState expected, String incarnation)
            throws SQLException {
        try (var statement = connection.prepareStatement(BIND_SOURCE_INCARNATION)) {
            statement.setString(1, incarnation);
            statement.setString(2, expected.streamName());
            statement.setString(3, expected.tenantId());
            statement.setString(4, expected.checkpointId());
            statement.setLong(5, expected.epoch());
            statement.setString(6, expected.coordinatorId());
            if (statement.executeUpdate() != 1) {
                throw new StaleEpochException(expected.streamName(), expected.epoch());
            }
        }
    }

    private static void requireInitialObservations(CdcSourceInventory inventory,
            Map<TopicPartitionOffset, CdcInitialPosition> missing) {
        var extents = new java.util.HashMap<TopicPartitionOffset, CdcSourceInventory.PartitionExtent>();
        for (var extent : inventory.partitions()) {
            extents.put(new TopicPartitionOffset(extent.topic(), extent.partition()), extent);
        }
        for (var entry : missing.entrySet()) {
            var partition = entry.getKey();
            var position = entry.getValue();
            var extent = extents.get(partition);
            if (extent == null) {
                throw new IllegalStateException("CDC initial position has no observed physical partition");
            }
            if (extent.beginOffset() < position.beginOffset() || extent.endOffset() < position.endOffset()
                    || !extent.contains(partition.topic(), partition.partition(), position.nextOffset(),
                            position.nextOffset())) {
                throw new IllegalStateException("CDC initial position differs from its observed source bounds");
            }
        }
    }

    private static void requireCompleteObservedPositions(CdcSourceInventory inventory,
            Map<TopicPartitionOffset, Long> positions) {
        if (positions.size() != inventory.partitions().size()) {
            throw new IllegalStateException("CDC checkpoint differs from its complete observed source inventory");
        }
        for (var extent : inventory.partitions()) {
            Long next = positions.get(new TopicPartitionOffset(extent.topic(), extent.partition()));
            if (next == null || !extent.contains(extent.topic(), extent.partition(), next, next)) {
                throw new IllegalStateException("CDC checkpoint position is outside its original observed source");
            }
        }
    }

    private static void requireNoOriginalPartitionReceipt(Connection connection, StreamState expected,
            java.util.Set<TopicPartitionOffset> partitions) throws SQLException {
        try (var guard = connection.prepareStatement(PROTECT_ORIGINAL_POSITION)) {
            String[] topics = new String[partitions.size()];
            Integer[] ids = new Integer[partitions.size()];
            int index = 0;
            for (var partition : partitions) {
                topics[index] = partition.topic();
                ids[index++] = partition.partition();
            }
            guard.setArray(1, connection.createArrayOf("varchar", topics));
            guard.setArray(2, connection.createArrayOf("integer", ids));
            guard.setString(3, expected.tenantId());
            guard.setString(4, expected.streamName());
            guard.setString(5, expected.checkpointId());
            try (var result = guard.executeQuery()) {
                if (!result.next() || result.getBoolean(1)) {
                    throw new IllegalStateException("CDC original partition receipt must be reconciled before "
                            + "initialization");
                }
            }
        }
    }

    private static void bindInitialPosition(PreparedStatement statement, StreamState expected,
            TopicPartitionOffset partition, CdcInitialPosition position) throws SQLException {
        statement.setString(1, expected.streamName());
        statement.setString(2, partition.topic());
        statement.setInt(3, partition.partition());
        statement.setLong(4, position.nextOffset());
        statement.setString(5, expected.checkpointId());
        statement.setString(6, expected.sourceProvider());
        statement.setString(7, position.origin().name());
        statement.setLong(8, position.beginOffset());
        statement.setLong(9, position.endOffset());
        statement.setLong(10, position.nextOffset());
    }

    /** Internal qualified enrollment only. No SQL/REST registration or default policy. */
    @Override
    public void enrollWatermarkPolicy(StreamState expected, CdcWatermarkPolicy policy) {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(policy, "policy");
        try (var connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                String incarnation = lockCurrentCheckpoint(connection, expected);
                if (!policy.inventory().provider().equals(expected.sourceProvider())
                        || !policy.inventory().incarnation().equals(incarnation)) {
                    throw new IllegalStateException("CDC watermark policy differs from its original physical source");
                }
                JdbcCdcWatermarkProgress.enroll(connection, expected, policy);
                connection.commit();
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new StreamingStoreException("Failed to enroll exact CDC watermark policy", failure);
        }
    }

    /** Internal original source policy; absence never qualifies a watermark. */
    @Override
    public Optional<CdcWatermarkPolicy> watermarkEnrollment(StreamState stream) {
        try (var connection = dataSource.getConnection()) {
            return JdbcCdcWatermarkProgress.enrollment(connection, stream);
        } catch (SQLException failure) {
            throw new StreamingStoreException("Failed to read CDC watermark policy", failure);
        }
    }

    /** Internal exact status, separating the historical frontier from current eligibility. */
    @Override
    public Optional<CdcWatermarkSnapshot> watermarkSnapshot(StreamState stream) {
        try (var connection = dataSource.getConnection()) {
            return JdbcCdcWatermarkProgress.snapshot(connection, stream);
        } catch (SQLException failure) {
            throw new StreamingStoreException("Failed to read CDC watermark progress", failure);
        }
    }

    private static String lockCurrentCheckpoint(Connection connection, StreamState expected) throws SQLException {
        try (var statement = connection.prepareStatement(LOCK_CURRENT_CHECKPOINT)) {
            bindCurrentCheckpoint(statement, expected);
            statement.setString(5, expected.coordinatorId());
            try (var row = statement.executeQuery()) {
                if (!row.next() || !expected.sourceFormat().equals(row.getString("source_format"))
                        || !expected.sourceProvider().equals(row.getString("source_provider"))
                        || !expected.sourceProperties().equals(JdbcStreamStateStore.deserializeMap(
                                row.getString("source_properties")))) {
                    throw new StaleEpochException(expected.streamName(), expected.epoch());
                }
                return row.getString("source_incarnation");
            }
        }
    }

    private static Map<TopicPartitionOffset, Long> observeCommittedRanges(Connection connection, StreamState expected,
            String incarnation, String fingerprint, Map<TopicPartitionOffset, Long> current,
            Map<TopicPartitionOffset, Long> before)
            throws SQLException {
        var advances = new LinkedHashMap<TopicPartitionOffset, Long>();
        try (var statement = connection.prepareStatement(READ_COMMITTED_RANGES)) {
            statement.setString(1, fingerprint);
            statement.setString(2, expected.tenantId());
            statement.setString(3, expected.streamName());
            statement.setString(4, expected.checkpointId());
            try (var ranges = statement.executeQuery()) {
                if (!ranges.next()) {
                    throw new IllegalStateException("No exact committed CDC receipt for the current checkpoint");
                }
                // Lock order: current checkpoint, committed receipt, then its offset inventory.
                before.putAll(readOffsets(connection, expected.streamName(), true));
                current.putAll(before);
                TopicPartitionOffset previous = null;
                long previousEnd = 0;
                do {
                    var format = ranges.getString("observed_format");
                    String provider = ranges.getString("cdc_source_provider");
                    String physical = ranges.getString("cdc_source_incarnation");
                    if (!ranges.getBoolean("exact_range")
                            || (format != null && !expected.sourceFormat().equals(format))
                            || !Objects.equals(incarnation, physical)
                            || !Objects.equals(incarnation == null ? null : expected.sourceProvider(), provider)) {
                        throw new IllegalStateException("CDC receipt differs from its admitted source");
                    }
                    var partition = new TopicPartitionOffset(ranges.getString("topic"),
                            Math.toIntExact(readOffset(ranges, "partition_id")));
                    long start = readOffset(ranges, "start_offset");
                    long end = readOffset(ranges, "end_offset");
                    if (end <= start || (previous != null && partitionOrder(previous, partition) > 0)
                            || (partition.equals(previous) && start < previousEnd)) {
                        throw new IllegalStateException("CDC committed receipt has noncanonical ranges");
                    }
                    if (incarnation != null && !current.containsKey(partition)) {
                        throw new IllegalStateException("CDC observed source receipt has no original initial position");
                    }
                    long saved = current.getOrDefault(partition, 0L);
                    if (saved < start) {
                        throw new IllegalStateException("CDC committed receipt has a gap before " + fingerprint);
                    }
                    if (saved < end) {
                        current.put(partition, end);
                        advances.put(partition, end);
                    }
                    previous = partition;
                    previousEnd = end;
                } while (ranges.next());
            }
        }
        return advances;
    }

    private static int partitionOrder(TopicPartitionOffset left, TopicPartitionOffset right) {
        int topic = left.topic().compareTo(right.topic());
        return topic == 0 ? Integer.compare(left.partition(), right.partition()) : topic;
    }

    private static long readOffset(ResultSet row, String column) throws SQLException {
        String text = row.getString(column);
        try {
            long value = Long.parseLong(text);
            if (value < 0 || !Long.toString(value).equals(text)) {
                throw new NumberFormatException("Not a canonical nonnegative integer");
            }
            return value;
        } catch (NumberFormatException failure) {
            throw new SQLException("Malformed committed CDC receipt " + column, failure);
        }
    }

    private static void acknowledgeOffsets(Connection connection, StreamState expected,
            Map<TopicPartitionOffset, Long> offsets) throws SQLException {
        try (var statement = connection.prepareStatement(ACKNOWLEDGE_OFFSETS)) {
            bindCurrentCheckpoint(statement, expected);
            bindAcknowledgedOffsets(connection, statement, offsets);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !result.getBoolean(1)) {
                    throw new StaleEpochException(expected.streamName(), expected.epoch());
                }
            }
        }
    }

    private static void bindCurrentCheckpoint(PreparedStatement statement, StreamState expected) throws SQLException {
        statement.setString(1, expected.streamName());
        statement.setString(2, expected.tenantId());
        statement.setString(3, expected.checkpointId());
        statement.setLong(4, expected.epoch());
    }

    private static void bindAcknowledgedOffsets(Connection conn, PreparedStatement statement,
            Map<TopicPartitionOffset, Long> offsets) throws SQLException {
        String[] topics = new String[offsets.size()];
        Integer[] partitions = new Integer[offsets.size()];
        Long[] committed = new Long[offsets.size()];
        int index = 0;
        for (var entry : offsets.entrySet()) {
            topics[index] = entry.getKey().topic();
            partitions[index] = entry.getKey().partition();
            committed[index++] = Objects.requireNonNull(entry.getValue(), "committedOffset");
        }
        statement.setArray(5, conn.createArrayOf("varchar", topics));
        statement.setArray(6, conn.createArrayOf("integer", partitions));
        statement.setArray(7, conn.createArrayOf("bigint", committed));
    }

    /**
     * Advisory order for the next bounded publication. The stored timestamp changes only
     * on initial positioning or an actual advancing committed acknowledgement. A replay
     * that leaves offsets unchanged also leaves this order unchanged.
     * The exact current stream revision is checked; these keys never supply offset authority.
     */
    @Override
    public List<TopicPartitionOffset> partitionAdvanceOrder(StreamState expected) {
        Objects.requireNonNull(expected, "expected stream");
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                lockCurrentCheckpoint(connection, expected);
                var order = readPartitionAdvanceOrder(connection, expected.streamName());
                connection.commit();
                return List.copyOf(order);
            } catch (SQLException | RuntimeException | Error failure) {
                rollbackAfterFailure(connection, failure);
                throw failure;
            }
        } catch (SQLException failure) {
            throw new StreamingStoreException("Failed to read CDC scheduling order for stream="
                    + expected.streamName(), failure);
        }
    }

    private static List<TopicPartitionOffset> readPartitionAdvanceOrder(Connection connection, String streamName)
            throws SQLException {
        var order = new ArrayList<TopicPartitionOffset>();
        try (var statement = connection.prepareStatement("""
                SELECT topic, partition_id FROM ingestion_stream_offsets
                WHERE stream_name=? ORDER BY updated_at,topic COLLATE "C",partition_id
                """)) {
            statement.setString(1, streamName);
            try (var rows = statement.executeQuery()) {
                while (rows.next()) {
                    order.add(new TopicPartitionOffset(rows.getString("topic"), rows.getInt("partition_id")));
                }
            }
        }
        return order;
    }

    /** Load the last durable next offsets, without advancing the checkpoint. */
    @Override
    public Map<TopicPartitionOffset, Long> loadOffsets(String streamName) {
        Objects.requireNonNull(streamName, "streamName must not be null");
        try (Connection connection = dataSource.getConnection()) {
            return Map.copyOf(readOffsets(connection, streamName, false));
        } catch (SQLException failure) {
            throw new StreamingStoreException("Failed to load offsets for stream=" + streamName, failure);
        }
    }

    private static Map<TopicPartitionOffset, Long> readOffsets(Connection connection, String streamName,
            boolean lock) throws SQLException {
        try (var statement = lock ? connection.prepareStatement(LOCK_OFFSETS)
                : connection.prepareStatement(READ_OFFSETS)) {
            statement.setString(1, streamName);
            try (var rows = statement.executeQuery()) {
                var result = new LinkedHashMap<TopicPartitionOffset, Long>();
                while (rows.next()) {
                    var partition = new TopicPartitionOffset(rows.getString("topic"), rows.getInt("partition_id"));
                    long offset = rows.getLong("committed_offset");
                    if (lock && offset < 0) {
                        throw new IllegalStateException("CDC checkpoint has a negative persisted offset");
                    }
                    result.put(partition, offset);
                }
                return result;
            }
        }
    }

}
