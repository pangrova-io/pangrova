package org.pangrova.persistence.streaming.postgresql;

import org.pangrova.common.cdc.CdcWatermarkPolicy;
import org.pangrova.common.cdc.CdcWatermarkPolicyJson;
import org.pangrova.streaming.api.checkpoint.StreamState;
import org.pangrova.streaming.api.checkpoint.TopicPartitionOffset;
import org.pangrova.streaming.api.watermark.CdcWatermarkSnapshot;
import org.pangrova.streaming.api.enums.CdcWatermarkState;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** Applies only original accepted receipt evidence inside the same current checkpoint offset transaction. */
final class JdbcCdcWatermarkProgress {
    private static final BigInteger NANOS_PER_SECOND = BigInteger.valueOf(1_000_000_000L);
    private static final BigInteger MIN_INSTANT = nanos(Instant.MIN);
    private static final BigInteger MAX_INSTANT = nanos(Instant.MAX);
    private static final int PARTITION_UPDATE_BATCH_SIZE = 256;

    private static final String SELECT_POLICY = """
            SELECT p.policy_id, p.source_format, p.enrollment::text, p.state, p.frontier_ns
            FROM cdc_watermark_policies p JOIN ingestion_stream_state s
                ON s.tenant_id=p.tenant_id AND s.stream_name=p.stream_name AND s.checkpoint_id=p.checkpoint_id
            WHERE p.tenant_id=? AND p.stream_name=? AND p.checkpoint_id=?
                AND s.epoch=? AND s.coordinator_id IS NOT DISTINCT FROM ? AND s.lifecycle_state='RUNNING'
            """;
    private static final String LOCK_POLICY = SELECT_POLICY + " FOR UPDATE OF p";
    private static final String INSERT_POLICY = """
            INSERT INTO cdc_watermark_policies (policy_id,tenant_id,stream_name,checkpoint_id,source_format,
                enrollment,state) VALUES (?,?,?,?,?,?::jsonb,'INITIALIZING')
            """;
    private static final String INSERT_PARTITION = """
            INSERT INTO cdc_watermark_partition_progress (policy_id,topic,partition_id,covered_offset)
            VALUES (?,?,?,0)
            """;
    private static final String LOCK_PARTITIONS = """
            SELECT topic,partition_id,covered_offset,max_event_ns FROM cdc_watermark_partition_progress
            WHERE policy_id=? ORDER BY topic,partition_id FOR UPDATE
            """;
    private static final String READ_RECEIPT = """
            SELECT cdc_watermark_policy_evidence::text
            FROM write_commit_receipts WHERE commit_fingerprint=? AND tenant_id=? AND cdc_stream_id=?
                AND cdc_source_epoch=? AND state='COMMITTED'
            """;
    private static final String READ_OBSERVATIONS = """
            SELECT obs.value->'range'->>'topic' AS topic,
                (obs.value->'range'->>'partition')::integer AS partition_id,
                (obs.value->'range'->>'startOffset')::bigint AS start_offset,
                (obs.value->'range'->>'endOffset')::bigint AS end_offset,
                (obs.value->>'missingEventTimes')::bigint AS missing,
                (obs.value->'earliest'->>'seconds')::numeric * 1000000000
                    + (obs.value->'earliest'->>'nanos')::numeric AS earliest_ns,
                (obs.value->'latest'->>'seconds')::numeric * 1000000000
                    + (obs.value->'latest'->>'nanos')::numeric AS latest_ns
            FROM write_commit_receipts receipt
            CROSS JOIN LATERAL jsonb_array_elements(receipt.cdc_event_time_evidence->'ranges')
                WITH ORDINALITY AS obs(value,ordinal)
            WHERE receipt.commit_fingerprint=? AND receipt.tenant_id=? AND receipt.cdc_stream_id=?
                AND receipt.cdc_source_epoch=? AND receipt.state='COMMITTED'
            ORDER BY obs.ordinal
            """;
    private static final String UPDATE_PARTITION = """
            UPDATE cdc_watermark_partition_progress AS p
            SET covered_offset=batch.covered_offset,max_event_ns=batch.max_event_ns,last_receipt_fingerprint=?
            FROM unnest(?::varchar[],?::integer[],?::bigint[],?::numeric[])
                AS batch(topic,partition_id,covered_offset,max_event_ns)
            WHERE p.policy_id=? AND p.topic=batch.topic AND p.partition_id=batch.partition_id
            """;
    private static final String UPDATE_POLICY = """
            UPDATE cdc_watermark_policies SET state=?,frontier_ns=?,last_receipt_fingerprint=? WHERE policy_id=?
            """;

    private JdbcCdcWatermarkProgress() {}

    static void enroll(Connection connection, StreamState stream, CdcWatermarkPolicy requested) throws SQLException {
        var existing = readPolicy(connection, stream, true);
        if (existing.isPresent()) {
            if (!existing.orElseThrow().policy().equals(requested)) {
                throw new IllegalStateException("CDC checkpoint already has a different immutable watermark policy");
            }
            return;
        }
        if (!stream.sourceProvider().equals(requested.inventory().provider())) {
            throw new IllegalArgumentException("CDC watermark policy belongs to a different source provider");
        }
        try (var header = connection.prepareStatement(INSERT_POLICY);
             var partition = connection.prepareStatement(INSERT_PARTITION)) {
            header.setObject(1, requested.policyId());
            header.setString(2, stream.tenantId());
            header.setString(3, stream.streamName());
            header.setString(4, stream.checkpointId());
            header.setString(5, stream.sourceFormat());
            header.setString(6, CdcWatermarkPolicyJson.encode(requested));
            header.executeUpdate();
            for (var extent : requested.inventory().partitions()) {
                partition.setObject(1, requested.policyId());
                partition.setString(2, extent.topic());
                partition.setInt(3, extent.partition());
                partition.addBatch();
            }
            partition.executeBatch();
        }
    }

    static Optional<CdcWatermarkPolicy> enrollment(Connection connection, StreamState stream) throws SQLException {
        return readPolicy(connection, stream, false).filter(header -> !header.state().blocked()).map(Header::policy);
    }

    static Optional<CdcWatermarkSnapshot> snapshot(Connection connection, StreamState stream) throws SQLException {
        return readPolicy(connection, stream, false).map(header -> new CdcWatermarkSnapshot(
                header.policy().policyId(), header.state(), Optional.ofNullable(header.frontier()).map(
                        JdbcCdcWatermarkProgress::instant)));
    }

    static void apply(Connection connection, StreamState stream, String fingerprint,
            Map<TopicPartitionOffset, Long> savedOffsets) throws SQLException {
        var existing = readPolicy(connection, stream, true);
        if (existing.isEmpty() || existing.orElseThrow().state().blocked()) {
            return;
        }
        var header = existing.orElseThrow();
        if (!header.sourceFormat().equals(stream.sourceFormat())) {
            updatePolicy(connection, header.policy().policyId(), CdcWatermarkState.BLOCKED_SOURCE_CHANGED,
                    header.frontier(), fingerprint);
            return;
        }
        var observed = readReceiptPolicy(connection, stream, fingerprint);
        var progress = readPartitions(connection, header.policy().policyId());
        var candidate = new Candidate(header, progress, savedOffsets, observed);
        if (candidate.blocked == null) {
            try (var statement = connection.prepareStatement(READ_OBSERVATIONS)) {
                bindReceipt(statement, stream, fingerprint);
                try (var rows = statement.executeQuery()) {
                    while (rows.next() && candidate.blocked == null) {
                        candidate.observe(new TopicPartitionOffset(rows.getString("topic"),
                                        rows.getInt("partition_id")), rows.getLong("start_offset"),
                                rows.getLong("end_offset"), rows.getLong("missing"),
                                numeric(rows, "earliest_ns"), numeric(rows, "latest_ns"));
                    }
                }
            }
        }
        settleCandidate(connection, header, fingerprint, candidate);
    }

    private static void settleCandidate(Connection connection, Header header, String fingerprint, Candidate candidate)
            throws SQLException {
        if (candidate.blocked != null) {
            updatePolicy(connection, header.policy().policyId(), candidate.blocked, header.frontier(), fingerprint);
            return;
        }
        if (candidate.updates.isEmpty()) {
            return; // Full exact replay cannot republish or regress a frontier.
        }
        var next = candidate.frontier();
        if (header.frontier() != null && (next == null || next.compareTo(header.frontier()) < 0)) {
            updatePolicy(connection, header.policy().policyId(), CdcWatermarkState.BLOCKED_COVERAGE,
                    header.frontier(), fingerprint);
            return;
        }
        if (next != null && (next.compareTo(MIN_INSTANT) < 0 || next.compareTo(MAX_INSTANT) > 0)) {
            updatePolicy(connection, header.policy().policyId(), CdcWatermarkState.BLOCKED_UNKNOWN, header.frontier(),
                fingerprint);
            return;
        }
        updatePartitions(connection, header.policy().policyId(), candidate.updates, fingerprint);
        updatePolicy(connection, header.policy().policyId(), next == null ? CdcWatermarkState.INITIALIZING
                : CdcWatermarkState.ACTIVE,
                next, fingerprint);
    }

    private static Optional<Header> readPolicy(Connection connection, StreamState stream, boolean lock)
            throws SQLException {
        try (var statement = lock ? connection.prepareStatement(LOCK_POLICY)
                : connection.prepareStatement(SELECT_POLICY)) {
            statement.setString(1, stream.tenantId());
            statement.setString(2, stream.streamName());
            statement.setString(3, stream.checkpointId());
            statement.setLong(4, stream.epoch());
            statement.setString(5, stream.coordinatorId());
            try (var row = statement.executeQuery()) {
                if (!row.next()) {
                    return Optional.empty();
                }
                var policy = CdcWatermarkPolicyJson.decode(row.getString("enrollment"));
                return Optional.of(new Header(policy, row.getString("source_format"), CdcWatermarkState.valueOf(
                        row.getString("state")), numeric(row, "frontier_ns")));
            }
        }
    }

    private static Optional<CdcWatermarkPolicy> readReceiptPolicy(Connection connection, StreamState stream,
            String fingerprint) throws SQLException {
        try (var statement = connection.prepareStatement(READ_RECEIPT)) {
            bindReceipt(statement, stream, fingerprint);
            try (var row = statement.executeQuery()) {
                if (!row.next()) {
                    throw new IllegalStateException("CDC watermark requires its exact committed receipt");
                }
                return Optional.ofNullable(row.getString(1)).map(CdcWatermarkPolicyJson::decode);
            }
        }
    }

    private static void bindReceipt(PreparedStatement statement, StreamState stream, String fingerprint)
            throws SQLException {
        statement.setString(1, fingerprint);
        statement.setString(2, stream.tenantId());
        statement.setString(3, stream.streamName());
        statement.setString(4, stream.checkpointId());
    }

    private static Map<TopicPartitionOffset, Point> readPartitions(Connection connection, UUID policyId)
            throws SQLException {
        try (var statement = connection.prepareStatement(LOCK_PARTITIONS)) {
            statement.setObject(1, policyId);
            try (var rows = statement.executeQuery()) {
                var points = new LinkedHashMap<TopicPartitionOffset, Point>();
                while (rows.next()) {
                    points.put(new TopicPartitionOffset(rows.getString("topic"), rows.getInt("partition_id")),
                            new Point(rows.getLong("covered_offset"), numeric(rows, "max_event_ns")));
                }
                return points;
            }
        }
    }

    private static void updatePartitions(Connection connection, UUID policyId, Map<TopicPartitionOffset, Point> points,
            String fingerprint) throws SQLException {
        try (var statement = connection.prepareStatement(UPDATE_PARTITION)) {
            statement.setString(1, fingerprint);
            statement.setObject(6, policyId);
            var pending = points.entrySet().iterator();
            for (int remaining = points.size(); remaining > 0;) {
                int count = Math.min(remaining, PARTITION_UPDATE_BATCH_SIZE);
                updatePartitionBatch(connection, statement, pending, count);
                remaining -= count;
            }
        }
    }

    /** Updates one fixed-size group inside the original offset acknowledgement transaction. */
    private static void updatePartitionBatch(Connection connection, PreparedStatement statement,
            Iterator<Map.Entry<TopicPartitionOffset, Point>> pending, int count) throws SQLException {
        var topics = new String[count];
        var partitions = new Integer[count];
        var offsets = new Long[count];
        var maxima = new BigDecimal[count];
        for (int i = 0; i < count; i++) {
            var item = pending.next();
            topics[i] = item.getKey().topic();
            partitions[i] = item.getKey().partition();
            offsets[i] = item.getValue().covered();
            maxima[i] = decimal(item.getValue().maximum());
        }
        var arguments = new Array[4];
        try {
            arguments[0] = connection.createArrayOf("varchar", topics);
            arguments[1] = connection.createArrayOf("integer", partitions);
            arguments[2] = connection.createArrayOf("bigint", offsets);
            arguments[3] = connection.createArrayOf("numeric", maxima);
            for (int i = 0; i < arguments.length; i++) statement.setArray(i + 2, arguments[i]);
            if (statement.executeUpdate() != count) {
                throw new IllegalStateException("CDC watermark lost enrolled partition progress");
            }
        } finally {
            for (var argument : arguments) {
                if (argument != null) argument.free();
            }
        }
    }

    private static void updatePolicy(Connection connection, UUID id, CdcWatermarkState state, BigInteger frontier,
            String fingerprint) throws SQLException {
        try (var statement = connection.prepareStatement(UPDATE_POLICY)) {
            statement.setString(1, state.name());
            statement.setBigDecimal(2, decimal(frontier));
            statement.setString(3, fingerprint);
            statement.setObject(4, id);
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("CDC watermark lost its original policy");
            }
        }
    }

    private static BigInteger numeric(ResultSet row, String label) throws SQLException {
        BigDecimal value = row.getBigDecimal(label);
        return value == null ? null : value.toBigIntegerExact();
    }

    private static BigDecimal decimal(BigInteger value) {
        return value == null ? null : new BigDecimal(value);
    }

    private static BigInteger nanos(Instant value) {
        return BigInteger.valueOf(value.getEpochSecond()).multiply(NANOS_PER_SECOND)
                .add(BigInteger.valueOf(value.getNano()));
    }

    private static Instant instant(BigInteger value) {
        var parts = value.divideAndRemainder(NANOS_PER_SECOND);
        return Instant.ofEpochSecond(parts[0].longValueExact(), parts[1].longValueExact());
    }

    private record Header(CdcWatermarkPolicy policy, String sourceFormat, CdcWatermarkState state, BigInteger
            frontier) {}

    private record Point(long covered, BigInteger maximum) {}

    /** Preview all partitions before any progress update; one invalid range blocks the complete policy transition. */
    private static final class Candidate {
        private final Header header;
        private final Map<TopicPartitionOffset, Point> previous;
        private final Map<TopicPartitionOffset, Point> updates = new LinkedHashMap<>();
        private final BigInteger delay;
        private CdcWatermarkState blocked;

        private Candidate(Header header, Map<TopicPartitionOffset, Point> previous,
                Map<TopicPartitionOffset, Long> savedOffsets, Optional<CdcWatermarkPolicy> observed) {
            this.header = header;
            this.previous = Map.copyOf(previous);
            var lateness = header.policy().allowedLateness();
            this.delay = BigInteger.valueOf(lateness.getSeconds()).multiply(NANOS_PER_SECOND)
                    .add(BigInteger.valueOf(lateness.getNano()));
            if (observed.isEmpty()) {
                blocked = CdcWatermarkState.BLOCKED_UNKNOWN;
                return;
            }
            var policy = observed.orElseThrow();
            if (!policy.policyId().equals(header.policy().policyId()) || !policy.allowedLateness().equals(lateness)
                    || !header.policy().inventory().sameMembership(policy.inventory())) {
                blocked = CdcWatermarkState.BLOCKED_SOURCE_CHANGED;
                return;
            }
            if (previous.size() != policy.inventory().partitions().size()
                    || !previous.keySet().containsAll(savedOffsets.keySet())) {
                blocked = CdcWatermarkState.BLOCKED_COVERAGE;
                return;
            }
            for (var extent : policy.inventory().partitions()) {
                var key = new TopicPartitionOffset(extent.topic(), extent.partition());
                var point = previous.get(key);
                if (point == null || point.covered() != savedOffsets.getOrDefault(key, 0L)
                        || extent.beginOffset() > point.covered() || extent.endOffset() < point.covered()) {
                    blocked = CdcWatermarkState.BLOCKED_COVERAGE;
                    return;
                }
            }
        }

        private void observe(TopicPartitionOffset key, long start, long end, long missing,
                BigInteger earliest, BigInteger latest) {
            var point = updates.getOrDefault(key, previous.get(key));
            if (point == null) {
                blocked = CdcWatermarkState.BLOCKED_SOURCE_CHANGED;
                return;
            }
            if (end <= point.covered()) {
                return;
            }
            if (start != point.covered()) {
                blocked = CdcWatermarkState.BLOCKED_COVERAGE;
                return;
            }
            if (missing != 0) {
                blocked = CdcWatermarkState.BLOCKED_UNKNOWN;
                return;
            }
            // Earlier contiguous ranges of this partition have known offset order even
            // when they share one receipt; extrema do not prove order within a range.
            if (earliest != null && ((point.maximum() != null
                    && earliest.compareTo(point.maximum().subtract(delay)) < 0)
                    || (header.frontier() != null && earliest.compareTo(header.frontier()) < 0))) {
                blocked = CdcWatermarkState.BLOCKED_LATE;
                return;
            }
            BigInteger maximum = point.maximum();
            if (latest != null && (maximum == null || latest.compareTo(maximum) > 0)) {
                maximum = latest;
            }
            updates.put(key, new Point(end, maximum));
        }

        private BigInteger frontier() {
            BigInteger result = null;
            for (var entry : previous.entrySet()) {
                var point = updates.getOrDefault(entry.getKey(), entry.getValue());
                if (point.maximum() == null) {
                    return null;
                }
                var frontier = point.maximum().subtract(delay);
                if (result == null || frontier.compareTo(result) < 0) {
                    result = frontier;
                }
            }
            return result;
        }
    }
}
