package org.pangrova.shuffle.server;

import org.pangrova.shuffle.server.enums.ShuffleAllocationState;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import javax.sql.DataSource;

import org.pangrova.shuffle.server.authority.ExecutionAnchorFence;
import org.pangrova.shuffle.server.ShuffleObjectStorage.ManifestWriteReceipt;

import static org.pangrova.shuffle.server.PostgresShuffleRecords.claimSealedCleanup;
import static org.pangrova.shuffle.server.PostgresShuffleRecords.lockExpiredCleanupScope;
import static org.pangrova.shuffle.server.PostgresShuffleRecords.requireCleanupPageLimit;
import static org.pangrova.shuffle.server.ShuffleServiceModel.Allocation;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupCommand;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupLease;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupPlan;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupReceipt;
import static org.pangrova.shuffle.server.ShuffleServiceModel.CleanupStart;
import static org.pangrova.shuffle.server.ShuffleServiceModel.FinalizeCommand;
import static org.pangrova.shuffle.server.ShuffleServiceModel.FinalizeResult;
import static org.pangrova.shuffle.server.ShuffleServiceModel.FinalizedPartition;
import static org.pangrova.shuffle.server.ShuffleServiceModel.FinalizedObservation;
import static org.pangrova.shuffle.server.ShuffleServiceModel.PartitionPublication;
import static org.pangrova.shuffle.server.persistence.JdbcTransactions.transaction;

/** Durable finalization and cleanup transitions sharing the shuffle transaction authority. */
final class PostgresShuffleLifecycleTransitions {
    private static final long MAX_SWEEP_INTERVAL_MILLIS = 3_600_000L;
    private static final String UNCERTAIN_SWEEP_RENEW_SQL =
            "UPDATE shuffle_uncertain_write_tombstone SET "
                    + "lease_expires_at = clock_timestamp() + (? * INTERVAL '1 millisecond') "
                    + "WHERE shuffle_id = ? AND lease_owner = ?::uuid "
                    + "AND lease_expires_at > clock_timestamp()";
    private static final String UNCERTAIN_SWEEP_COMPLETE_SQL =
            "UPDATE shuffle_uncertain_write_tombstone SET "
                    + "next_sweep_at = CASE WHEN final_sweep THEN NULL "
                    + "ELSE clock_timestamp() + (? * INTERVAL '1 millisecond') END, "
                    + "lease_owner = NULL, lease_expires_at = NULL, final_sweep = FALSE "
                    + "WHERE shuffle_id = ? AND lease_owner = ?::uuid "
                    + "AND lease_expires_at > clock_timestamp()";
    private final DataSource dataSource;

    PostgresShuffleLifecycleTransitions(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    FinalizeResult finalizeShuffle(FinalizeCommand command) {
        return transaction(dataSource, connection -> {
            String queryId = ExecutionAnchorFence.queryIdForShuffle(
                    connection, command.shuffleId());
            PostgresShuffleStore.requireActiveOwner(connection, queryId, command.fence().owner());
            Allocation allocation = PostgresShuffleRecords.findAllocation(
                    connection, command.shuffleId(), true)
                    .orElseThrow(() -> new IllegalArgumentException("shuffle does not exist"));
            requireFinalizeFence(allocation, command);
            if (allocation.state() == ShuffleAllocationState.FINALIZED) {
                return readFinalization(connection, allocation);
            }
            PostgresShuffleRecords.requireRegistered(allocation);
            PostgresShuffleStore.requireNoCleanupIntent(connection, queryId);
            requireFinalizedPartitions(connection, allocation, command.partitions());
            storeFinalization(connection, command);
            markFinalized(connection, allocation);
            return result(allocation, command.partitions().stream().map(PartitionPublication::partition).toList());
        });
    }

    FinalizeResult observeFinalized(FinalizedObservation request) {
        return transaction(dataSource, connection -> {
            var original = request.original();
            ExecutionAnchorFence.requireLiveOwner(connection, original.queryId(), request.observingOwner(), true);
            var scope = PostgresShuffleStore.lockExistingQueryScope(connection, original.queryId());
            if (scope == null || !"ACTIVE".equals(scope.state()) || !scope.owner().equals(request.issuedOwner())) {
                throw new IllegalStateException("Original Shuffle query scope is not retained");
            }
            PostgresShuffleStore.requireNoCleanupIntent(connection, original.queryId());
            requireRetainedObservation(connection, scope.cleanupExpiresAtMs());
            var allocation = PostgresShuffleRecords.findAllocation(connection, original.shuffleId(), true)
                    .orElseThrow(() -> new IllegalStateException("Original Shuffle allocation is missing"));
            request.requireOriginal(allocation);
            var finalized = readFinalization(connection, allocation);
            if (finalized.partitions().size() != allocation.shape().partitionCount()) {
                throw new IllegalStateException("Original Shuffle publication is missing finalized partitions");
            }
            for (int index = 0; index < finalized.partitions().size(); index++) {
                if (finalized.partitions().get(index).partitionId() != index) {
                    throw new IllegalStateException("Original Shuffle publication partition identity differs");
                }
            }
            return finalized;
        });
    }

    private static void requireRetainedObservation(Connection connection, long cleanupExpiry) throws SQLException {
        // The scope row is locked. Re-evaluate the server clock after acquiring that lock.
        String sql = "SELECT ? > (extract(epoch FROM clock_timestamp()) * 1000)::bigint";
        try (var statement = connection.prepareStatement(sql)) {
            statement.setLong(1, cleanupExpiry);
            try (var result = statement.executeQuery()) {
                if (!result.next() || !result.getBoolean(1)) {
                    throw new IllegalStateException("Original Shuffle retention expired before observation");
                }
            }
        }
    }

    String beginManifestWrite(Allocation selected, String key, long recoveryDelayMs) {
        return transaction(dataSource, connection -> {
            String queryId = selected.identity().queryId();
            String shuffleId = selected.identity().shuffleId();
            PostgresShuffleStore.requireActiveOwner(connection, queryId, selected.owner());
            Allocation current = PostgresShuffleRecords.findAllocation(connection, shuffleId, true)
                    .orElseThrow(() -> new IllegalStateException("shuffle does not exist"));
            if (!current.identity().equals(selected.identity())) {
                throw new SecurityException("manifest upload allocation has changed");
            }
            long winnerVersion = current.metadataVersion();
            if (current.state() == ShuffleAllocationState.FINALIZED) {
                // A concurrent publication of this winner set already advanced the metadata version.
                winnerVersion--;
            } else {
                PostgresShuffleRecords.requireRegistered(current);
            }
            if (winnerVersion != selected.metadataVersion()) {
                throw new IllegalStateException("shuffle winner set changed during manifest upload");
            }
            return PostgresShuffleRecords.reserveWriteIntent(connection, queryId, shuffleId, key, recoveryDelayMs);
        });
    }

    void settleManifestWrite(String reservation, String shuffleId, String key) {
        // Keep an exact late acknowledgement even when the writer may no longer publish.
        if (!removeManifestReservation(reservation, shuffleId, key)) {
            throw new SecurityException("shuffle manifest write reservation expired or was lost");
        }
    }

    void settleRejectedManifestWrite(String reservation, String shuffleId, String key) {
        removeManifestReservation(reservation, shuffleId, key);
    }

    private boolean removeManifestReservation(String reservation, String shuffleId, String key) {
        return transaction(dataSource, connection -> {
            String sql = """
                    DELETE FROM shuffle_write_intent
                    WHERE reservation_id = ?::uuid AND shuffle_id = ? AND object_key = ?
                    RETURNING recovery_after > clock_timestamp()
                    """;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, reservation);
                statement.setString(2, shuffleId);
                statement.setString(3, key);
                try (ResultSet row = statement.executeQuery()) {
                    return row.next() && row.getBoolean(1);
                }
            }
        });
    }

    void settleVisibleManifestWrites(String shuffleId, List<ManifestWriteReceipt> receipts) {
        transaction(dataSource, connection -> {
            // The tombstone proves admission is sealed. Commit the observation before destroying it.
            String sql = """
                    DELETE FROM shuffle_write_intent i
                    USING unnest(?::varchar[], ?::uuid[]) AS receipt(object_key, reservation_id)
                    WHERE i.shuffle_id = ? AND i.object_key = receipt.object_key
                      AND i.reservation_id = receipt.reservation_id AND i.recovery_after <= clock_timestamp()
                      AND EXISTS (
                          SELECT 1 FROM shuffle_uncertain_write_tombstone t WHERE t.shuffle_id = i.shuffle_id
                      )
                    """;
            var objectKeys = connection.createArrayOf("varchar", receipts.stream()
                    .map(ManifestWriteReceipt::objectKey).toArray(String[]::new));
            try {
                var reservations = connection.createArrayOf("uuid", receipts.stream()
                        .map(ManifestWriteReceipt::reservationId).toArray(UUID[]::new));
                try (PreparedStatement statement = connection.prepareStatement(sql)) {
                    statement.setArray(1, objectKeys);
                    statement.setArray(2, reservations);
                    statement.setString(3, shuffleId);
                    statement.executeUpdate();
                } finally {
                    reservations.free();
                }
            } finally {
                objectKeys.free();
            }
            return null;
        });
    }

    CleanupStart beginCleanup(CleanupCommand command, CleanupLease lease) {
        String queryId = command.queryId();
        CleanupAdmission admission = transaction(dataSource, connection -> {
            ExecutionAnchorFence.lockCleanupOwner(connection, queryId, command.owner());
            PostgresShuffleStore.QueryScope scope = PostgresShuffleStore.lockExistingQueryScope(connection, queryId);
            if (scope == null) {
                return new CleanupAdmission(PostgresShuffleRecords.recordEmptyScopeConvergence(
                        connection, command), null);
            }
            PostgresShuffleStore.adoptOwnerIfFenced(connection, queryId, scope.owner(), command.owner());
            CleanupIo io = cleanupIo(connection, queryId);
            if (io.pendingReason() != null) {
                PostgresShuffleRecords.sealCleanupAdmission(connection, command, null);
                return new CleanupAdmission(null, io.pendingReason());
            }
            if ("ACTIVE".equals(scope.state())) {
                PostgresShuffleRecords.sealCleanupAdmission(connection, command, lease);
            } else {
                claimSealedCleanup(connection, queryId, scope.cleanupLeaseExpiresAtMs(), lease);
            }
            return new CleanupAdmission(new CleanupPlan(queryId, lease.owner(), io.recoverWrites()), null);
        });
        // Preserve the committed admission seal even when existing I/O delays deletion.
        if (admission.pendingReason() != null) throw new IllegalStateException(admission.pendingReason());
        return admission.start();
    }

    private record CleanupAdmission(CleanupStart start, String pendingReason) {}

    Optional<CleanupPlan> beginExpiredCleanup(CleanupLease lease) {
        return transaction(dataSource, connection -> {
            var scope = lockExpiredCleanupScope(connection, lease.nowMs());
            if (scope == null) return Optional.empty();
            String queryId = scope.queryId();
            CleanupIo io = cleanupIo(connection, queryId);
            if (io.pendingReason() != null) return Optional.empty();
            claimSealedCleanup(connection, queryId, scope.leaseExpiresAtMs(), lease);
            return Optional.of(new CleanupPlan(queryId, lease.owner(), io.recoverWrites()));
        });
    }

    Optional<String> claimUncertainSweep(String owner, long leaseMillis) {
        requireSweepInterval(leaseMillis);
        return transaction(dataSource, connection -> {
            // A final sweep needs positive drain evidence before the first object listing.
            String sql = """
                    WITH due AS MATERIALIZED (
                        SELECT t.shuffle_id FROM shuffle_uncertain_write_tombstone t
                        WHERE t.next_sweep_at <= clock_timestamp()
                          AND (t.lease_expires_at IS NULL OR t.lease_expires_at <= clock_timestamp())
                          AND NOT EXISTS (SELECT 1 FROM shuffle_allocation a WHERE a.shuffle_id = t.shuffle_id)
                        ORDER BY t.next_sweep_at, t.shuffle_id
                        FOR UPDATE OF t SKIP LOCKED LIMIT 1
                    )
                    UPDATE shuffle_uncertain_write_tombstone t
                    SET lease_owner = ?::uuid,
                        lease_expires_at = clock_timestamp() + (? * INTERVAL '1 millisecond'),
                        final_sweep = t.reservations_retained AND NOT EXISTS (
                            SELECT 1 FROM shuffle_write_intent i WHERE i.shuffle_id = t.shuffle_id
                        )
                    FROM due WHERE t.shuffle_id = due.shuffle_id
                    RETURNING t.shuffle_id
                    """;
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                statement.setString(1, owner);
                statement.setLong(2, leaseMillis);
                try (ResultSet row = statement.executeQuery()) {
                    return row.next() ? Optional.of(row.getString(1)) : Optional.empty();
                }
            }
        });
    }

    void renewUncertainSweep(String shuffleId, String owner, long leaseMillis) {
        requireSweepInterval(leaseMillis);
        transaction(dataSource, connection -> {
            updateUncertainSweep(connection, shuffleId, owner, false, leaseMillis);
            return null;
        });
    }

    void completeUncertainSweep(String shuffleId, String owner, long intervalMillis) {
        requireSweepInterval(intervalMillis);
        transaction(dataSource, connection -> {
            updateUncertainSweep(connection, shuffleId, owner, true, intervalMillis);
            return null;
        });
    }

    List<String> cleanupShuffles(
            CleanupPlan plan, String after, int limit, CleanupLease lease) {
        return transaction(dataSource, connection -> {
            requireCleanupPageLimit(limit);
            return PostgresShuffleRecords.cleanupShuffles(connection, plan, after, limit, lease);
        });
    }

    void renewCleanup(CleanupPlan plan, CleanupLease lease) {
        transaction(dataSource, connection -> {
            PostgresShuffleRecords.renewCleanup(connection, plan, lease);
            return null;
        });
    }

    CleanupReceipt completeCleanup(CleanupPlan plan) {
        return transaction(dataSource, connection -> PostgresShuffleRecords.completeCleanup(connection, plan));
    }

    private record CleanupIo(String pendingReason, boolean recoverWrites) {}

    private static CleanupIo cleanupIo(Connection connection, String queryId) throws SQLException {
        // The scope lock excludes new read pins and write grants. One cutoff classifies
        // both existing I/O and the reservations that need late-write compensation.
        String sql = """
                WITH cutoff AS MATERIALIZED (
                    SELECT clock_timestamp() AS now
                ), readers AS MATERIALIZED (
                    SELECT 1 FROM shuffle_read_pin CROSS JOIN cutoff
                    WHERE query_id = ? AND protect_until_ms > EXTRACT(EPOCH FROM cutoff.now) * 1000
                    LIMIT 1
                ), reservations AS MATERIALIZED (
                    SELECT i.shuffle_id, i.recovery_after > cutoff.now AS protected
                    FROM shuffle_write_intent i JOIN shuffle_allocation a USING (shuffle_id)
                    CROSS JOIN cutoff WHERE a.query_id = ? AND NOT EXISTS (SELECT 1 FROM readers)
                ), fenced AS (
                    INSERT INTO shuffle_uncertain_write_tombstone (shuffle_id, reservations_retained)
                    SELECT DISTINCT shuffle_id, TRUE FROM reservations WHERE NOT protected
                      AND NOT EXISTS (SELECT 1 FROM reservations WHERE protected)
                    ON CONFLICT (shuffle_id) DO NOTHING
                )
                SELECT CASE WHEN EXISTS (SELECT 1 FROM readers) THEN 'shuffle reads are still in progress'
                            WHEN EXISTS (SELECT 1 FROM reservations WHERE protected)
                            THEN 'shuffle writes are still in progress' END,
                       EXISTS (SELECT 1 FROM reservations)
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, queryId);
            statement.setString(2, queryId);
            try (ResultSet row = statement.executeQuery()) {
                row.next();
                return new CleanupIo(row.getString(1), row.getBoolean(2));
            }
        }
    }

    private static void updateUncertainSweep(
            Connection connection, String shuffleId, String owner,
            boolean complete, long intervalMillis) throws SQLException {
        String sql = complete ? UNCERTAIN_SWEEP_COMPLETE_SQL : UNCERTAIN_SWEEP_RENEW_SQL;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, intervalMillis);
            statement.setString(2, shuffleId);
            statement.setString(3, owner);
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("uncertain write sweep lease was lost");
            }
        }
    }

    private static void requireSweepInterval(long millis) {
        if (millis <= 0 || millis > MAX_SWEEP_INTERVAL_MILLIS) {
            throw new IllegalArgumentException("uncertain sweep interval is invalid");
        }
    }

    private static void requireFinalizeFence(Allocation allocation, FinalizeCommand command) {
        var fence = command.fence();
        fence.requireBinding(allocation);
        if (allocation.state() != ShuffleAllocationState.FINALIZED
                && allocation.metadataVersion() != fence.metadataVersion()) {
            throw new IllegalStateException("shuffle changed during finalization");
        }
    }

    private static void requireFinalizedPartitions(
            Connection connection, Allocation allocation, List<PartitionPublication> partitions)
            throws SQLException {
        if (partitions.size() != allocation.shape().partitionCount()) {
            throw new IllegalStateException("shuffle finalization lacks partition coverage");
        }
        Map<Integer, PartitionTotals> actual = readWinnerTotals(connection, allocation);
        HashSet<Integer> seen = new HashSet<>();
        for (PartitionPublication publication : partitions) {
            FinalizedPartition partition = publication.partition();
            if (partition.partitionId() < 0
                    || partition.partitionId() >= allocation.shape().partitionCount()
                    || !seen.add(partition.partitionId())) {
                throw new IllegalStateException("shuffle finalization partition is invalid");
            }
            PartitionTotals totals = actual.getOrDefault(
                    partition.partitionId(), PartitionTotals.EMPTY);
            if (partition.totalBytes() != totals.bytes()
                    || partition.totalRows() != totals.rows()
                    || partition.committedLastSequence() != totals.batchCount() - 1) {
                throw new IllegalStateException(
                        "shuffle finalization does not match committed batch metadata");
            }
        }
    }

    private static Map<Integer, PartitionTotals> readWinnerTotals(
            Connection connection, Allocation allocation) throws SQLException {
        String sql = """
                WITH cohort AS MATERIALIZED (
                    SELECT producer_partition_id, partition_totals FROM shuffle_producer_commit WHERE shuffle_id = ?
                ), coverage AS (
                    SELECT COUNT(*) AS producer_count, MIN(producer_partition_id) AS first_producer,
                           MAX(producer_partition_id) AS last_producer FROM cohort
                ), output AS (
                    SELECT totals.partition_totals[part.tuple_start] AS partition_id,
                           SUM(totals.partition_totals[part.tuple_start + 1]) AS batch_count,
                           SUM(totals.partition_totals[part.tuple_start + 2]) AS total_bytes,
                           SUM(totals.partition_totals[part.tuple_start + 3]) AS total_rows
                    FROM cohort totals CROSS JOIN LATERAL
                        generate_series(1, cardinality(totals.partition_totals), 4) AS part(tuple_start)
                    GROUP BY totals.partition_totals[part.tuple_start]
                )
                SELECT coverage.producer_count, coverage.first_producer, coverage.last_producer,
                       output.partition_id, output.total_bytes, output.total_rows, output.batch_count
                FROM coverage LEFT JOIN output ON TRUE
                """;
        Map<Integer, PartitionTotals> result = new HashMap<>();
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, allocation.identity().shuffleId());
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) throw new SQLException("missing shuffle producer coverage");
                int expected = allocation.shape().expectedProducerCount();
                if (rows.getLong("producer_count") != expected) {
                    throw new IllegalStateException("shuffle producer set is incomplete");
                }
                // The winner primary key makes each producer unique, so count and bounds prove coverage.
                if (rows.getInt("first_producer") != 0 || rows.getInt("last_producer") != expected - 1) {
                    throw new IllegalStateException("shuffle producer set is not contiguous");
                }
                do {
                    int partition = rows.getInt("partition_id");
                    if (!rows.wasNull()) {
                        if (partition < 0 || partition >= allocation.shape().partitionCount()) {
                            throw new IllegalStateException("winner totals contain an invalid output partition");
                        }
                        result.put(partition, new PartitionTotals(
                                rows.getLong("total_bytes"), rows.getLong("total_rows"), rows.getLong("batch_count")));
                    }
                } while (rows.next());
            }
        }
        return result;
    }

    private static void storeFinalization(Connection connection, FinalizeCommand command)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO shuffle_finalized_partition "
                        + "(shuffle_id, partition_id, total_bytes, total_rows, "
                        + "committed_last_sequence, output_checksum, manifest_root, read_ranges) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)")) {
            for (PartitionPublication publication : command.partitions()) {
                FinalizedPartition partition = publication.partition();
                statement.setString(1, command.shuffleId());
                statement.setInt(2, partition.partitionId());
                statement.setLong(3, partition.totalBytes());
                statement.setLong(4, partition.totalRows());
                statement.setLong(5, partition.committedLastSequence());
                statement.setBytes(6, partition.checksum());
                statement.setBytes(7, publication.manifestRoot());
                statement.setBytes(8, ShuffleReadRanges.encode(partition.readRanges()));
                statement.addBatch();
            }
            statement.executeBatch();
        }
    }

    private static void markFinalized(Connection connection, Allocation allocation)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE shuffle_allocation SET state = 'FINALIZED', "
                        + "finalized_at = CURRENT_TIMESTAMP, metadata_version = metadata_version + 1 "
                        + "WHERE shuffle_id = ?")) {
            statement.setString(1, allocation.identity().shuffleId());
            statement.executeUpdate();
        }
    }

    private static FinalizeResult readFinalization(Connection connection, Allocation allocation)
            throws SQLException {
        List<FinalizedPartition> partitions = new ArrayList<>();
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT partition_id, total_bytes, total_rows, committed_last_sequence, "
                        + "output_checksum, read_ranges FROM shuffle_finalized_partition "
                        + "WHERE shuffle_id = ? ORDER BY partition_id")) {
            statement.setString(1, allocation.identity().shuffleId());
            try (ResultSet rows = statement.executeQuery()) {
                while (rows.next()) {
                    partitions.add(new FinalizedPartition(
                            rows.getInt(1), rows.getLong(2), rows.getLong(3),
                            rows.getLong(4), rows.getBytes(5), ShuffleReadRanges.decode(rows.getBytes(6))));
                }
            }
        }
        return result(allocation, partitions);
    }

    private static FinalizeResult result(
            Allocation allocation, List<FinalizedPartition> partitions) {
        long totalBytes = partitions.stream().mapToLong(FinalizedPartition::totalBytes).sum();
        long totalRows = partitions.stream().mapToLong(FinalizedPartition::totalRows).sum();
        return new FinalizeResult(allocation.shape().expectedProducerCount(),
                allocation.shape().producerSetChecksum(), partitions, totalBytes, totalRows);
    }

    private record PartitionTotals(long bytes, long rows, long batchCount) {
        private static final PartitionTotals EMPTY = new PartitionTotals(0, 0, 0);
    }
}
