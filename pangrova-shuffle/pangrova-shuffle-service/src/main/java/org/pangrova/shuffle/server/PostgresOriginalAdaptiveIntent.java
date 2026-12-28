package org.pangrova.shuffle.server;

import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveLayoutHeader;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveShuffleIntent;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.shuffle.security.enums.CapabilityOperation;
import org.pangrova.shuffle.server.enums.ShuffleAllocationState;

import java.io.IOException;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.OptionalLong;

/** Evaluates the original adaptive compute scope without renewing the allocation or adopting any authority. */
final class PostgresOriginalAdaptiveIntent {
    private static final String FIND = """
            SELECT q.original_adaptive_compute_layout, q.original_adaptive_shuffle_intent,
                floor(extract(epoch FROM a.expires_at) * 1000)::bigint AS anchor_expiry,
                floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS now_ms,
                a.recovery_drain_state = 1 AND a.expires_at > clock_timestamp()
                AND NOT EXISTS (SELECT 1 FROM public.query_state_journal t WHERE t.query_id = q.query_id
                                AND t.state IN ('FINISHED', 'FAILED', 'CANCELLED'))
                AND NOT EXISTS (SELECT 1 FROM public.write_commit_journal w WHERE w.query_id = q.query_id)
                AS active
            FROM public.execution_anchor a JOIN public.query_state_journal q ON q.query_id = a.execution_id
            WHERE a.execution_id = ? AND a.owner_id = ? AND a.owner_incarnation = ? AND a.fencing_token = ?
                AND q.state = 'QUEUED' AND q.original_adaptive_compute_layout IS NOT NULL
            """;

    private PostgresOriginalAdaptiveIntent() { }

    /** Empty means this is not the stored adaptive COMPUTE; a positive match may never fall through on denial. */
    static OptionalLong grantDeadline(Connection connection, PostgresShuffleStore.QueryScope scope,
            ShuffleServiceModel.Allocation allocation, TaskAttemptId attempt, long expiry,
            CapabilityOperation operation, boolean coordinatorPeer) throws SQLException {
        return requireAccess(connection, scope, allocation, attempt, expiry, operation, coordinatorPeer, false, null);
    }

    record ReadSelection(int partition, org.pangrova.shuffle.api.ShuffleCommitReceipt.ReadRange range) {}

    static OptionalLong requireRead(Connection connection, PostgresShuffleStore.QueryScope scope,
            ShuffleServiceModel.Allocation allocation, TaskAttemptId attempt, long expiry,
            Integer partition, org.pangrova.shuffle.api.ShuffleCommitReceipt.ReadRange range) throws SQLException {
        return requireAccess(connection, scope, allocation, attempt, expiry, CapabilityOperation.READ, true,
                true, partition == null ? null : new ReadSelection(partition, range));
    }

    private static OptionalLong requireAccess(Connection connection, PostgresShuffleStore.QueryScope scope,
            ShuffleServiceModel.Allocation allocation, TaskAttemptId attempt, long expiry,
            CapabilityOperation operation, boolean coordinatorPeer, boolean requireIssued, ReadSelection selecting)
            throws SQLException {
        var owner = attempt.getExecutionOwner();
        try (var statement = connection.prepareStatement(FIND)) {
            statement.setString(1, attempt.getQueryOrJobId());
            statement.setString(2, owner.getOwnerId());
            statement.setString(3, owner.getOwnerIncarnation());
            statement.setLong(4, owner.getFencingToken());
            try (var row = statement.executeQuery()) {
                if (!row.next()) {
                    return OptionalLong.empty();
                }
                var layoutBytes = row.getBytes(1);
                var layout = OriginalAdaptiveLayoutHeader.inspect(layoutBytes);
                var bytes = row.getBytes(2);
                long anchorExpiry = row.getLong("anchor_expiry");
                long now = row.getLong("now_ms");
                boolean active = row.getBoolean("active");
                if (row.next()) {
                    throw new SecurityException("Ambiguous adaptive Shuffle authorization");
                }
                if (layout.computeStage() != attempt.getStageId()) {
                    return OptionalLong.empty();
                }
                if (!active || !coordinatorPeer || bytes == null || !scope.owner().equals(owner)) {
                    throw new SecurityException("Original adaptive Shuffle intent was not authorized");
                }
                var intent = OriginalAdaptiveShuffleIntent.decode(bytes);
                boolean writing = operation == CapabilityOperation.WRITE;
                String id = allocation.identity().shuffleId();
                if (!allocation.identity().queryId().equals(attempt.getQueryOrJobId())
                        || (writing && (allocation.state() != ShuffleAllocationState.REGISTERED
                                || allocation.identity().stageId() != layout.computeStage()
                                || allocation.identity().planEpoch() != intent.generation()))
                        || (!writing && (operation != CapabilityOperation.READ
                                || allocation.state() != ShuffleAllocationState.FINALIZED
                                || layout.inputs().stream().noneMatch(input -> id.equals(input.allocation())
                                        && input.producerStage() == allocation.identity().stageId()
                                        && input.generation() == allocation.identity().planEpoch())))) {
                    throw new SecurityException("Adaptive Shuffle differs from the original producer or gather");
                }
                int partition = attempt.getPartitionId();
                if (partition < 0 || partition >= intent.partitions().size()) {
                    throw new SecurityException("Adaptive Shuffle has no exact physical task");
                }
                long deadline = intent.partitions().get(partition).deadlineEpochMs();
                if (deadline <= now || deadline > Math.min(Math.min(expiry, anchorExpiry),
                        Math.min(scope.cleanupExpiresAtMs(), allocation.cleanupExpiresAtMs()))
                        || !intent.covers(attempt, id, deadline, writing)) {
                    throw new SecurityException("Adaptive Shuffle task or deadline does not match frozen intent");
                }
                PostgresShuffleStore.requireNoCleanupIntent(connection, attempt.getQueryOrJobId());
                if (requireIssued) {
                    if (deadline != expiry || (selecting != null
                            && !withinRecordedRange(layoutBytes, layout, id, partition, selecting))) {
                        throw new SecurityException("Adaptive read is outside the frozen physical partition mapping");
                    }
                    PostgresOriginalReadIntent.requireIssued(connection, attempt, deadline);
                }
                return OptionalLong.of(deadline);
            }
        } catch (IOException malformed) {
            throw new SQLException("Invalid original adaptive Shuffle intent", malformed);
        }
    }
    static OptionalLong requireWrite(Connection connection, String shuffleId, TaskAttemptId attempt)
            throws SQLException {
        var scope = PostgresShuffleStore.readExistingQueryScope(connection, attempt.getQueryOrJobId(), false);
        if (scope == null) {
            throw new SecurityException("Shuffle write requires an active query scope");
        }
        var allocation = PostgresShuffleRecords.findAllocation(connection, shuffleId, false)
                .orElseThrow(() -> new SecurityException("Shuffle write allocation is missing"));
        var deadline = grantDeadline(connection, scope, allocation, attempt, Long.MAX_VALUE,
                CapabilityOperation.WRITE, true);
        if (deadline.isPresent()) {
            PostgresOriginalReadIntent.requireIssued(connection, attempt, deadline.getAsLong());
        }
        return deadline;
    }

    private static boolean withinRecordedRange(byte[] layoutBytes, OriginalAdaptiveLayoutHeader layout,
            String allocation, int consumer, ReadSelection selection) throws IOException {
        var exchange = layout.inputs().stream().filter(input -> input.allocation().equals(allocation))
                .map(OriginalAdaptiveLayoutHeader.OriginalInput::exchange).findFirst().orElseThrow();
        var saved = org.pangrova.common.json.CanonicalJsonMapper.readValue(
                layoutBytes, com.fasterxml.jackson.databind.JsonNode.class);
        var task = saved.path("consumers").get(consumer);
        var group = task.path("partitions");
        int start = group.path("startInclusive").asInt(-1);
        int end = group.path("endExclusive").asInt(-1);
        if (selection.partition() < start || selection.partition() >= end || start < 0) {
            return false;
        }
        var ranges = task.path("ranges");
        if (!ranges.isArray()) {
            return false;
        }
        for (var input : ranges) {
            if (exchange.equals(input.path("exchange").asText())) {
                var expected = org.pangrova.common.json.CanonicalJsonMapper.readValue(
                        org.pangrova.common.json.CanonicalJsonMapper.writeValueAsBytes(input.path("range")),
                        org.pangrova.shuffle.api.ShuffleCommitReceipt.ReadRange.class);
                return expected.equals(selection.range());
            }
        }
        return selection.range() == null;
    }

}
