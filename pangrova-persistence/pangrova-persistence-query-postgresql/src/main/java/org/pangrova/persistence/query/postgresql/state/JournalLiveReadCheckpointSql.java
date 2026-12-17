package org.pangrova.persistence.query.postgresql.state;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.protocol.catalog.OriginalResultReadIntent;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.api.session.JournalSessionPayload;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Stores only the exact immutable evidence on the original query's admitted journal fact. */
final class JournalLiveReadCheckpointSql {
    private static final String LOCK_ORIGINAL = """
            SELECT expires_at > clock_timestamp() AND recovery_drain_state = 0
            FROM execution_anchor
            WHERE execution_id = ? AND owner_id = ? AND owner_incarnation = ? AND fencing_token = ?
            FOR UPDATE
            """;
    private static final String FREEZE = """
            UPDATE query_state_journal q SET live_read_checkpoint = ?
            FROM execution_anchor anchor
            WHERE q.query_id = anchor.execution_id AND q.event_id = ?
                AND q.query_id = ? AND q.coordinator_id = ? AND q.state = 'QUEUED'
                AND q.idempotency_key_digest IS NOT NULL AND anchor.expires_at > clock_timestamp()
                AND NOT EXISTS (SELECT 1 FROM query_state_journal terminal
                    WHERE terminal.query_id = q.query_id AND terminal.state IN ('FINISHED', 'FAILED', 'CANCELLED'))
                AND (q.live_read_checkpoint = ? OR (q.live_read_checkpoint IS NULL AND NOT EXISTS (
                    SELECT 1 FROM task_state_journal t WHERE t.query_id = q.query_id AND t.admission_seal IS NOT NULL)))
            """;

    private static final String OBSERVE = """
            SELECT q.event_id, q.session_json, q.live_read_checkpoint, q.live_read_shuffle_evidence::text
            FROM execution_anchor anchor
            JOIN query_state_journal q ON q.query_id = anchor.execution_id
            WHERE anchor.execution_id = ? AND anchor.owner_id = ? AND anchor.owner_incarnation = ?
                AND anchor.fencing_token = ? AND anchor.recovery_drain_state = 1
                AND anchor.expires_at > clock_timestamp()
                AND q.state = 'QUEUED' AND q.principal = ? AND q.idempotency_key_digest = ?
                AND q.request_fingerprint = ? AND q.live_read_checkpoint IS NOT NULL
                AND NOT jsonb_exists(q.session_json::jsonb, 'sqlSession')
                AND NOT EXISTS (SELECT 1 FROM write_commit_journal w WHERE w.query_id = q.query_id)
                AND NOT EXISTS (SELECT 1 FROM query_state_journal terminal
                    WHERE terminal.query_id = q.query_id AND terminal.state IN ('FINISHED', 'FAILED', 'CANCELLED'))
            FOR SHARE OF anchor
            """;

    private static final String LOCK_QUERY_OWNER = """
            SELECT 1 FROM execution_anchor WHERE execution_id = ? AND owner_id = ? AND owner_incarnation = ?
                AND fencing_token = ? AND recovery_drain_state = 1 AND expires_at > clock_timestamp()
            FOR UPDATE
            """;

    private static final String ORIGINAL_ISSUANCES = """
            SELECT * FROM task_state_journal WHERE query_id = ? AND admission_seal IS NOT NULL
                ORDER BY id LIMIT ?
            """;

    private JournalLiveReadCheckpointSql() { }

    static Optional<Checkpoint> observe(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry) throws SQLException {
        if (tenant == null || tenant.isBlank() || !retry.explicitKey()) return Optional.empty();
        connection.setAutoCommit(false);
        try {
            return observeLocked(connection, claim, tenant, retry);
        } finally {
            connection.rollback();
        }
    }

    private static Optional<Checkpoint> observeLocked(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry) throws SQLException {
        try (var statement = connection.prepareStatement(OBSERVE)) {
            statement.setString(1, claim.executionId());
            statement.setString(2, claim.ownerId());
            statement.setString(3, claim.ownerIncarnation());
            statement.setLong(4, claim.fencingToken());
            statement.setString(5, retry.principal());
            statement.setString(6, retry.idempotencyKeyDigest());
            statement.setString(7, retry.requestFingerprint());
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || !JournalSessionPayload.matchesAdmittedSubject(
                        claim.executionId(), tenant, retry.principal(), rows.getString("session_json"))) {
                    return Optional.empty();
                }
                var originals = originalIssuances(connection, claim);
                if (originals.size() > LiveReadCheckpointJournal.MAX_ORIGINAL_ISSUANCES
                        || originals.stream().anyMatch(t -> t.issuance().fencingToken() >= claim.fencingToken())) {
                    return Optional.empty();
                }
                return Optional.of(new Checkpoint(rows.getObject("event_id", UUID.class),
                        rows.getBytes("live_read_checkpoint"),
                        JournalLiveShuffleEvidenceSql.decode(rows.getString("live_read_shuffle_evidence")),
                        originals, JournalTaskDrainSql.observeUnderClaim(connection, claim)));
            }
        }
    }

    private static List<TaskStateEvent> originalIssuances(Connection connection, ExecutionAnchor claim)
            throws SQLException {
        try (var statement = connection.prepareStatement(ORIGINAL_ISSUANCES)) {
            statement.setString(1, claim.executionId());
            statement.setInt(2, LiveReadCheckpointJournal.MAX_ORIGINAL_ISSUANCES + 1);
            try (var rows = statement.executeQuery()) {
                var original = new ArrayList<TaskStateEvent>();
                while (rows.next()) original.add(JournalEventSql.readTask(rows));
                return original;
            }
        }
    }

    static boolean mayAwaitRetry(Connection connection, ExecutionAnchor claim) throws SQLException {
        return commitOriginalEvidence(connection, () -> {
            try (var read = connection.prepareStatement("""
                    SELECT q.event_id, q.live_read_checkpoint, q.live_read_shuffle_evidence::text
                    FROM execution_anchor a JOIN query_state_journal q ON q.query_id = a.execution_id
                    WHERE a.execution_id = ? AND a.owner_id = ? AND a.owner_incarnation = ? AND a.fencing_token = ?
                      AND a.recovery_drain_state = 1 AND a.expires_at > clock_timestamp()
                      AND q.state = 'QUEUED' AND q.idempotency_key_digest IS NOT NULL
                      AND q.live_read_checkpoint IS NOT NULL AND q.live_read_shuffle_evidence IS NOT NULL
                      AND q.original_result_read_intent IS NULL
                      AND NOT jsonb_exists(q.session_json::jsonb, 'sqlSession')
                      AND NOT EXISTS (SELECT 1 FROM write_commit_journal w WHERE w.query_id = q.query_id)
                      AND NOT EXISTS (SELECT 1 FROM query_state_journal t WHERE t.query_id = q.query_id
                                      AND t.state IN ('FINISHED', 'FAILED', 'CANCELLED'))
                    FOR SHARE OF a
                    """)) {
                read.setString(1, claim.executionId());
                read.setString(2, claim.ownerId());
                read.setString(3, claim.ownerIncarnation());
                read.setLong(4, claim.fencingToken());
                try (var row = read.executeQuery()) {
                    return row.next() && hasUnissuedResultWorthWaitingFor(connection, claim,
                            row.getObject(1, UUID.class), row.getBytes(2), row.getString(3));
                }
            }
        });
    }

    private static boolean hasUnissuedResultWorthWaitingFor(Connection connection, ExecutionAnchor claim,
            UUID admission, byte[] bytes, String shuffle) throws SQLException {
        try {
            var frozen = CanonicalJsonMapper.readTree(new String(bytes, java.nio.charset.StandardCharsets.UTF_8));
            if (!frozen.path("resultStage").canConvertToInt() || !frozen.path("resultPartitions").canConvertToInt()) {
                return false;
            }
            int stage = frozen.path("resultStage").asInt();
            int partitions = frozen.path("resultPartitions").asInt();
            if (stage < 0 || partitions < 1 || partitions > 16) return false;
            var issuances = originalIssuances(connection, claim);
            if (issuances.size() > LiveReadCheckpointJournal.MAX_ORIGINAL_ISSUANCES
                    || issuances.stream().anyMatch(t -> t.stageId() == stage
                            || t.issuance().fencingToken() >= claim.fencingToken())) {
                return false;
            }
            var outcomes = new Checkpoint(admission, bytes, JournalLiveShuffleEvidenceSql.decode(shuffle),
                    issuances, JournalTaskDrainSql.observeUnderClaim(connection, claim));
            return outcomes.observedDrain() == org.pangrova.persistence.query.api.enums
                    .RecoveredTaskDrainOutcome.CONFIRMED
                    && matchesResultTopology(outcomes, stage, partitions);
        } catch (com.fasterxml.jackson.core.JsonProcessingException | IllegalArgumentException uncertain) {
            return false;
        }
    }

    static boolean prepareReadIntent(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, Checkpoint witnessed, byte[] bytes) throws SQLException {
        if (tenant == null || tenant.isBlank() || !retry.explicitKey()) return false;
        final OriginalResultReadIntent intent;
        try {
            intent = OriginalResultReadIntent.decode(bytes);
        } catch (java.io.IOException malformed) {
            throw new IllegalArgumentException("Invalid original result read intent", malformed);
        }
        if (!intent.queryId().equals(claim.executionId()) || !intent.coordinatorId().equals(claim.ownerId())
                || !intent.incarnation().equals(claim.ownerIncarnation()) || intent.fence() != claim.fencingToken()) {
            return false;
        }
        return commitOriginalEvidence(connection, () -> {
            if (!lockRecoveryClaim(connection, claim)) return false;
            var observed = observeLocked(connection, claim, tenant, retry).orElse(null);
            if (!witnessed.sameConfirmedEvidence(observed)
                    || !matchesResultTopology(observed, intent.stageId(), intent.partitions().size())
                    || observed.originalIssuances().stream().anyMatch(t -> t.stageId() == intent.stageId())
                    || !matchesOriginalAllocations(observed, intent)) {
                return false;
            }
            long soonest = intent.partitions().stream().mapToLong(partition -> partition.deadlineEpochMs())
                    .min().orElseThrow();
            long latest = intent.partitions().stream().mapToLong(partition -> partition.deadlineEpochMs())
                    .max().orElseThrow();
            try (var write = connection.prepareStatement("""
                    UPDATE query_state_journal q SET original_result_read_intent = ?
                    FROM execution_anchor a WHERE q.query_id = a.execution_id AND q.event_id = ?
                        AND a.execution_id = ? AND a.expires_at > clock_timestamp()
                        AND ? > (extract(epoch FROM clock_timestamp()) * 1000)::bigint
                        AND ? <= (extract(epoch FROM a.expires_at) * 1000)::bigint
                        AND (q.original_result_read_intent IS NULL OR q.original_result_read_intent = ?)
                    """)) {
                write.setBytes(1, bytes);
                write.setObject(2, witnessed.eventId());
                write.setString(3, claim.executionId());
                write.setLong(4, soonest);
                write.setLong(5, latest);
                write.setBytes(6, bytes);
                return write.executeUpdate() == 1;
            }
        });
    }

    private static boolean matchesOriginalAllocations(Checkpoint witnessed, OriginalResultReadIntent intent)
            throws SQLException {
        try {
            var graph = CanonicalJsonMapper.readTree(
                    new String(witnessed.bytes(), java.nio.charset.StandardCharsets.UTF_8));
            var graphDigest = graph.path("graphSha256");
            if (!org.pangrova.common.crypto.Sha256Digests.isSha256Hex(graphDigest.asText(""))) return false;
            var producers = new java.util.HashSet<Integer>();
            graph.path("resultProducers").forEach(stage -> producers.add(stage.intValue()));
            var allocations = new java.util.TreeSet<String>();
            for (var entry : witnessed.shuffle().entrySet()) {
                if (entry.getValue().publication() == null || !producers.contains(entry.getKey().stage())) continue;
                var registration = CanonicalJsonMapper.readTree(new String(
                        entry.getValue().registration(), java.nio.charset.StandardCharsets.UTF_8));
                var publication = registration.path("publication");
                String allocation = publication.path("allocationId").asText("");
                if (allocation.isBlank() || !intent.queryId().equals(publication.path("queryId").asText())
                        || !exactInteger(publication.path("stageId"), entry.getKey().stage())
                        || !publication.path("generation").isIntegralNumber()
                        || publication.path("generation").longValue() != entry.getKey().epoch()
                        || !registration.path("graphSha256").equals(graphDigest)
                        || !allocations.add(allocation)) {
                    return false;
                }
            }
            return allocations.size() == producers.size() && intent.partitions().stream()
                    .allMatch(part -> part.allocations().equals(List.copyOf(allocations)));
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            throw new SQLException("Invalid original shuffle allocation proof", malformed);
        }
    }

    private static boolean lockRecoveryClaim(Connection connection, ExecutionAnchor claim) throws SQLException {
        try (var lock = connection.prepareStatement(LOCK_QUERY_OWNER)) {
            lock.setString(1, claim.executionId());
            lock.setString(2, claim.ownerId());
            lock.setString(3, claim.ownerIncarnation());
            lock.setLong(4, claim.fencingToken());
            try (var rows = lock.executeQuery()) {
                return rows.next();
            }
        }
    }

    static boolean issueResult(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, Checkpoint witnessed, int resultStage,
            List<TaskStateEvent> cohort) throws SQLException {
        if (tenant == null || tenant.isBlank() || !retry.explicitKey()) return false;
        return commitOriginalEvidence(connection, () -> {
            // The same lock orders both the existing terminal drain decision and ordinary physical issuance.
            if (!lockRecoveryClaim(connection, claim)) return false;
            var observed = observeLocked(connection, claim, tenant, retry).orElse(null);
            if (!witnessed.sameConfirmedEvidence(observed)
                    || !matchesResultTopology(observed, resultStage, cohort.size())
                    || observed.originalIssuances().stream().anyMatch(t -> t.stageId() == resultStage)) {
                return false;
            }
            if (!matchesReservedReadIntent(connection, observed, cohort)) return false;
            JournalTaskIssuanceSql.insert(connection, cohort);
            return true;
        });
    }

    private static boolean matchesReservedReadIntent(Connection connection, Checkpoint observed,
            List<TaskStateEvent> cohort) throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT original_result_read_intent FROM query_state_journal
                WHERE event_id = ? AND query_id = ? AND state = 'QUEUED'
                """)) {
            statement.setObject(1, observed.eventId());
            statement.setString(2, cohort.get(0).queryId());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) return false;
                var bytes = rows.getBytes(1);
                if (bytes == null) return false;
                return exactReservedSeals(OriginalResultReadIntent.decode(bytes), cohort);
            }
        } catch (java.io.IOException malformed) {
            throw new SQLException("Invalid original result read intent or admission seal", malformed);
        }
    }

    private static boolean exactReservedSeals(OriginalResultReadIntent intent, List<TaskStateEvent> cohort)
            throws com.google.protobuf.InvalidProtocolBufferException {
        if (intent.partitions().size() != cohort.size()) return false;
        var seen = new java.util.HashSet<Integer>();
        for (var event : cohort) {
            var seal = org.pangrova.protocol.v2.TaskAdmissionSealRequest.parseFrom(event.issuance().admissionSeal());
            org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.validate(seal, event.taskId());
            var attempt = seal.getAttempt();
            int partition = attempt.getPartitionId();
            if (partition < 0 || partition >= intent.partitions().size() || !seen.add(partition)) return false;
            var reserved = intent.partitions().get(partition);
            if (seal.getDeadlineEpochMs() != reserved.deadlineEpochMs()
                    || !intent.covers(attempt, reserved.allocations().get(0), seal.getDeadlineEpochMs())
                    || !reserved.attemptSha256().equals(event.issuance().drainIdentity().attemptSha256())) {
                return false;
            }
        }
        return true;
    }

    static boolean matchesResultTopology(Checkpoint witnessed, int stage, int resultPartitions) {
        try {
            var topology = CanonicalJsonMapper.readTree(
                    new String(witnessed.bytes(), java.nio.charset.StandardCharsets.UTF_8));
            var expectedStage = topology.path("resultStage");
            var expectedPartitions = topology.path("resultPartitions");
            var predecessors = topology.path("resultProducers");
            if (!exactInteger(expectedStage, stage) || !exactInteger(expectedPartitions, resultPartitions)
                    || !predecessors.isArray() || predecessors.isEmpty()) {
                return false;
            }
            var issuedStages = new java.util.HashSet<Integer>();
            witnessed.originalIssuances().forEach(task -> issuedStages.add(task.stageId()));
            int previous = -1;
            for (var producer : predecessors) {
                if (!producer.isIntegralNumber() || !producer.canConvertToInt()
                        || producer.intValue() <= previous || producer.intValue() == stage
                        || !issuedStages.contains(producer.intValue())
                        || !hasUniqueFinalizedInput(witnessed, producer.intValue())) {
                    return false;
                }
                previous = producer.intValue();
            }
            return true;
        } catch (com.fasterxml.jackson.core.JsonProcessingException malformed) {
            return false;
        }
    }

    private static boolean hasUniqueFinalizedInput(Checkpoint witnessed, int stage) {
        return witnessed.shuffle().entrySet().stream()
                .filter(entry -> entry.getKey().stage() == stage && entry.getValue().publication() != null)
                .limit(2).count() == 1;
    }

    private static boolean exactInteger(com.fasterxml.jackson.databind.JsonNode value, int expected) {
        return value.isIntegralNumber() && value.canConvertToInt() && value.intValue() == expected;
    }

    static boolean commit(Connection connection, ExecutionAnchor owner, UUID eventId, byte[] checkpoint)
            throws SQLException {
        return commitOriginalEvidence(connection, () -> freeze(connection, owner, eventId, checkpoint));
    }

    static boolean commitOriginalEvidence(Connection connection, OwnedWrite write) throws SQLException {
        connection.setAutoCommit(false);
        try {
            var saved = write.store();
            connection.commit();
            return saved;
        } catch (SQLException | RuntimeException failure) {
            try {
                connection.rollback();
            } catch (SQLException rollback) {
                failure.addSuppressed(rollback);
            }
            throw failure;
        }
    }

    @FunctionalInterface
    interface OwnedWrite {
        boolean store() throws SQLException;
    }

    /**
     * Before any physical dispatch, compare-and-freeze the witness on the exact original keyed acceptance.
     * Requires the caller's transaction. Return false on stale grant, changed witness, or late first capture.
     */
    static boolean freeze(Connection connection, ExecutionAnchor owner, UUID eventId, byte[] checkpoint)
            throws SQLException {
        if (connection.getAutoCommit() || checkpoint.length == 0
                || checkpoint.length > LiveReadCheckpointJournal.MAX_CHECKPOINT_BYTES) {
            throw new IllegalArgumentException("Live read checkpoint needs a bounded payload and an owned transaction");
        }
        try (var statement = connection.prepareStatement(LOCK_ORIGINAL)) {
            statement.setString(1, owner.executionId());
            statement.setString(2, owner.ownerId());
            statement.setString(3, owner.ownerIncarnation());
            statement.setLong(4, owner.fencingToken());
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || !rows.getBoolean(1)) return false;
            }
        }
        // A new statement sees committed issuances that held a shared anchor lock before the lock above.
        try (var statement = connection.prepareStatement(FREEZE)) {
            statement.setBytes(1, checkpoint);
            statement.setObject(2, eventId);
            statement.setString(3, owner.executionId());
            statement.setString(4, owner.ownerId());
            statement.setBytes(5, checkpoint);
            return statement.executeUpdate() == 1;
        }
    }
}
