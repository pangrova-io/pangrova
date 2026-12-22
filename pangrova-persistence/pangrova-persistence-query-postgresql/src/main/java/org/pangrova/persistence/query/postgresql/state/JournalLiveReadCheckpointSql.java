package org.pangrova.persistence.query.postgresql.state;

import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.protocol.catalog.OriginalAdaptiveShuffleIntent;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.protocol.catalog.OriginalAdaptiveLayoutHeader;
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
            SELECT q.event_id, q.session_json, q.live_read_checkpoint, q.live_read_shuffle_evidence::text,
                   q.original_adaptive_compute_layout, q.original_adaptive_shuffle_intent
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

    static Optional<Checkpoint> observeResult(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry) throws SQLException {
        if (tenant == null || tenant.isBlank() || !retry.explicitKey()) return Optional.empty();
        connection.setAutoCommit(false);
        try {
            return observeLocked(connection, claim, tenant, retry, true);
        } finally {
            connection.rollback();
        }
    }

    private static Optional<Checkpoint> observeLocked(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry) throws SQLException {
        return observeLocked(connection, claim, tenant, retry, false);
    }

    private static Optional<Checkpoint> observeLocked(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, boolean forResult) throws SQLException {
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
                if (originals.size() > LiveReadCheckpointJournal.MAX_ORIGINAL_ISSUANCES) return Optional.empty();
                var layout = rows.getBytes("original_adaptive_compute_layout");
                var checkpoint = new Checkpoint(rows.getObject("event_id", UUID.class),
                        rows.getBytes("live_read_checkpoint"),
                        JournalLiveShuffleEvidenceSql.decode(rows.getString("live_read_shuffle_evidence")),
                        originals, JournalTaskDrainSql.observeUnderClaim(connection, claim));
                if (forResult && layout != null) {
                    return observeAdaptiveResult(connection, claim, retry.requestFingerprint(), checkpoint, layout,
                            rows.getBytes("original_adaptive_shuffle_intent"));
                }
                return originals.stream().anyMatch(task -> task.issuance().fencingToken() >= claim.fencingToken())
                        ? Optional.empty() : Optional.of(checkpoint);
            }
        }
    }

    private static Optional<Checkpoint> observeAdaptiveResult(Connection connection, ExecutionAnchor claim,
            String requestFingerprint, Checkpoint observed, byte[] layoutBytes, byte[] intentBytes)
            throws SQLException {
        if (intentBytes == null) return Optional.empty();
        try {
            var layout = OriginalAdaptiveLayoutHeader.inspect(layoutBytes);
            var intent = OriginalAdaptiveShuffleIntent.decode(intentBytes);
            var issuing = adaptiveIssuingEvidence(claim, intent);
            if (issuing == null || !layout.admission().equals(observed.eventId())
                    || !org.pangrova.common.crypto.Sha256Digests.equalSha256(layout.requestSha256(),
                            requestFingerprint)
                    || !matchesResultTopology(observed, layout.terminalStage(), 1)) return Optional.empty();
            var slot = new LiveReadCheckpointJournal.ShuffleAttempt(layout.computeStage(), intent.generation());
            var output = observed.shuffle().get(slot);
            var compute = new ArrayList<TaskStateEvent>();
            for (var task : observed.originalIssuances()) {
                if (task.stageId() == layout.terminalStage()) return Optional.empty();
                if (task.stageId() == layout.computeStage()) {
                    compute.add(task);
                } else if (task.issuance().fencingToken() >= claim.fencingToken()) {
                    return Optional.empty();
                }
            }
            if (output == null || output.publication() == null
                    || !JournalOriginalAdaptiveLayoutEvidence.validPublication(output.publication())
                    || !JournalOriginalAdaptiveLayoutEvidence.matchesIssuance(
                            issuing, layout, intent.generation(), output.registration(), compute)
                    || !JournalOriginalAdaptiveLayoutEvidence.matchesReservedGrant(
                            issuing, layout, intent.generation(), output.registration(), intent, compute)) {
                return Optional.empty();
            }
            var exits = JournalRecoveredResultDrainSql.successfulAdaptiveExitRows(connection, issuing, intent);
            // An earlier compute cohort is never passed as a current authority exemption.
            var currentExits = issuing.fencingToken() == claim.fencingToken() ? exits : List.<Long>of();
            if (exits.isEmpty() || JournalTaskDrainSql.observeUnderClaim(connection, claim, currentExits)
                    != RecoveredTaskDrainOutcome.CONFIRMED) {
                return Optional.empty();
            }
            return Optional.of(new Checkpoint(observed.eventId(), observed.bytes(), observed.shuffle(),
                    observed.originalIssuances(), RecoveredTaskDrainOutcome.CONFIRMED));
        } catch (java.io.IOException | IllegalArgumentException malformed) {
            throw new SQLException("Invalid original adaptive result handoff", malformed);
        }
    }

    /** Historical identity used only for verifying already signed and journaled attempts, never for writes. */
    static ExecutionAnchor adaptiveIssuingEvidence(ExecutionAnchor claim, OriginalAdaptiveShuffleIntent intent) {
        if (!claim.executionId().equals(intent.queryId()) || intent.fence() > claim.fencingToken()) return null;
        if (intent.fence() == claim.fencingToken()) {
            return claim.ownerId().equals(intent.ownerId()) && claim.ownerIncarnation().equals(intent.incarnation())
                    ? claim : null;
        }
        long issuedDeadline = intent.partitions().stream()
                .mapToLong(OriginalAdaptiveShuffleIntent.PartitionIntent::deadlineEpochMs).max().orElseThrow();
        return new ExecutionAnchor(intent.queryId(), intent.ownerId(), intent.incarnation(), intent.fence(),
                java.time.Instant.EPOCH, java.time.Instant.ofEpochMilli(issuedDeadline));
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
                      AND q.original_adaptive_compute_layout IS NULL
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

    static boolean reserveAdaptiveLayout(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, Checkpoint witnessed, byte[] bytes) throws SQLException {
        if (tenant == null || tenant.isBlank() || !retry.explicitKey()) return false;
        final OriginalAdaptiveLayoutHeader candidate;
        try {
            candidate = OriginalAdaptiveLayoutHeader.inspect(bytes);
        } catch (java.io.IOException malformed) {
            throw new IllegalArgumentException("Invalid original adaptive compute layout", malformed);
        }
        return commitOriginalEvidence(connection, () -> {
            if (!lockRecoveryClaim(connection, claim)) return false;
            var observed = observeLocked(connection, claim, tenant, retry).orElse(null);
            if (!witnessed.sameConfirmedEvidence(observed)) return false;
            try {
                if (!JournalOriginalAdaptiveLayoutEvidence.matches(
                        observed, claim.executionId(), retry.requestFingerprint(), candidate)) {
                    return false;
                }
            } catch (java.io.IOException malformed) {
                throw new SQLException("Invalid original adaptive predecessor evidence", malformed);
            }
            try (var write = connection.prepareStatement("""
                    UPDATE query_state_journal q SET original_adaptive_compute_layout = ?
                    FROM execution_anchor a
                    WHERE q.query_id = a.execution_id AND q.event_id = ? AND q.query_id = ? AND q.state = 'QUEUED'
                        AND a.expires_at > clock_timestamp() AND q.original_result_read_intent IS NULL
                        AND (q.original_adaptive_compute_layout IS NULL OR q.original_adaptive_compute_layout = ?)
                    """)) {
                write.setBytes(1, bytes);
                write.setObject(2, witnessed.eventId());
                write.setString(3, claim.executionId());
                write.setBytes(4, bytes);
                return write.executeUpdate() == 1;
            }
        });
    }

    static Optional<byte[]> reopenAdaptiveLayout(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry) throws SQLException {
        if (tenant == null || tenant.isBlank() || !retry.explicitKey()) {
            return Optional.empty();
        }
        connection.setAutoCommit(false);
        try {
            if (!lockRecoveryClaim(connection, claim)) {
                return Optional.empty();
            }
            var observed = observeLocked(connection, claim, tenant, retry).orElse(null);
            if (observed == null) {
                return Optional.empty();
            }
            try (var read = connection.prepareStatement("""
                    SELECT q.original_adaptive_compute_layout
                    FROM query_state_journal q JOIN execution_anchor a ON a.execution_id = q.query_id
                    WHERE q.event_id = ? AND q.query_id = ? AND q.state = 'QUEUED'
                        AND a.expires_at > clock_timestamp() AND q.original_result_read_intent IS NULL
                    """)) {
                read.setObject(1, observed.eventId());
                read.setString(2, claim.executionId());
                try (var row = read.executeQuery()) {
                    var bytes = row.next() ? row.getBytes(1) : null;
                    if (bytes == null || !JournalOriginalAdaptiveLayoutEvidence.matches(observed, claim.executionId(),
                            retry.requestFingerprint(), OriginalAdaptiveLayoutHeader.inspect(bytes))) {
                        return Optional.empty();
                    }
                    return Optional.of(bytes);
                }
            } catch (java.io.IOException malformed) {
                throw new SQLException("Invalid reserved adaptive compute layout", malformed);
            }
        } finally {
            connection.rollback();
        }
    }

    static boolean mayAwaitAdaptiveRetry(Connection connection, ExecutionAnchor claim) throws SQLException {
        connection.setAutoCommit(false);
        try (var read = connection.prepareStatement("""
                SELECT q.event_id, q.request_fingerprint, q.live_read_checkpoint,
                    q.live_read_shuffle_evidence::text, q.original_adaptive_compute_layout,
                    q.original_adaptive_shuffle_intent
                FROM execution_anchor a JOIN query_state_journal q ON q.query_id = a.execution_id
                WHERE a.execution_id = ? AND a.owner_id = ? AND a.owner_incarnation = ?
                    AND a.fencing_token = ? AND a.recovery_drain_state = 1 AND a.expires_at > clock_timestamp()
                    AND q.state = 'QUEUED' AND q.idempotency_key_digest IS NOT NULL
                    AND q.live_read_checkpoint IS NOT NULL AND q.live_read_shuffle_evidence IS NOT NULL
                    AND (q.original_result_read_intent IS NULL OR q.original_adaptive_compute_layout IS NOT NULL)
                    AND NOT jsonb_exists(q.session_json::jsonb, 'sqlSession')
                    AND NOT EXISTS (SELECT 1 FROM write_commit_journal w WHERE w.query_id = q.query_id)
                    AND NOT EXISTS (SELECT 1 FROM query_state_journal terminal
                        WHERE terminal.query_id = q.query_id AND terminal.state IN ('FINISHED', 'FAILED', 'CANCELLED'))
                FOR SHARE OF a
                """)) {
            read.setString(1, claim.executionId());
            read.setString(2, claim.ownerId());
            read.setString(3, claim.ownerIncarnation());
            read.setLong(4, claim.fencingToken());
            try (var row = read.executeQuery()) {
                if (!row.next()) {
                    return false;
                }
                var parents = originalIssuances(connection, claim);
                if (parents.size() > LiveReadCheckpointJournal.MAX_ORIGINAL_ISSUANCES
                        || parents.stream().anyMatch(t -> t.issuance().fencingToken() >= claim.fencingToken())) {
                    return false;
                }
                var observation = new Checkpoint(row.getObject("event_id", UUID.class),
                        row.getBytes("live_read_checkpoint"),
                        JournalLiveShuffleEvidenceSql.decode(row.getString("live_read_shuffle_evidence")),
                        parents, JournalTaskDrainSql.observeUnderClaim(connection, claim));
                var layout = row.getBytes("original_adaptive_compute_layout");
                if (layout == null) return mayAwaitInitialAdaptiveRetry(observation);
                String fingerprint = row.getString("request_fingerprint");
                return JournalOriginalAdaptiveLayoutEvidence.matches(observation, claim.executionId(),
                                fingerprint, OriginalAdaptiveLayoutHeader.inspect(layout))
                        || observeAdaptiveResult(connection, claim, fingerprint, observation, layout,
                                row.getBytes("original_adaptive_shuffle_intent")).isPresent();
            }
        } catch (java.io.IOException malformed) {
            throw new SQLException("Invalid reserved adaptive readiness evidence", malformed);
        } finally {
            connection.rollback();
        }
    }

    /** Non-authorizing hint only; the protected compiler still proves the exact unissued suffix. */
    private static boolean mayAwaitInitialAdaptiveRetry(Checkpoint observed) throws java.io.IOException {
        if (observed.observedDrain() != RecoveredTaskDrainOutcome.CONFIRMED) return false;
        var graph = CanonicalJsonMapper.readValue(observed.bytes(), com.fasterxml.jackson.databind.JsonNode.class);
        var producers = graph.path("resultProducers");
        if (!graph.path("adaptivePolicy").path("enabled").isBoolean()
                || !graph.path("adaptivePolicy").path("enabled").booleanValue()
                || !exactInteger(graph.path("resultPartitions"), 1) || !graph.path("resultStage").isIntegralNumber()
                || !producers.isArray() || producers.size() != 1 || !producers.get(0).isIntegralNumber()) return false;
        int result = graph.path("resultStage").asInt();
        int compute = producers.get(0).asInt();
        boolean outputAlreadyAllocated = observed.shuffle().keySet().stream()
                .anyMatch(key -> key.stage() == result || key.stage() == compute);
        if (result < 0 || compute < 0 || result == compute || outputAlreadyAllocated) {
            return false;
        }
        var parentStages = observed.originalIssuances().stream().map(TaskStateEvent::stageId).distinct().toList();
        return !parentStages.isEmpty() && parentStages.size() <= 2 && parentStages.stream().allMatch(parent ->
                parent != result && parent != compute && hasUniqueFinalizedInput(observed, parent));
    }

    static boolean reserveAdaptiveShuffleIntent(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, Checkpoint witnessed, byte[] saved, byte[] registration, byte[] bytes)
            throws SQLException {
        if (tenant == null || tenant.isBlank() || !retry.explicitKey()) {
            return false;
        }
        return commitOriginalEvidence(connection, () -> {
            if (!lockRecoveryClaim(connection, claim)) {
                return false;
            }
            var observed = observeLocked(connection, claim, tenant, retry).orElse(null);
            if (!witnessed.sameConfirmedEvidence(observed)) {
                return false;
            }
            try {
                var layout = OriginalAdaptiveLayoutHeader.inspect(saved);
                var intent = org.pangrova.protocol.catalog.OriginalAdaptiveShuffleIntent.decode(bytes);
                return JournalOriginalAdaptiveLayoutEvidence.matches(
                        observed, claim.executionId(), retry.requestFingerprint(), layout)
                        && JournalOriginalAdaptiveLayoutEvidence.matchesGrantIntent(claim, layout, registration, intent)
                        && JournalAdaptiveGrantIntentSql.reserve(connection, claim, observed.eventId(), saved, bytes);
            } catch (java.io.IOException malformed) {
                throw new SQLException("Invalid original adaptive grant reservation", malformed);
            }
        });
    }

    static boolean issueAdaptiveCompute(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, Checkpoint witnessed, byte[] saved, long generation, byte[] registration,
            List<TaskStateEvent> cohort) throws SQLException {
        if (tenant == null || tenant.isBlank() || !retry.explicitKey()) {
            return false;
        }
        return commitOriginalEvidence(connection, () -> {
            if (!lockRecoveryClaim(connection, claim)) {
                return false;
            }
            var observed = observeLocked(connection, claim, tenant, retry).orElse(null);
            if (!witnessed.sameConfirmedEvidence(observed)) {
                return false;
            }
            try {
                var layout = OriginalAdaptiveLayoutHeader.inspect(saved);
                if (!JournalOriginalAdaptiveLayoutEvidence.matches(
                        observed, claim.executionId(), retry.requestFingerprint(), layout)
                        || !JournalOriginalAdaptiveLayoutEvidence.matchesIssuance(
                                claim, layout, generation, registration, cohort)
                        || !JournalOriginalAdaptiveLayoutEvidence.matchesReservedGrant(claim, layout, generation,
                                registration, JournalAdaptiveGrantIntentSql.read(
                                        connection, claim, observed.eventId(), saved), cohort)
                        || !registerAdaptiveAllocation(connection, claim, observed.eventId(),
                                saved, layout.computeStage(), generation, registration)) {
                    return false;
                }
                JournalTaskIssuanceSql.insert(connection, cohort);
                return true;
            } catch (java.io.IOException malformed) {
                throw new SQLException("Invalid original adaptive issuance", malformed);
            }
        });
    }

    private static boolean registerAdaptiveAllocation(Connection connection, ExecutionAnchor claim, UUID event,
            byte[] saved, int stage, long generation, byte[] registration) throws SQLException {
        try (var write = connection.prepareStatement("""
                WITH proposed AS (
                    SELECT q.event_id, q.query_id, q.live_read_shuffle_evidence || jsonb_build_object(?::text,
                        jsonb_build_object('registration', ?::text, 'publication', NULL)) AS evidence
                    FROM query_state_journal q JOIN execution_anchor a ON a.execution_id = q.query_id
                    WHERE q.event_id = ? AND q.query_id = ? AND q.state = 'QUEUED'
                        AND q.original_adaptive_compute_layout = ? AND q.original_result_read_intent IS NULL
                        AND a.expires_at > clock_timestamp() AND a.recovery_drain_state = 1
                )
                UPDATE query_state_journal q SET live_read_shuffle_evidence = p.evidence
                FROM proposed p WHERE q.event_id = p.event_id AND q.query_id = p.query_id AND q.state = 'QUEUED'
                    AND octet_length(p.evidence::text) <= 262144
                """)) {
            write.setString(1, stage + ":" + generation);
            write.setString(2, java.util.HexFormat.of().formatHex(registration));
            write.setObject(3, event);
            write.setString(4, claim.executionId());
            write.setBytes(5, saved);
            return write.executeUpdate() == 1;
        }
    }

    static boolean publishAdaptiveCompute(Connection connection, ExecutionAnchor claim, String tenant,
            QueryAcceptanceRequest retry, byte[] saved, long generation, byte[] registration, byte[] publication)
            throws SQLException {
        if (tenant == null || tenant.isBlank() || !retry.explicitKey()) {
            return false;
        }
        return commitOriginalEvidence(connection, () -> {
            if (!lockRecoveryClaim(connection, claim)) {
                return false;
            }
            try {
                var layout = OriginalAdaptiveLayoutHeader.inspect(saved);
                if (!org.pangrova.common.crypto.Sha256Digests.equalSha256(
                        layout.requestSha256(), retry.requestFingerprint())
                        || !JournalOriginalAdaptiveLayoutEvidence.validPublication(publication)) {
                    return false;
                }
                var originals = originalIssuances(connection, claim);
                if (originals.size() > LiveReadCheckpointJournal.MAX_ORIGINAL_ISSUANCES
                        || originals.stream().anyMatch(task -> task.stageId() == layout.terminalStage())) {
                    return false;
                }
                var compute = originals.stream().filter(task -> task.stageId() == layout.computeStage()).toList();
                return JournalOriginalAdaptiveLayoutEvidence.matchesIssuance(
                        claim, layout, generation, registration, compute)
                        && JournalAdaptivePublicationSql.publish(
                                connection, claim, tenant, retry, layout, saved, generation, registration, publication);
            } catch (java.io.IOException malformed) {
                throw new SQLException("Invalid original adaptive publication evidence", malformed);
            }
        });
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
            var observed = observeLocked(connection, claim, tenant, retry, true).orElse(null);
            if (!witnessed.sameConfirmedEvidence(observed)
                    || !matchesResultTopology(observed, intent.stageId(), intent.partitions().size())
                    || observed.originalIssuances().stream().anyMatch(t -> t.stageId() == intent.stageId())
                    || !matchesOriginalAllocations(observed, intent)) {
                return false;
            }
            var previous = replaceableAdaptiveResultIntent(connection, claim, observed, intent.stageId());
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
                        AND (q.original_result_read_intent IS NULL OR q.original_result_read_intent = ?
                            OR q.original_result_read_intent = ?)
                    """)) {
                write.setBytes(1, bytes);
                write.setObject(2, witnessed.eventId());
                write.setString(3, claim.executionId());
                write.setLong(4, soonest);
                write.setLong(5, latest);
                write.setBytes(6, bytes);
                write.setBytes(7, previous);
                return write.executeUpdate() == 1;
            }
        });
    }

    /** Replaces an older, unissued intent only after the same locked adaptive frontier is re-proven. */
    private static byte[] replaceableAdaptiveResultIntent(Connection connection, ExecutionAnchor claim,
            Checkpoint observed, int stage) throws SQLException {
        try (var read = connection.prepareStatement("""
                SELECT original_result_read_intent FROM query_state_journal WHERE event_id = ? AND query_id = ?
                    AND state = 'QUEUED' AND original_adaptive_compute_layout IS NOT NULL
                    AND original_result_read_intent IS NOT NULL
                """)) {
            read.setObject(1, observed.eventId());
            read.setString(2, claim.executionId());
            try (var row = read.executeQuery()) {
                if (!row.next()) return null;
                var bytes = row.getBytes(1);
                var old = OriginalResultReadIntent.decode(bytes);
                return old.fence() < claim.fencingToken() && old.queryId().equals(claim.executionId())
                        && old.stageId() == stage && matchesOriginalAllocations(observed, old) ? bytes : null;
            }
        } catch (java.io.IOException malformed) {
            throw new SQLException("Invalid prior adaptive result intent", malformed);
        }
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
            var observed = observeLocked(connection, claim, tenant, retry, true).orElse(null);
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
