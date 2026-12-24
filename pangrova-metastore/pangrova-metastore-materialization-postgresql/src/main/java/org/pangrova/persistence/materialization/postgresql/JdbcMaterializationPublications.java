package org.pangrova.persistence.materialization.postgresql;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.port.AttemptCommandIntent;
import org.pangrova.materialization.api.port.AttemptCommandReceipt;
import org.pangrova.materialization.api.port.MaterializationEvent;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRepository;
import org.pangrova.materialization.api.port.PublicationResult;
import org.pangrova.materialization.api.port.PublishCommand;
import org.pangrova.connector.api.materialization.CommitEvidence;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.canonicalInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/**
 * Commit-evidence and publication authority of the materialization kernel.
 *
 * <p>Publication is one transaction: head CAS, previous-generation retirement,
 * generation and attempt transition, command receipt, dependent schedule advance,
 * and the audit event either all commit or none do.</p>
 */
final class JdbcMaterializationPublications {

    private final JdbcMaterializationSql sql;
    private final MaterializationRepository repository;

    JdbcMaterializationPublications(JdbcMaterializationSql sql,
            MaterializationRepository repository) {
        if (sql == null || repository == null) {
            throw new IllegalArgumentException("sql and repository must not be null");
        }
        this.sql = sql;
        this.repository = repository;
    }

    public void recordCommitEvidence(AttemptId attemptId, CommitEvidence evidence, Instant now) {
        Instant recordedAt = canonicalInstant(now);
        sql.inTransaction("recordCommitEvidence", connection -> {
            String state;
            try (PreparedStatement statement = connection.prepareStatement(
                    "SELECT state FROM materialization.attempts WHERE attempt_id=? FOR UPDATE")) {
                statement.setObject(1, attemptId.value());
                try (ResultSet result = statement.executeQuery()) {
                    if (!result.next()) {
                        throw MaterializationException.requestRejected(
                                "attempt " + attemptId.value() + " does not exist");
                    }
                    state = result.getString("state");
                }
            }
            Optional<CommitEvidence> existing = findEvidence(connection, attemptId);
            if (existing.isPresent()) {
                if (!existing.orElseThrow().equals(evidence)) {
                    throw MaterializationException.evidenceMismatch(
                            "attempt " + attemptId.value() + " already carries different evidence");
                }
                if (state.equals("QUARANTINED")) {
                    moveToCommitted(connection, attemptId, recordedAt);
                }
                return null;
            }
            if (!List.of("PREPARING", "BUILDING", "QUARANTINED").contains(state)) {
                throw MaterializationException.evidenceMismatch(
                        "attempt " + attemptId.value() + " in state " + state
                                + " cannot accept commit evidence");
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "UPDATE materialization.attempts SET state='BUILDING', updated_at=? "
                            + "WHERE attempt_id=? AND state='PREPARING'")) {
                setInstant(statement, 1, recordedAt);
                statement.setObject(2, attemptId.value());
                statement.executeUpdate();
            }
            try (PreparedStatement statement = connection.prepareStatement(
                    "INSERT INTO materialization.commit_evidence (attempt_id, tenant_id, "
                            + "connector_id, commit_fingerprint, manifest_hash, format_version, "
                            + "committed_at) SELECT attempt_id, tenant_id, ?, ?, ?, ?, ? "
                            + "FROM materialization.attempts WHERE attempt_id=?")) {
                statement.setString(1, evidence.connectorId());
                statement.setString(2, evidence.commitFingerprint());
                statement.setString(3, evidence.manifestHash());
                statement.setString(4, evidence.formatVersion());
                setInstant(statement, 5, evidence.committedAt());
                statement.setObject(6, attemptId.value());
                if (statement.executeUpdate() != 1) {
                    throw MaterializationException.evidenceMismatch(
                            "commit evidence could not be attached to attempt " + attemptId.value());
                }
            }
            moveToCommitted(connection, attemptId, recordedAt);
            return null;
        });
    }

    public PublicationResult publish(PublishCommand command, MaterializationEvent event) {
        var published = replayIfPublished(command);
        if (published.isPresent()) {
            return published.orElseThrow();
        }
        Instant now = canonicalInstant(event.occurredAt());
        var readyToCommit = new AtomicBoolean();
        try {
            return sql.inTransaction("publish", connection -> {
                var result = publishInTransaction(connection, command, event, now);
                readyToCommit.set(true);
                return result;
            });
        } catch (MaterializationException failure) {
            if (readyToCommit.get() && isCommitResponseUnknown(failure)) {
                return recoverCommitResponse(command, event, now, failure);
            }
            if (failure.getErrorCode() != PangrovaErrorCode.MATERIALIZATION_CONCURRENT_PUBLICATION
                    || failure.getSuppressed().length != 0) {
                throw failure;
            }
            // A peer may have committed the same original command while we waited for the head lock.
            // Observe only its exact durable result after rollback; never retry the publication write.
            return replayIfPublished(command).orElseThrow(() -> failure);
        }
    }

    private static boolean isCommitResponseUnknown(MaterializationException failure) {
        if (failure.getErrorCode() != PangrovaErrorCode.MATERIALIZATION_REPOSITORY_FAILURE
                || !(failure.getCause() instanceof SQLException cause)) {
            return false;
        }
        return "08006".equals(cause.getSQLState()) || "08007".equals(cause.getSQLState());
    }

    private PublicationResult recoverCommitResponse(PublishCommand command, MaterializationEvent event,
            Instant publishedAt, MaterializationException originalFailure) {
        try {
            // The exact audit id was written in the same transaction as the receipt and head CAS.
            // A recovery owner can publish the same attempt, but cannot supply this invocation's event.
            var ownEvent = sql.queryOne("observe original publication response", """
                    WITH original AS MATERIALIZED (
                        SELECT tenant_id,object_name,event_type,occurred_at,requesting_principal,effective_principal,
                            command_id,attempt_id,generation_id
                        FROM materialization.events WHERE event_id=? LIMIT 1
                    )
                    SELECT 1 FROM original WHERE tenant_id=? AND object_name=? AND event_type=? AND occurred_at=?
                        AND requesting_principal=? AND effective_principal=?
                        AND command_id IS NOT DISTINCT FROM ? AND attempt_id IS NOT DISTINCT FROM ?
                        AND generation_id IS NOT DISTINCT FROM ?
                    """, statement -> {
                        statement.setObject(1, UUID.fromString(event.eventId()));
                        JdbcMaterializationRows.bindObjectId(statement, 2, command.object());
                        statement.setString(4, event.eventType().name());
                        setInstant(statement, 5, publishedAt);
                        statement.setString(6, event.requesting().name());
                        statement.setString(7, event.effective().name());
                        statement.setString(8, event.command().map(value -> value.value()).orElse(null));
                        statement.setObject(9, event.attempt().map(AttemptId::value).orElse(null));
                        statement.setObject(10, event.generation().map(value -> value.value()).orElse(null));
                    }, row -> true);
            if (ownEvent.isPresent()) {
                var replay = replayIfPublished(command)
                        .filter(result -> result.generation().publishedAt().filter(publishedAt::equals).isPresent()
                                && result.generation().physicalTable().equals(command.generation().physicalTable()));
                if (replay.isPresent()) return replay.orElseThrow();
            }
        } catch (RuntimeException unavailable) {
            if (unavailable != originalFailure) originalFailure.addSuppressed(unavailable);
        }
        throw originalFailure;
    }

    private Optional<PublicationResult> replayIfPublished(PublishCommand command) {
        return repository.findAttemptCommand(command.object().tenant(), command.attempt().commandId())
                .filter(receipt -> receipt.publication().isPresent())
                .map(receipt -> replayPublication(command, receipt));
    }

    private PublicationResult publishInTransaction(Connection connection, PublishCommand command,
            MaterializationEvent event, Instant now) throws SQLException {
        Head head = lockHead(connection, command);
        lockExecutionAnchor(connection, command.fence());
        requireLiveFence(connection, command.fence());
        requireCommittedAttempt(connection, command);
        requireCommittedGeneration(connection, command);
        JdbcMaterializationScheduling.lockRegistryEpoch(connection, command.object().tenant());
        var admission = JdbcMaterializationCommandReceipts.lockAdmission(connection, command.attempt());
        var mode = admission.receipt().intent().filter(AttemptCommandIntent.ModeChange.class::isInstance)
                .map(AttemptCommandIntent.ModeChange.class::cast);
        MaterializationObject desired = mode
                .map(change -> head.current().publishWithConfiguration(command.generation().id(),
                        head.current().revision(), now, change.mode(), change.selectedStrategy()))
                .orElseGet(() -> head.current().publish(command.generation().id(), head.current().revision(), now));
        moveHead(connection, desired, command.attempt().baseObjectRevision());
        retirePreviousGeneration(connection, head.publishedGeneration(), command);
        publishGeneration(connection, command, now);
        publishAttempt(connection, command, now);
        recordPublication(connection, command, admission, mode.isPresent(), event, now);
        requireCommitFence(connection, command.fence());
        return new PublicationResult(desired,
                JdbcMaterializationRows.publishedView(
                        command.generation(), command.evidence(), now), true);
    }

    private Head lockHead(Connection connection, PublishCommand command) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT " + JdbcMaterializationRows.OBJECT_COLUMNS + " FROM materialization.objects "
                        + "WHERE tenant_id=? AND object_name=? FOR UPDATE")) {
            JdbcMaterializationRows.bindObjectId(statement, 1, command.object());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw MaterializationException.notFound(command.object().canonicalName());
                }
                MaterializationObject current = JdbcMaterializationRows.mapObject(result);
                UUID publishedGeneration =
                        result.getObject("published_generation_id", UUID.class);
                requirePublicationHead(current, command);
                return new Head(current, publishedGeneration);
            }
        }
    }

    private static void requirePublicationHead(MaterializationObject current,
            PublishCommand command) {
        if (current.revision() != command.attempt().baseObjectRevision()) {
            throw MaterializationException.concurrentPublication(
                    "expected head revision " + command.attempt().baseObjectRevision()
                            + " but found " + current.revision() + " for "
                            + command.object().canonicalName());
        }
        boolean matchingState = current.state() == ObjectState.ACTIVE
                || current.state() == ObjectState.CREATING
                || current.state() == ObjectState.SUSPENDED
                || current.state() == ObjectState.FAILED;
        if (!current.incarnation().equals(command.generation().incarnation())
                || current.definitionRevision() != command.generation().definitionRevision()
                || !matchingState) {
            throw MaterializationException.invalidStateTransition(
                    "publication head does not match the candidate generation for "
                            + command.object().canonicalName());
        }
    }

    private static void moveHead(Connection connection, MaterializationObject desired,
            long expectedRevision) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE materialization.objects SET revision=?, published_generation_id=?, "
                        + "state=?, updated_at=?, refresh_mode=?, incremental_strategy=? "
                        + "WHERE tenant_id=? AND object_name=? AND revision=?")) {
            statement.setLong(1, desired.revision());
            statement.setObject(2, desired.publishedGeneration().orElseThrow().value());
            statement.setString(3, desired.state().name());
            setInstant(statement, 4, desired.updatedAt());
            statement.setString(5, desired.refreshMode().name());
            if (desired.incrementalStrategy().isPresent()) {
                statement.setString(6, desired.incrementalStrategy().orElseThrow().value());
            } else {
                statement.setNull(6, java.sql.Types.VARCHAR);
            }
            JdbcMaterializationRows.bindObjectId(statement, 7, desired.id());
            statement.setLong(9, expectedRevision);
            if (statement.executeUpdate() != 1) {
                throw MaterializationException.concurrentPublication(
                        "object head CAS lost for " + desired.id().canonicalName());
            }
        }
    }

    private static void retirePreviousGeneration(Connection connection, UUID publishedGeneration,
            PublishCommand command) throws SQLException {
        if (publishedGeneration == null
                || publishedGeneration.equals(command.generation().id().value())) {
            return;
        }
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE materialization.generations SET state='RETIRED' "
                        + "WHERE generation_id=? AND state='PUBLISHED'")) {
            statement.setObject(1, publishedGeneration);
            if (statement.executeUpdate() != 1) {
                throw MaterializationException.invalidStateTransition(
                        "previous head generation is not published");
            }
        }
    }

    private static void publishGeneration(Connection connection, PublishCommand command,
            Instant now) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE materialization.generations SET state='PUBLISHED', published_at=? "
                        + "WHERE generation_id=? AND state='COMMITTED'")) {
            setInstant(statement, 1, now);
            statement.setObject(2, command.generation().id().value());
            if (statement.executeUpdate() != 1) {
                throw MaterializationException.evidenceMismatch(
                        "generation " + command.generation().id().value()
                                + " is not committed and cannot be published");
            }
        }
    }

    private static void publishAttempt(Connection connection, PublishCommand command, Instant now)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE materialization.attempts SET state='PUBLISHED', updated_at=? "
                        + "WHERE attempt_id=? AND state='COMMITTED'")) {
            setInstant(statement, 1, now);
            statement.setObject(2, command.attempt().id().value());
            if (statement.executeUpdate() != 1) {
                throw MaterializationException.evidenceMismatch(
                        "attempt " + command.attempt().id().value()
                                + " is not committed and cannot be published");
            }
        }
    }

    private void recordPublication(Connection connection, PublishCommand command,
            JdbcMaterializationCommandReceipts.LockedAdmission admission, boolean modeApplied,
            MaterializationEvent event, Instant now) throws SQLException {
        JdbcMaterializationCommandReceipts.publish(connection, admission, command.attempt(),
                command.generation().id(), modeApplied, now);
        advanceDependentSchedules(connection, command.object(), now);
        JdbcMaterializationWrites.insertEvent(connection, event);
        if (modeApplied) {
            var mode = (AttemptCommandIntent.ModeChange) admission.receipt().intent().orElseThrow();
            JdbcMaterializationWrites.insertEvent(connection, MaterializationEvent.modeConfigurationPublished(
                    command.attempt(), command.generation().id(), mode, now));
        }
    }

    private record Head(MaterializationObject current, UUID publishedGeneration) {
    }

    /**
     * Brings unleased active dependent schedules due in the publish transaction.
     *
     * <p>Only current-definition edges count, and the scheduler still claims
     * each dependent under its own lease, so an upstream publication never
     * executes downstream work inline. Advancing the deadlines is part of the
     * publication atom: a committed upstream head always marks its dependents.</p>
     */
    private void advanceDependentSchedules(Connection connection, MaterializationId upstream,
            Instant now) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE materialization.schedules s SET next_due_at=?, version=s.version+1 "
                        + "FROM materialization.dependencies d "
                        + "JOIN materialization.objects o ON o.tenant_id=d.tenant_id "
                        + "AND o.object_name=d.downstream_object "
                        + "WHERE d.tenant_id=? AND d.upstream_object=? "
                        + "AND d.downstream_definition_revision=o.definition_revision "
                        + "AND d.downstream_object<>d.upstream_object "
                        + "AND o.state NOT IN ('DROPPING','DROPPED') "
                        + "AND s.tenant_id=d.tenant_id "
                        + "AND s.object_name=d.downstream_object AND s.state='ACTIVE' "
                        + "AND s.lease_owner IS NULL "
                        + "AND (s.next_due_at IS NULL OR s.next_due_at>?)")) {
            setInstant(statement, 1, now);
            JdbcMaterializationRows.bindObjectId(statement, 2, upstream);
            setInstant(statement, 4, now);
            statement.executeUpdate();
        }
    }

    private PublicationResult replayPublication(PublishCommand command, AttemptCommandReceipt receipt) {
        receipt.requireAttempt(command.attempt());
        var result = receipt.publication().orElseThrow();
        if (!result.attempt().equals(command.attempt().id())
                || !result.generation().equals(command.generation().id())) {
            throw MaterializationException.requestRejected("command already published a different reserved attempt");
        }
        MaterializationObject header = repository.findObject(receipt.object())
                .orElseThrow(() -> MaterializationException.notFound(receipt.object().canonicalName()));
        receipt.requireScope(header, command.attempt().requesting());
        Generation published = repository.findGeneration(result.generation())
                .orElseThrow(() -> MaterializationException.requestRejected(
                        "recorded publication generation is missing"));
        if (!published.producingAttempt().equals(result.attempt())
                || !published.incarnation().equals(receipt.incarnation())
                || published.evidence().filter(command.evidence()::equals).isEmpty()) {
            throw MaterializationException.evidenceMismatch("recorded publication does not match its exact attempt");
        }
        return new PublicationResult(header, published, false);
    }

    private void requireCommittedAttempt(Connection connection, PublishCommand command)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT state, base_object_revision, command_id FROM materialization.attempts "
                        + "WHERE attempt_id=? FOR SHARE")) {
            statement.setObject(1, command.attempt().id().value());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next() || !result.getString("state").equals("COMMITTED")) {
                    throw MaterializationException.evidenceMismatch(
                            "attempt " + command.attempt().id().value()
                                    + " is not in the committed state");
                }
                if (!result.getString("command_id").equals(command.attempt().commandId().value())) {
                    throw MaterializationException.requestRejected(
                            "publication does not match the original reserved command");
                }
                if (result.getLong("base_object_revision") != command.attempt().baseObjectRevision()) {
                    throw MaterializationException.concurrentPublication(
                            "publication does not match the original reserved head revision");
                }
            }
        }
        Optional<CommitEvidence> recorded = findEvidence(connection, command.attempt().id());
        if (recorded.isEmpty() || !recorded.orElseThrow().equals(command.evidence())) {
            throw MaterializationException.evidenceMismatch(
                    "publication evidence does not match the recorded attempt evidence");
        }
    }

    private void requireCommittedGeneration(Connection connection, PublishCommand command)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT state, producing_attempt_id, physical_catalog, physical_schema, "
                        + "physical_table FROM materialization.generations "
                        + "WHERE generation_id=? FOR SHARE")) {
            statement.setObject(1, command.generation().id().value());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()
                        || !result.getString("state").equals("COMMITTED")
                        || !result.getObject("producing_attempt_id", UUID.class)
                                .equals(command.attempt().id().value())
                        || !result.getString("physical_catalog")
                                .equals(command.generation().physicalTable().catalog())
                        || !result.getString("physical_schema")
                                .equals(command.generation().physicalTable().schema())
                        || !result.getString("physical_table")
                                .equals(command.generation().physicalTable().table())) {
                    throw MaterializationException.evidenceMismatch(
                            "generation " + command.generation().id().value()
                                    + " is not the committed candidate of its attempt");
                }
            }
        }
    }

    private static void lockExecutionAnchor(Connection connection, ExecutionFence fence) throws SQLException {
        // Keep the original execution owner stable across all publication mutations. Match the
        // materialization admission order: anchor before attempt and control lease.
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT execution_id FROM execution_anchor WHERE execution_id=? FOR SHARE")) {
            statement.setString(1, fence.executionAnchor());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw MaterializationException.fenceRejected("publication execution anchor is absent");
                }
            }
        }
    }

    private static void requireCommitFence(Connection connection, ExecutionFence fence) throws SQLException {
        // The anchor is already transaction-locked. Lock the current control lease only after
        // publication has acquired its remaining rows, then sample the DB clock separately.
        Instant leaderExpiry;
        Instant anchorExpiry;
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT l.epoch, l.expires_at AS leader_expiry, a.expires_at AS anchor_expiry "
                        + "FROM distributed_lease l CROSS JOIN execution_anchor a "
                        + "WHERE l.lease_key='coordinator_leader' AND a.execution_id=? FOR SHARE OF l")) {
            statement.setString(1, fence.executionAnchor());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next() || result.getLong("epoch") != fence.controlEpoch()) {
                    throw MaterializationException.fenceRejected("publication control lease was replaced");
                }
                leaderExpiry = getInstant(result, "leader_expiry");
                anchorExpiry = getInstant(result, "anchor_expiry");
            }
        }
        try (PreparedStatement statement = connection.prepareStatement("SELECT clock_timestamp() AS sampled_at");
             ResultSet result = statement.executeQuery()) {
            if (!result.next()) {
                throw new SQLException("publication database clock returned no row");
            }
            Instant now = getInstant(result, "sampled_at");
            if (!leaderExpiry.isAfter(now) || !anchorExpiry.isAfter(now) || fence.isExpiredAt(now)) {
                throw MaterializationException.fenceRejected("publication fence expired before commit");
            }
        }
    }

    private void requireLiveFence(Connection connection, ExecutionFence fence) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT l.epoch, l.expires_at > clock_timestamp() AS leader_live, "
                        + "a.expires_at > clock_timestamp() AS anchor_live, "
                        + "? > clock_timestamp() AS lease_live "
                        + "FROM distributed_lease l CROSS JOIN execution_anchor a "
                        + "WHERE l.lease_key='coordinator_leader' AND a.execution_id=?")) {
            setInstant(statement, 1, fence.leaseExpiresAt());
            statement.setString(2, fence.executionAnchor());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()
                        || result.getLong("epoch") != fence.controlEpoch()
                        || !result.getBoolean("leader_live")
                        || !result.getBoolean("anchor_live")
                        || !result.getBoolean("lease_live")) {
                    throw MaterializationException.fenceRejected(
                            "execution fence for anchor " + fence.executionAnchor()
                                    + " is not the live coordinator authority");
                }
            }
        }
    }

    private Optional<CommitEvidence> findEvidence(Connection connection, AttemptId attempt)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT connector_id, commit_fingerprint, manifest_hash, format_version, "
                        + "committed_at FROM materialization.commit_evidence WHERE attempt_id=?")) {
            statement.setObject(1, attempt.value());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return Optional.empty();
                }
                return Optional.of(new CommitEvidence(
                        result.getString("connector_id"),
                        result.getString("commit_fingerprint"),
                        result.getString("manifest_hash"),
                        result.getString("format_version"),
                        getInstant(result, "committed_at")));
            }
        }
    }

    private void moveToCommitted(Connection connection, AttemptId attempt, Instant now)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE materialization.attempts SET state='COMMITTED', updated_at=? "
                        + "WHERE attempt_id=? AND state IN ('PREPARING','BUILDING','QUARANTINED')")) {
            setInstant(statement, 1, now);
            statement.setObject(2, attempt.value());
            if (statement.executeUpdate() == 0) {
                try (PreparedStatement check = connection.prepareStatement(
                        "SELECT state FROM materialization.attempts WHERE attempt_id=?")) {
                    check.setObject(1, attempt.value());
                    try (ResultSet result = check.executeQuery()) {
                        if (!result.next() || !List.of("COMMITTED", "PUBLISHED")
                                .contains(result.getString("state"))) {
                            throw MaterializationException.evidenceMismatch(
                                    "attempt " + attempt.value() + " cannot move to committed");
                        }
                    }
                }
            }
        }
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE materialization.generations SET state='COMMITTED' "
                        + "WHERE producing_attempt_id=? AND state IN ('CANDIDATE','QUARANTINED')")) {
            statement.setObject(1, attempt.value());
            if (statement.executeUpdate() == 0) {
                try (PreparedStatement check = connection.prepareStatement(
                        "SELECT state FROM materialization.generations WHERE producing_attempt_id=?")) {
                    check.setObject(1, attempt.value());
                    try (ResultSet result = check.executeQuery()) {
                        if (!result.next() || !List.of("COMMITTED", "PUBLISHED")
                                .contains(result.getString("state"))) {
                            throw MaterializationException.evidenceMismatch(
                                    "generation of attempt " + attempt.value()
                                            + " cannot move to committed");
                        }
                    }
                }
            }
        }
    }

}
