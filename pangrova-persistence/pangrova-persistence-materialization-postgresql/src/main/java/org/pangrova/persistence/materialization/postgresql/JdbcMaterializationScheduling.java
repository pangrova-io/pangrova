package org.pangrova.persistence.materialization.postgresql;

import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.UUID;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.ScheduleClaim;
import org.pangrova.materialization.api.domain.ScheduleSettlement;
import org.pangrova.materialization.api.domain.Schedule;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.CommandRecord;
import org.pangrova.materialization.api.port.SchedulingControlCommand;
import org.pangrova.materialization.api.port.SchedulingPauseCommand;
import org.pangrova.materialization.api.port.SchedulingTargetLagCommand;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Atomic scheduling control; header, tenant epoch, then schedule is the shared publication lock order. */
final class JdbcMaterializationScheduling {

    private final JdbcMaterializationSql sql;

    JdbcMaterializationScheduling(JdbcMaterializationSql sql) {
        this.sql = java.util.Objects.requireNonNull(sql, "sql");
    }

    void control(SchedulingControlCommand command) {
        sql.inTransaction("controlSchedule", connection -> {
            var current = lockObject(connection, command.object())
                    .orElseThrow(() -> MaterializationException.notFound(command.object().canonicalName()));
            command.requireIdentity(current);
            lockRegistryEpoch(connection, command.object().tenant());
            var schedule = lockSchedule(connection, command.object()).orElseThrow(() ->
                    MaterializationException.requestRejected("materialization has no durable schedule"));
            Optional<String> prior = receipt(connection, command);
            if (prior.isPresent()) {
                requireReceiptScope(prior.orElseThrow(), command);
                return null;
            }
            Instant now = databaseNow(connection);
            var desired = command.decide(current, schedule, now);
            var record = new CommandRecord(command.object().tenant(), command.commandId(),
                    reference(command, desired), now);
            if (!JdbcMaterializationWrites.recordCommand(connection, record)) {
                // A concurrent command on another object may have won the same tenant command key.
                requireReceiptScope(receipt(connection, command).orElseThrow(), command);
                return null;
            }
            boolean objectChanged = desired.object().revision() != current.revision();
            boolean scheduleChanged = desired.schedule().version() != schedule.version();
            if (objectChanged) {
                JdbcMaterializationWrites.updateObjectHeader(connection, desired.object(), current.revision());
            }
            if (scheduleChanged) {
                JdbcMaterializationWrites.updateSchedule(connection, desired.schedule(), schedule.version());
            }
            if (objectChanged || scheduleChanged) {
                JdbcMaterializationWrites.insertEvent(connection, command.event(current.definer(), now));
            }
            return null;
        });
    }

    static Optional<MaterializationObject> lockObject(Connection connection, MaterializationId object)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT " + JdbcMaterializationRows.OBJECT_COLUMNS + " FROM materialization.objects "
                        + "WHERE tenant_id=? AND object_name=? FOR UPDATE")) {
            JdbcMaterializationRows.bindObjectId(statement, 1, object);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(JdbcMaterializationRows.mapObject(result)) : Optional.empty();
            }
        }
    }

    static void lockRegistryEpoch(Connection connection, org.pangrova.materialization.api.domain.TenantId tenant)
            throws SQLException {
        // Publication advances the epoch before touching dependent schedule rows.
        // Lock the existing row in that same order, without advancing it for a schedule-only change.
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT epoch FROM materialization.registry_epochs WHERE tenant_id=? FOR UPDATE")) {
            statement.setString(1, tenant.value());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw MaterializationJson.corrupt("materialization registry epoch is missing");
                }
            }
        }
    }

    static Optional<Schedule> lockSchedule(Connection connection, MaterializationId object)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT " + JdbcMaterializationRows.SCHEDULE_COLUMNS + " FROM materialization.schedules "
                        + "WHERE tenant_id=? AND object_name=? FOR UPDATE")) {
            JdbcMaterializationRows.bindObjectId(statement, 1, object);
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(JdbcMaterializationRows.mapSchedule(result)) : Optional.empty();
            }
        }
    }

    Optional<ScheduleClaim> claimDue(String owner, Duration leaseDuration) {
        return sql.inTransaction("claimDueSchedule", connection -> {
            Instant now = databaseNow(connection);
            ScheduleClaim claim;
            try (PreparedStatement statement = connection.prepareStatement("""
                    SELECT s.tenant_id, s.object_name, s.target_lag_ms, s.next_due_at, s.last_success_at,
                        s.consecutive_failures, s.state, s.lease_owner, s.lease_expires_at, s.version,
                        o.incarnation_id AS claim_incarnation, o.revision AS claim_object_revision
                    FROM materialization.schedules s
                    JOIN materialization.objects o ON o.tenant_id=s.tenant_id AND o.object_name=s.object_name
                    WHERE s.state='ACTIVE' AND o.state='ACTIVE' AND o.published_generation_id IS NOT NULL
                        AND s.next_due_at<=?
                        AND (s.lease_expires_at IS NULL OR s.lease_expires_at<=?)
                    ORDER BY s.next_due_at, s.tenant_id, s.object_name
                    LIMIT 1 FOR UPDATE OF s SKIP LOCKED
                    """)) {
                setInstant(statement, 1, now);
                setInstant(statement, 2, now);
                try (ResultSet result = statement.executeQuery()) {
                    if (!result.next()) {
                        return Optional.empty();
                    }
                    Schedule claimed = JdbcMaterializationRows.mapSchedule(result).claim(owner, now, leaseDuration);
                    claim = new ScheduleClaim(claimed,
                            new IncarnationId(result.getObject("claim_incarnation", UUID.class)),
                            result.getLong("claim_object_revision"));
                }
            }
            // RETURNING reports the persisted database timestamp precision and version without a second
            // SELECT or a second acquisition of the schedule row already locked by the due scan.
            Schedule issued = JdbcMaterializationWrites.updateAndReadSchedule(
                    connection, claim.schedule(), claim.schedule().version() - 1);
            if (issued.lease().orElseThrow().isExpiredAt(now)) {
                throw MaterializationException.requestRejected("schedule lease is too short for the durable clock");
            }
            return Optional.of(new ScheduleClaim(issued, claim.incarnation(), claim.objectRevision()));
        });
    }

    /** The original claim must still own its exact schedule at the durable attempt reservation boundary. */
    static void requireReservation(Connection connection, ScheduleClaim claim, RefreshAttempt attempt,
            MaterializationObject object) throws SQLException {
        claim.requireAttempt(attempt);
        claim.requireHeader(object);
        Schedule schedule = lockSchedule(connection, claim.object()).orElseThrow(() ->
                MaterializationException.concurrentPublication("scheduled materialization lost its schedule"));
        if (!claim.matchesSchedule(object, schedule, databaseNow(connection))) {
            throw MaterializationException.concurrentPublication("scheduled refresh no longer owns its original lease");
        }
    }

    boolean settle(ScheduleClaim claim, ScheduleSettlement settlement) {
        return sql.inTransaction("settleScheduleClaim", connection -> {
            Optional<MaterializationObject> object = lockObject(connection, claim.object());
            if (object.isEmpty()) {
                return false;
            }
            // Order the dependency observation with upstream publication. Claim admission itself
            // never owns the registry row; publication and settlement both lock object -> epoch -> schedule.
            if (settlement instanceof ScheduleSettlement.Success) {
                lockRegistryEpoch(connection, claim.object().tenant());
            }
            Optional<Schedule> schedule = lockSchedule(connection, claim.object());
            Instant now = databaseNow(connection);
            if (schedule.isEmpty() || !claim.matchesSchedule(object.orElseThrow(), schedule.orElseThrow(), now)) {
                return false;
            }
            Schedule current = schedule.orElseThrow();
            Instant completedAt = settlement instanceof ScheduleSettlement.Success
                    ? JdbcMaterializationCommandReceipts.requirePublishedSchedule(connection, claim) : now;
            var next = settlement.apply(current, completedAt);
            if (settlement instanceof ScheduleSettlement.Success
                    && hasUnconsumedDependency(connection, object.orElseThrow())) {
                next = current.recordSuccessWithPendingDependency(completedAt, now);
            }
            JdbcMaterializationWrites.updateSchedule(connection, next, current.version());
            return true;
        });
    }

    /**
     * Discover a dependency published while the current downstream lease was active.
     * Such a publication cannot move the leased deadline, and the new downstream head
     * may have been planned against the previous upstream table. Use the actual
     * published physical generation membership instead of wall-clock ordering.
     */
    private static boolean hasUnconsumedDependency(Connection connection, MaterializationObject object)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                SELECT g.physical_catalog, g.physical_schema, g.physical_table
                FROM materialization.dependencies d
                JOIN materialization.objects upstream
                    ON (upstream.tenant_id, upstream.object_name) = (d.tenant_id, d.upstream_object)
                JOIN materialization.generations g ON g.generation_id=upstream.published_generation_id
                WHERE d.tenant_id=? AND d.downstream_object=?
                    AND d.downstream_definition_revision=? AND d.dependency_kind='DIRECT'
                    AND upstream.state IN ('ACTIVE','SUSPENDED') AND g.state='PUBLISHED'
                """)) {
            JdbcMaterializationRows.bindObjectId(statement, 1, object.id());
            statement.setLong(3, object.definitionRevision());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    return false;
                }
                var consumed = publishedSources(connection, object);
                do {
                    var source = new PhysicalTableRef(
                            result.getString("physical_catalog"), result.getString("physical_schema"),
                            result.getString("physical_table"));
                    if (!consumed.contains(source)) {
                        return true;
                    }
                } while (result.next());
                return false;
            }
        }
    }

    private static Set<PhysicalTableRef> publishedSources(
            Connection connection, MaterializationObject object) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("""
                SELECT source_vector, source_vector_hash FROM materialization.generations
                WHERE generation_id=? AND tenant_id=? AND object_name=? AND incarnation_id=? AND state='PUBLISHED'
                """)) {
            statement.setObject(1, object.publishedGeneration().orElseThrow().value());
            JdbcMaterializationRows.bindObjectId(statement, 2, object.id());
            statement.setObject(4, object.incarnation().value());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw MaterializationJson.corrupt("published dependency source vector unavailable");
                }
                return JdbcMaterializationRows.mapSourceVector(result).snapshots().keySet().stream()
                        .filter(source -> InternalNamespace.isReservedSchema(
                                source.schema()))
                        .map(source -> new PhysicalTableRef(
                                source.catalog(), source.schema(), source.table()))
                        .collect(Collectors.toUnmodifiableSet());
            }
        }
    }

    private static Optional<String> receipt(Connection connection, SchedulingControlCommand command)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT result_reference FROM materialization.commands WHERE tenant_id=? AND command_id=?")) {
            statement.setString(1, command.object().tenant().value());
            statement.setString(2, command.commandId().value());
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(result.getString(1)) : Optional.empty();
            }
        }
    }

    static Instant databaseNow(Connection connection) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement("SELECT clock_timestamp() AS observed_at");
                ResultSet result = statement.executeQuery()) {
            if (!result.next()) {
                throw new SQLException("database clock unavailable");
            }
            return getInstant(result, "observed_at");
        }
    }

    private static String reference(SchedulingControlCommand command, SchedulingControlCommand.Transition desired) {
        var reference = MaterializationJson.mapper().createObjectNode();
        reference.put("object", command.object().canonicalName());
        reference.put("incarnation", command.incarnation().value().toString());
        if (command instanceof SchedulingPauseCommand pause) {
            reference.put("action", JdbcMaterializationRows.SCHEDULING_PAUSE_ACTION);
            reference.put("requested_action", pause.action().name());
        } else if (command instanceof SchedulingTargetLagCommand lag) {
            reference.put("action", JdbcMaterializationRows.SCHEDULING_TARGET_LAG_ACTION);
            reference.put("requested_target_lag_ms", lag.targetLag().value().toMillis());
        } else {
            throw new IllegalArgumentException("unsupported scheduling intent");
        }
        reference.put("requesting", command.requester().name());
        reference.put("revision", desired.object().revision());
        reference.put("schedule_version", desired.schedule().version());
        return reference.toString();
    }

    private static void requireReceiptScope(String receipt, SchedulingControlCommand command) {
        var reference = MaterializationJson.tree(receipt);
        if (reference == null || !fieldEquals(reference, "object", command.object().canonicalName())
                || !fieldEquals(reference, "incarnation", command.incarnation().value().toString())
                || !matchesIntent(reference, command)
                || !fieldEquals(reference, "requesting", command.requester().name())) {
            throw MaterializationException.requestRejected(
                    "command id " + command.commandId().value() + " names another scheduling intent");
        }
    }

    private static boolean matchesIntent(JsonNode reference, SchedulingControlCommand command) {
        if (command instanceof SchedulingPauseCommand pause) {
            return fieldEquals(reference, "action", JdbcMaterializationRows.SCHEDULING_PAUSE_ACTION)
                    && fieldEquals(reference, "requested_action", pause.action().name());
        }
        if (command instanceof SchedulingTargetLagCommand lag) {
            JsonNode saved = reference.path("requested_target_lag_ms");
            return fieldEquals(reference, "action", JdbcMaterializationRows.SCHEDULING_TARGET_LAG_ACTION)
                    && saved.isIntegralNumber() && saved.canConvertToLong()
                    && saved.longValue() == lag.targetLag().value().toMillis();
        }
        return false;
    }

    private static boolean fieldEquals(JsonNode reference, String field, String expected) {
        var value = reference.path(field);
        return value.isTextual() && expected.equals(value.textValue());
    }
}
