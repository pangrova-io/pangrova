package org.pangrova.persistence.materialization.postgresql;

import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Locale;
import java.util.Optional;
import java.util.UUID;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.ScheduleClaim;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.port.AttemptCommandReceipt;
import org.pangrova.materialization.api.port.CommandRecord;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.getInstant;

/** Owns the existing tenant command row from exact admission until immutable publication. */
final class JdbcMaterializationCommandReceipts {

    private JdbcMaterializationCommandReceipts() { }

    static CommandRecord record(AttemptCommandReceipt receipt, Instant now) {
        var reference = MaterializationJson.mapper().createObjectNode();
        reference.put("object", receipt.object().canonicalName());
        reference.put("incarnation", receipt.incarnation().value().toString());
        reference.put("requesting", receipt.requesting().name());
        String admission = receipt.admission().name().toLowerCase(Locale.ROOT);
        reference.put("admission", admission);
        reference.put("action", receipt.publication().isPresent() ? "published" : admission);
        reference.put("trigger", receipt.trigger().name());
        reference.put("revision", receipt.resultRevision());
        reference.put("base_revision", receipt.baseObjectRevision());
        reference.put("definition_revision", receipt.definitionRevision());
        receipt.publication().ifPresent(value -> {
            reference.put("attempt", value.attempt().value().toString());
            reference.put("generation", value.generation().value().toString());
        });
        return new CommandRecord(receipt.object().tenant(), receipt.commandId(), reference.toString(), now);
    }

    static AttemptCommandReceipt decode(CommandRecord command) {
        JsonNode json = MaterializationJson.tree(command.resultReference());
        try {
            if (json == null) {
                throw new IllegalArgumentException("missing command reference");
            }
            var object = MaterializationId.parse(text(json, "object"));
            if (!command.tenant().equals(object.tenant())) {
                throw new IllegalArgumentException("command tenant differs from receipt");
            }
            var admission = AttemptCommandReceipt.Admission.valueOf(text(json, "admission").toUpperCase(Locale.ROOT));
            String action = text(json, "action");
            Optional<AttemptCommandReceipt.Publication> published;
            if ("published".equals(action)) {
                published = Optional.of(new AttemptCommandReceipt.Publication(
                        new AttemptId(UUID.fromString(text(json, "attempt"))),
                        new GenerationId(UUID.fromString(text(json, "generation")))));
            } else if (action.equals(admission.name().toLowerCase(Locale.ROOT))) {
                published = Optional.empty();
            } else {
                throw new IllegalArgumentException("command action differs from admission");
            }
            var decoded = new AttemptCommandReceipt(command.commandId(), object,
                    new IncarnationId(UUID.fromString(text(json, "incarnation"))),
                    new Principal(text(json, "requesting")), admission, TriggerKind.valueOf(text(json, "trigger")),
                    number(json, "base_revision"), number(json, "definition_revision"), published);
            if (decoded.resultRevision() != number(json, "revision")) {
                throw new IllegalArgumentException("command result revision differs from its original admission");
            }
            return decoded;
        } catch (IllegalArgumentException invalid) {
            throw MaterializationException.requestRejected("command does not have an exact attempt receipt");
        }
    }

    static void admit(Connection connection, AttemptCommandReceipt receipt, Instant now) throws SQLException {
        if (!JdbcMaterializationWrites.recordCommand(connection, record(receipt, now))) {
            throw MaterializationException.requestRejected("command is already admitted to another operation");
        }
    }

    static void reserve(Connection connection, RefreshAttempt attempt) throws SQLException {
        Optional<CommandRecord> current = lock(connection, attempt.object().tenant(), attempt.commandId());
        if (current.isEmpty()) {
            if (attempt.trigger() == TriggerKind.CREATION) {
                throw MaterializationException.requestRejected("creation attempt has no original command admission");
            }
            var receipt = AttemptCommandReceipt.reserved(attempt);
            if (JdbcMaterializationWrites.recordCommand(connection, record(receipt, attempt.createdAt()))) {
                return;
            }
            current = lock(connection, attempt.object().tenant(), attempt.commandId());
        }
        var receipt = decode(current.orElseThrow());
        receipt.requireAttempt(attempt);
        if (receipt.publication().isPresent()) {
            throw MaterializationException.concurrentPublication("command already has a published attempt");
        }
    }

    static void publish(Connection connection, RefreshAttempt attempt, GenerationId generation, Instant now)
            throws SQLException {
        CommandRecord current = lock(connection, attempt.object().tenant(), attempt.commandId()).orElseThrow(
                () -> MaterializationException.requestRejected("publication has no original command admission"));
        var receipt = decode(current);
        var published = receipt.published(attempt, generation);
        try (PreparedStatement statement = connection.prepareStatement(
                "UPDATE materialization.commands SET result_reference=? "
                        + "WHERE tenant_id=? AND command_id=? AND result_reference=?")) {
            statement.setString(1, record(published, now).resultReference());
            statement.setString(2, current.tenant().value());
            statement.setString(3, current.commandId().value());
            statement.setString(4, current.resultReference());
            if (statement.executeUpdate() != 1) {
                throw MaterializationException.concurrentPublication("original command publication CAS lost");
            }
        }
    }

    static Instant requirePublishedSchedule(Connection connection, ScheduleClaim claim) throws SQLException {
        var record = lock(connection, claim.object().tenant(), claim.commandId()).orElseThrow(() ->
                MaterializationException.evidenceMismatch("scheduled completion has no original publication receipt"));
        var receipt = decode(record);
        receipt.requireIntent(AttemptCommandReceipt.Admission.RESERVED, TriggerKind.SCHEDULED);
        if (!receipt.object().equals(claim.object()) || !receipt.incarnation().equals(claim.incarnation())) {
            throw MaterializationException.evidenceMismatch("scheduled publication belongs to another incarnation");
        }
        var publication = receipt.publication().orElseThrow(() ->
                MaterializationException.evidenceMismatch("scheduled command has not published"));
        try (PreparedStatement statement = connection.prepareStatement("""
                SELECT g.published_at
                FROM materialization.attempts a
                JOIN materialization.generations g ON g.producing_attempt_id=a.attempt_id
                    AND (g.tenant_id,g.object_name,g.incarnation_id,g.definition_revision)
                        = (a.tenant_id,a.object_name,a.incarnation_id,a.definition_revision)
                JOIN materialization.commit_evidence e ON e.attempt_id=a.attempt_id
                WHERE a.attempt_id=? AND g.generation_id=? AND a.command_id=?
                    AND a.tenant_id=? AND a.object_name=? AND a.incarnation_id=?
                    AND a.requesting_principal=? AND a.base_object_revision=? AND a.definition_revision=?
                    AND a.trigger_kind='SCHEDULED' AND a.state='PUBLISHED'
                    AND g.state IN ('PUBLISHED','RETIRED','COLLECTED') AND g.published_at IS NOT NULL
                """)) {
            statement.setObject(1, publication.attempt().value());
            statement.setObject(2, publication.generation().value());
            statement.setString(3, claim.commandId().value());
            JdbcMaterializationRows.bindObjectId(statement, 4, claim.object());
            statement.setObject(6, receipt.incarnation().value());
            statement.setString(7, receipt.requesting().name());
            statement.setLong(8, receipt.baseObjectRevision());
            statement.setLong(9, receipt.definitionRevision());
            try (ResultSet result = statement.executeQuery()) {
                if (!result.next()) {
                    throw MaterializationException.evidenceMismatch(
                            "scheduled completion has no exact published generation");
                }
                return getInstant(result, "published_at");
            }
        }
    }

    static Optional<CommandRecord> lock(Connection connection, TenantId tenant, CommandId id) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT result_reference, created_at FROM materialization.commands "
                        + "WHERE tenant_id=? AND command_id=? FOR UPDATE")) {
            statement.setString(1, tenant.value());
            statement.setString(2, id.value());
            try (ResultSet result = statement.executeQuery()) {
                return result.next() ? Optional.of(new CommandRecord(tenant, id, result.getString("result_reference"),
                        getInstant(result, "created_at"))) : Optional.empty();
            }
        }
    }

    private static String text(JsonNode json, String name) {
        JsonNode value = json.path(name);
        if (!value.isTextual() || value.textValue().isBlank()) {
            throw new IllegalArgumentException("missing command receipt text: " + name);
        }
        return value.textValue();
    }

    private static long number(JsonNode json, String name) {
        JsonNode value = json.path(name);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new IllegalArgumentException("missing command receipt number: " + name);
        }
        return value.longValue();
    }
}
