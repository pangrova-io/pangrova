package org.pangrova.persistence.materialization.postgresql;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import javax.sql.DataSource;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Acquisition;
import org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.ReleaseObservation;
import org.pangrova.connector.api.materialization.OrdinarySourceHoldObserver.Selection;
import org.pangrova.connector.api.materialization.PinnedSource;
import org.pangrova.connector.api.materialization.SourceRef;
import org.pangrova.connector.api.materialization.SourceSnapshotRef;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.persistence.jdbc.operation.JdbcOperations.SqlFunction;
import org.pangrova.persistence.materialization.api.lifecycle.OrdinarySourceHoldEvidenceStore;

import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Appends ordinary source observations to the original, not-yet-admitted role. */
public final class JdbcOrdinarySourceHoldEvidence implements OrdinarySourceHoldEvidenceStore {
    private static final int MAX_EVIDENCE_BYTES = 16384;
    private static final int MAX_RELEASE_PAGE = 256;
    private static final int SELECTED_HOLD_PARAMETER = 11;
    private static final String MEMBER = """
            WHERE attempt_id=? AND connector_id=? AND catalog_name=? AND schema_name=? AND table_name=?
                AND endpoint_role='TARGET' AND evidence_contract=1
            """;
    private final JdbcMaterializationSql sql;

    public JdbcOrdinarySourceHoldEvidence(DataSource source) {
        sql = new JdbcMaterializationSql(source);
    }

    @Override
    public void reserve(Target target) {
        byte[] selected = selectionBytes(target);
        withOriginal("reserve ordinary source observation", target, connection -> {
            try (var statement = connection.prepareStatement("""
                    INSERT INTO materialization.source_pins (attempt_id,connector_id,catalog_name,schema_name,
                        table_name,snapshot_token,schema_fingerprint,policy_fingerprint,observed_at,expires_at,
                        state,endpoint_role,evidence_contract,selected_hold)
                    VALUES (?,?,?,?,?,?,?,?,?,?,'ACQUIRED','TARGET',1,?)
                    ON CONFLICT DO NOTHING
                    """)) {
                bindMember(statement, target);
                var snapshot = target.selected().intended().snapshot();
                statement.setString(6, snapshot.snapshotToken());
                statement.setString(7, snapshot.schemaFingerprint());
                statement.setString(8, snapshot.policyFingerprint());
                setInstant(statement, 9, snapshot.observedAt());
                setInstant(statement, 10, target.expiresAt());
                statement.setBytes(SELECTED_HOLD_PARAMETER, selected);
                statement.executeUpdate();
            }
            read(connection, target, selected);
            return null;
        });
    }

    @Override
    public Acquisition recordAcquired(Target target, Acquisition observed) {
        if (!target.selected().equals(observed.observed())
                || observed.observedAt().isBefore(target.selected().intended().snapshot().observedAt())) {
            throw conflict();
        }
        byte[] selected = selectionBytes(target);
        byte[] acquired = acquisitionBytes(selected, observed);
        return withOriginal("record ordinary acquired source observation", target, connection -> {
            var previous = read(connection, target, selected);
            if (previous.isPresent()) {
                return previous.orElseThrow();
            }
            try (var statement = connection.prepareStatement("""
                    UPDATE materialization.source_pins SET acquired_hold=?
                    """ + MEMBER + " AND acquired_hold IS NULL AND selected_hold=?")) {
                statement.setBytes(1, acquired);
                bindMember(statement, target, 2);
                statement.setBytes(7, selected);
                statement.executeUpdate();
            }
            return read(connection, target, selected).orElseThrow(JdbcOrdinarySourceHoldEvidence::conflict);
        });
    }

    @Override
    public Optional<Acquisition> findAcquired(Target target) {
        byte[] selected = selectionBytes(target);
        return withOriginal("reopen ordinary acquired source observation", target,
                connection -> read(connection, target, selected));
    }

    @Override
    public List<PendingRelease> pendingReleases(int limit) {
        if (limit < 1 || limit > MAX_RELEASE_PAGE) {
            throw new IllegalArgumentException("Invalid ordinary release candidate page size");
        }
        return sql.inTransaction("list ordinary source hold releases", connection -> {
            List<PendingRelease> pending = new ArrayList<>();
            try (var statement = connection.prepareStatement("""
                    SELECT p.attempt_id,p.selected_hold,p.acquired_hold
                    FROM materialization.source_pins p
                    JOIN materialization.attempts a ON a.attempt_id=p.attempt_id
                    WHERE p.endpoint_role='TARGET' AND p.evidence_contract=1 AND p.state='ACQUIRED'
                        AND p.acquired_hold IS NOT NULL AND a.ordinary_source_hold_drain_receipt IS NOT NULL
                    ORDER BY p.attempt_id LIMIT ?
                    """)) {
                statement.setInt(1, limit);
                try (var rows = statement.executeQuery()) {
                    while (rows.next()) {
                        var attempt = new AttemptId(rows.getObject(1, java.util.UUID.class));
                        byte[] selected = rows.getBytes(2);
                        byte[] acquired = rows.getBytes(3);
                        var selection = selection(attempt, selected);
                        var observed = MaterializationJson.tree(new String(acquired, StandardCharsets.UTF_8));
                        if (!Sha256Digests.equalSha256(observed.path("selectionSha256").asText(),
                                Sha256Digests.sha256Hex(selected))
                                || !selection.holderReference().equals(observed.path("holderReference").asText())
                                || !selection.sourceIdentity().equals(observed.path("sourceIdentity").asText())) {
                            throw conflict();
                        }
                        pending.add(new PendingRelease(attempt, selection, selected, acquired,
                                Instant.parse(observed.path("observedAt").asText())));
                    }
                }
            }
            return List.copyOf(pending);
        });
    }

    @Override
    public void confirmRelease(PendingRelease pending, ReleaseObservation observed) {
        Objects.requireNonNull(pending, "pending");
        Objects.requireNonNull(observed, "observed");
        if (!pending.selection().equals(observed.observed())
                || observed.observedAt().isBefore(pending.acquiredAt())) {
            throw conflict();
        }
        byte[] selected = pending.selectedHold();
        byte[] acquired = pending.acquiredHold();
        byte[] release = releaseBytes(selected, observed);
        var source = pending.selection().intended().source();
        sql.inTransaction("confirm ordinary source hold release", connection -> {
            try (var statement = connection.prepareStatement(
                    "SELECT state,selected_hold,acquired_hold,release_observation FROM materialization.source_pins "
                            + MEMBER + " FOR UPDATE")) {
                bindMember(statement, pending.attempt(), source, 1);
                try (var rows = statement.executeQuery()) {
                    if (!rows.next() || !MessageDigest.isEqual(selected, rows.getBytes(2))
                            || !MessageDigest.isEqual(acquired, rows.getBytes(3))) {
                        throw conflict();
                    }
                    if ("RELEASED".equals(rows.getString(1))) {
                        if (rows.getBytes(4) == null) {
                            throw conflict();
                        }
                        return null;
                    }
                    if (!"ACQUIRED".equals(rows.getString(1))) {
                        throw conflict();
                    }
                }
            }
            try (var statement = connection.prepareStatement(
                    "SELECT 1 FROM materialization.attempts a WHERE a.attempt_id=?"
                            + " AND a.ordinary_source_hold_drain_receipt IS NOT NULL FOR SHARE")) {
                statement.setObject(1, pending.attempt().value());
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) {
                        throw conflict();
                    }
                }
            }
            try (var statement = connection.prepareStatement("""
                    UPDATE materialization.source_pins SET state='RELEASED',release_observation=?
                    WHERE attempt_id=? AND connector_id=? AND catalog_name=? AND schema_name=? AND table_name=?
                        AND endpoint_role='TARGET' AND evidence_contract=1 AND state='ACQUIRED'
                        AND selected_hold=? AND acquired_hold=?
                    """)) {
                statement.setBytes(1, release);
                bindMember(statement, pending.attempt(), source, 2);
                statement.setBytes(7, selected);
                statement.setBytes(8, acquired);
                if (statement.executeUpdate() != 1) {
                    throw conflict();
                }
            }
            return null;
        });
    }

    private static Selection selection(AttemptId attempt, byte[] selected) {
        var node = MaterializationJson.tree(new String(selected, StandardCharsets.UTF_8));
        if (!"1".equals(node.path("version").asText()) || !"TARGET".equals(node.path("role").asText())
                || !attempt.value().toString().equals(node.path("attempt").asText())
                || !attempt.value().toString().equals(node.path("pinOwner").asText())) {
            throw conflict();
        }
        var source = new SourceRef(node.path("connector").asText(), node.path("catalog").asText(),
                node.path("schema").asText(), node.path("table").asText());
        var snapshot = new SourceSnapshotRef(source.connectorId(), node.path("snapshot").asText(),
                node.path("schemaFingerprint").asText(), node.path("policyFingerprint").asText(),
                Instant.parse(node.path("snapshotObservedAt").asText()), true);
        var intended = new PinnedSource(node.path("tenant").asText(), source, snapshot,
                node.path("pinOwner").asText());
        return new Selection(intended, node.path("snapshotId").asLong(),
                node.path("sourceIdentity").asText(), node.path("tableUuid").asText(),
                node.path("tableLocation").asText(), node.path("holderReference").asText());
    }

    private static byte[] releaseBytes(byte[] selected, ReleaseObservation observed) {
        var node = MaterializationJson.mapper().createObjectNode();
        node.put("version", 1);
        node.put("selectionSha256", Sha256Digests.sha256Hex(selected));
        node.put("holderReference", observed.observed().holderReference());
        node.put("sourceIdentity", observed.observed().sourceIdentity());
        node.put("tableUuid", observed.observed().tableUuid());
        node.put("tableLocation", observed.observed().tableLocation());
        node.put("observedAt", observed.observedAt().toString());
        return bounded(node.toString());
    }

    private <T> T withOriginal(String action, Target target, SqlFunction<Connection, T> observation) {
        var owner = target.owner();
        String holder = new ExecutionProcess(owner.ownerId(), owner.incarnation()).leaseHolderId();
        return sql.inTransaction(action, connection -> {
            requireOriginal(connection, target, holder);
            T result = observation.apply(connection);
            confirmControl(connection, target, holder);
            return result;
        });
    }

    private static void requireOriginal(Connection connection, Target target, String holder) throws SQLException {
        var owner = target.owner();
        // Keep the original anchor before the original attempt, like its plan admission.
        try (var statement = connection.prepareStatement("""
                SELECT 1 FROM execution_anchor WHERE execution_id=? AND owner_id=? AND owner_incarnation=?
                    AND fencing_token=? AND expires_at>clock_timestamp() AND expires_at>=? FOR SHARE
                """)) {
            statement.setString(1, owner.executionId());
            statement.setString(2, owner.ownerId());
            statement.setString(3, owner.incarnation());
            statement.setLong(4, owner.fencingToken());
            setInstant(statement, 5, target.expiresAt());
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw conflict();
                }
            }
        }
        var attempt = target.attempt();
        try (var statement = connection.prepareStatement("""
                SELECT 1 FROM materialization.attempts a WHERE a.attempt_id=? AND a.tenant_id=?
                    AND a.execution_anchor=? AND a.control_epoch=? AND a.source_vector_hash=?
                    AND a.refresh_kind='FULL' AND a.base_generation_id IS NULL
                    AND a.state IN ('PREPARING','BUILDING') AND a.lease_expires_at>clock_timestamp()
                    AND a.lease_expires_at>=?
                    AND EXISTS (SELECT 1 FROM distributed_lease l WHERE l.lease_key='coordinator_leader'
                        AND l.epoch=a.control_epoch AND l.holder_id=? AND l.expires_at>clock_timestamp())
                    AND NOT EXISTS (SELECT 1 FROM materialization.source_pins p
                        WHERE p.attempt_id=a.attempt_id AND p.evidence_contract=0)
                    AND NOT EXISTS (SELECT 1 FROM materialization.retained_read_holds h
                        WHERE h.attempt_id=a.attempt_id)
                    AND NOT EXISTS (SELECT 1 FROM materialization.attempt_plan_admissions d
                        WHERE d.attempt_id=a.attempt_id)
                    FOR UPDATE
                """)) {
            statement.setObject(1, attempt.id().value());
            statement.setString(2, attempt.object().tenant().value());
            statement.setString(3, owner.executionId());
            statement.setLong(4, attempt.fence().controlEpoch());
            statement.setString(5, attempt.sourceVector().canonicalHash());
            setInstant(statement, 6, target.expiresAt());
            statement.setString(7, holder);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) {
                    throw conflict();
                }
            }
        }
    }

    private static void confirmControl(Connection connection, Target target, String holder) throws SQLException {
        // requireOriginal already holds the exact anchor and attempt. Check all deadlines
        // after pinning the control row, including time spent waiting for the observation.
        try (var statement = connection.prepareStatement("""
                WITH control AS MATERIALIZED (
                    SELECT holder_id, epoch, expires_at FROM distributed_lease
                    WHERE lease_key='coordinator_leader' FOR SHARE
                )
                SELECT 1 FROM control c, execution_anchor e, materialization.attempts a
                WHERE a.attempt_id=? AND e.execution_id=a.execution_anchor
                    AND c.holder_id=? AND c.epoch=a.control_epoch AND c.expires_at>clock_timestamp()
                    AND e.expires_at>clock_timestamp() AND a.lease_expires_at>clock_timestamp()
                """)) {
            statement.setObject(1, target.attempt().id().value());
            statement.setString(2, holder);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw conflict();
            }
        }
    }

    private static Optional<Acquisition> read(Connection connection, Target target, byte[] selected)
            throws SQLException {
        try (var statement = connection.prepareStatement(
                "SELECT selected_hold,acquired_hold FROM materialization.source_pins " + MEMBER)) {
            bindMember(statement, target);
            try (var rows = statement.executeQuery()) {
                if (!rows.next() || !MessageDigest.isEqual(selected, rows.getBytes(1))) {
                    throw conflict();
                }
                byte[] acquired = rows.getBytes(2);
                if (acquired == null) {
                    return Optional.empty();
                }
                var node = MaterializationJson.tree(new String(acquired, StandardCharsets.UTF_8));
                var observed = new Acquisition(target.selected(), Instant.parse(node.path("observedAt").asText()));
                if (!MessageDigest.isEqual(acquired, acquisitionBytes(selected, observed))) {
                    throw conflict();
                }
                return Optional.of(observed);
            }
        }
    }

    private static void bindMember(PreparedStatement statement, Target target) throws SQLException {
        bindMember(statement, target, 1);
    }

    private static void bindMember(PreparedStatement statement, Target target, int offset) throws SQLException {
        bindMember(statement, target.attempt().id(), target.selected().intended().source(), offset);
    }

    private static void bindMember(PreparedStatement statement, AttemptId attempt, SourceRef source, int offset)
            throws SQLException {
        statement.setObject(offset++, attempt.value());
        statement.setString(offset++, source.connectorId());
        statement.setString(offset++, source.catalog());
        statement.setString(offset++, source.schema());
        statement.setString(offset, source.table());
    }

    private static byte[] selectionBytes(Target target) {
        var selected = target.selected();
        var pin = selected.intended();
        var node = MaterializationJson.mapper().createObjectNode();
        node.put("version", 1);
        node.put("attempt", target.attempt().id().value().toString());
        node.put("role", "TARGET");
        node.put("tenant", pin.tenant());
        node.put("connector", pin.source().connectorId());
        node.put("catalog", pin.source().catalog());
        node.put("schema", pin.source().schema());
        node.put("table", pin.source().table());
        node.put("catalogSha256", target.catalogSha256());
        node.put("execution", target.owner().executionId());
        node.put("owner", target.owner().ownerId());
        node.put("ownerIncarnation", target.owner().incarnation());
        node.put("fencingToken", target.owner().fencingToken());
        node.put("controlEpoch", target.attempt().fence().controlEpoch());
        node.put("snapshot", pin.snapshot().snapshotToken());
        node.put("schemaFingerprint", pin.snapshot().schemaFingerprint());
        node.put("policyFingerprint", pin.snapshot().policyFingerprint());
        node.put("snapshotObservedAt", pin.snapshot().observedAt().toString());
        node.put("expiresAt", target.expiresAt().toString());
        node.put("pinOwner", pin.pinOwner());
        node.put("snapshotId", selected.snapshotId());
        node.put("sourceIdentity", selected.sourceIdentity());
        node.put("tableUuid", selected.tableUuid());
        node.put("tableLocation", selected.tableLocation());
        node.put("holderReference", selected.holderReference());
        return bounded(node.toString());
    }

    private static byte[] acquisitionBytes(byte[] selected, Acquisition observed) {
        var node = MaterializationJson.mapper().createObjectNode();
        node.put("version", 1);
        node.put("selectionSha256", Sha256Digests.sha256Hex(selected));
        node.put("holderReference", observed.observed().holderReference());
        node.put("sourceIdentity", observed.observed().sourceIdentity());
        node.put("observedAt", observed.observedAt().toString());
        return bounded(node.toString());
    }

    private static byte[] bounded(String json) {
        byte[] encoded = json.getBytes(StandardCharsets.UTF_8);
        if (encoded.length == 0 || encoded.length > MAX_EVIDENCE_BYTES) {
            throw conflict();
        }
        return encoded;
    }

    private static MaterializationException conflict() {
        return MaterializationException.requestRejected("Ordinary source observation differs from the original target");
    }
}
