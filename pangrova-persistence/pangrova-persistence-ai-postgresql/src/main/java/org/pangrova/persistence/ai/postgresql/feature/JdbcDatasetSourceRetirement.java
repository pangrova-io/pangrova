package org.pangrova.persistence.ai.postgresql.feature;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.util.Optional;
import java.util.function.Predicate;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Key;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.PinState;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.State;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;

import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.WHERE_KEY;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.bindKey;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.one;
import static org.pangrova.persistence.ai.postgresql.feature.JdbcTrainingDatasetLifecycleStore.require;
import static org.pangrova.persistence.jdbc.operation.JdbcOperations.setInstant;

/** Source-retention state transitions, serialized against publication and read admission. */
final class JdbcDatasetSourceRetirement {
    private JdbcDatasetSourceRetirement() {}

    static Optional<Version> claim(Connection connection, Key key, Instant now) throws SQLException {
        Version version = require(connection, key, true);
        if (JdbcDatasetSourceHolds.find(connection, key).size() > 1) return Optional.empty();
        if (version.state() != State.RETIRING || version.definition().retentionUntil().isAfter(now)) {
            return Optional.empty();
        }
        if (version.pinState() == PinState.RELEASING) {
            return Optional.of(version);
        }
        // INTENDED is an uncertain external commit; never race an unknown in-flight connector mutation.
        if (version.pinState() != PinState.PINNED) {
            return Optional.empty();
        }
        JdbcTrainingReadLeases.reconcileSnapshotVersion(connection, key, now);
        try (var statement = connection.prepareStatement("""
                UPDATE training_dataset_lifecycle d SET pin_state='RELEASING',updated_at=?
                """ + WHERE_KEY + """
                 AND NOT EXISTS (SELECT 1 FROM training_dataset_read_leases r
                     WHERE r.tenant_id=d.tenant_id AND r.catalog_name=d.catalog_name
                     AND r.schema_name=d.schema_name AND r.dataset_name=d.dataset_name
                     AND r.version=d.version AND r.state<>'DRAINED')
                 AND (job_id IS NULL OR EXISTS (SELECT 1 FROM artifact_build_jobs j
                    JOIN artifact_execution_routes route ON route.tenant_id=j.tenant_id AND route.job_id=j.job_id
                    WHERE j.tenant_id=d.tenant_id AND j.job_id=d.job_id
                    AND j.state IN ('PUBLISHED','FAILED','CANCELLED')
                    AND NOT EXISTS (SELECT 1 FROM execution_anchor a WHERE a.execution_id=route.execution_id)))
                """)) {
            setInstant(statement, 1, now);
            bindKey(statement, key, 2);
            if (statement.executeUpdate() != 1) {
                return Optional.empty();
            }
        }
        JdbcTrainingArtifactRetirement.retireExactExportManifest(connection, version);
        return Optional.of(require(connection, key, false));
    }

    static Version acknowledge(Connection connection, Key key, String pinOwner, Instant now) throws SQLException {
        Version version = require(connection, key, true);
        if (!version.definition().pinOwner().equals(pinOwner)
                || (version.pinState() != PinState.RELEASING && version.pinState() != PinState.RELEASED)) {
            throw new IllegalStateException("Training Dataset source release differs from exact authorized claim");
        }
        if (version.pinState() == PinState.RELEASING) {
            try (var statement = connection.prepareStatement("UPDATE training_dataset_lifecycle SET "
                    + "pin_state='RELEASED',state=CASE WHEN job_id IS NULL THEN 'RETIRED' "
                    + "ELSE 'RETIRING' END,updated_at=?" + WHERE_KEY)) {
                setInstant(statement, 1, now);
                bindKey(statement, key, 2);
                one(statement, "record source release");
            }
        }
        return require(connection, key, false);
    }

    static Version begin(Connection connection, Key key, Instant now) throws SQLException {
        Version version = require(connection, key, true);
        if (version.state() == State.RETIRING || version.state() == State.RETIRED) {
            return version;
        }
        try (var statement = connection.prepareStatement(
                "UPDATE training_dataset_lifecycle SET state=CASE WHEN pin_state='ABSENT' "
                        + "THEN 'RETIRED' ELSE 'RETIRING' END,updated_at=?" + WHERE_KEY)) {
            setInstant(statement, 1, now);
            bindKey(statement, key, 2);
            one(statement, "retire Training Dataset");
        }
        return require(connection, key, false);
    }

    static boolean revokeUnconfirmed(Connection connection, Key key, Instant now, Predicate<Version> terminalRevoke)
            throws SQLException {
        var version = require(connection, key, true);
        if (JdbcDatasetSourceHolds.find(connection, key).size() > 1) return false;
        if (version.state() != State.RETIRING || version.pinState() != PinState.INTENDED
                || version.definition().retentionUntil().isAfter(now) || version.intent().isEmpty()
                || version.export().isPresent() || version.snapshot().isPresent()) {
            return false;
        }
        // No physical side effect before proving absence of any admitted read of this exact version.
        try (var statement = connection.prepareStatement("SELECT 1 FROM training_dataset_read_leases" + WHERE_KEY)) {
            bindKey(statement, key, 1);
            try (var rows = statement.executeQuery()) {
                if (rows.next()) return false;
            }
        }
        if (!terminalRevoke.test(version)) return false;
        try (var statement = connection.prepareStatement("UPDATE training_dataset_lifecycle SET state='RETIRED',"
                + "pin_state='RELEASED',updated_at=?" + WHERE_KEY + " AND state='RETIRING' AND pin_state='INTENDED'")) {
            setInstant(statement, 1, now);
            bindKey(statement, key, 2);
            one(statement, "acknowledge terminal source revocation");
        }
        return true;
    }
}
