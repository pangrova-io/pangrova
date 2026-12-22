package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.protocol.catalog.PaimonHostCompactionAuthority.PublicationRecoveryGrant;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority.Recorded;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Map;
import java.util.UUID;

/** Separate publication-only decision, borrowing the existing backend-issued successor grants. */
final class JdbcPaimonCompactionRecoveryFence {
    private JdbcPaimonCompactionRecoveryFence() {}

    static void require(Connection c, Recorded original, PublicationRecoveryGrant grant,
            UUID expectedRevision, long expectedSnapshot) throws SQLException {
        var execution = grant.execution();
        if (c.getAutoCommit() || !execution.executionId().equals(original.admission().run().runId().toString())) {
            throw new IllegalArgumentException("Recovery decision must own the same original execution transaction");
        }
        try (var statement = c.prepareStatement(
                "SELECT require_live_paimon_compaction_recovery_decision(?,?,?,?,?,?,?,?)")) {
            statement.setString(1, original.admission().fingerprint());
            statement.setString(2, execution.ownerId());
            statement.setString(3, execution.ownerIncarnation());
            statement.setLong(4, execution.fencingToken());
            statement.setString(5, grant.maintenanceHolder());
            statement.setLong(6, grant.maintenanceEpoch());
            statement.setObject(7, expectedRevision);
            statement.setLong(8, expectedSnapshot);
            statement.execute();
        }
    }

    static void requirePreparation(Connection c, Recorded original, PublicationRecoveryGrant grant)
            throws SQLException {
        var execution = grant.execution();
        var publication = original.admission().publication();
        if (c.getAutoCommit() || !execution.executionId().equals(original.admission().run().runId().toString())) {
            throw new IllegalArgumentException("Paimon recovery preparation requires its original execution");
        }
        try (var statement = c.prepareStatement(
                "SELECT require_live_paimon_compaction_metadata_recovery(?,?,?,?,?,?,?,?)")) {
            statement.setString(1, original.admission().fingerprint());
            statement.setString(2, execution.ownerId());
            statement.setString(3, execution.ownerIncarnation());
            statement.setLong(4, execution.fencingToken());
            statement.setString(5, grant.maintenanceHolder());
            statement.setLong(6, grant.maintenanceEpoch());
            statement.setObject(7, publication.revision());
            statement.setLong(8, publication.snapshot());
            statement.execute();
        }
    }

    /** Private receipt appended to, never replacing, the original maintenance admission. */
    static Map<String, String> details(Recorded original, PublicationRecoveryGrant grant) {
        var execution = grant.execution();
        return Map.of("paimon_recovery_publication", original.admission().fingerprint(),
                "paimon_recovery_execution_owner", execution.ownerId(),
                "paimon_recovery_execution_incarnation", execution.ownerIncarnation(),
                "paimon_recovery_execution_fence", Long.toString(execution.fencingToken()),
                "paimon_recovery_lease_holder", grant.maintenanceHolder(),
                "paimon_recovery_lease_epoch", Long.toString(grant.maintenanceEpoch()));
    }
}
