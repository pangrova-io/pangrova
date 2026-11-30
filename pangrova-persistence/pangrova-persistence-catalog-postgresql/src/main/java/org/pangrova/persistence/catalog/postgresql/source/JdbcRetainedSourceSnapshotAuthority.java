package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceSnapshot;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;

/** Exact immutable accepted-membership holds, isolated from catalog head and write publication logic. */
final class JdbcRetainedSourceSnapshotAuthority {
    enum Operation { PIN, VALIDATE, RELEASE }

    private JdbcRetainedSourceSnapshotAuthority() {}

    static void apply(Connection connection, SourceSnapshot accepted, SnapshotPinOwner owner, Operation operation)
            throws SQLException {
        String predicate = "catalog_name=? AND catalog_incarnation=? AND tenant_id=? AND table_id=? "
                + "AND published_version=? AND fingerprint=? AND owner_namespace=? "
                + "AND owner_generation=? AND owner_attempt=?";
        if (operation == Operation.PIN) {
            try (var statement = connection.prepareStatement(
                    "INSERT INTO managed_source_retained_snapshot_pins "
                    + "(catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint,"
                    + "owner_namespace,owner_generation,owner_attempt) VALUES (?,?,?,?,?,?,?,?,?) "
                    + "ON CONFLICT DO NOTHING")) {
                bindRetention(statement, accepted, owner);
                statement.executeUpdate();
            }
        }
        if (operation == Operation.RELEASE) {
            // Record a tombstone even if a prior acquisition acknowledgement was lost.
            try (var statement = connection.prepareStatement(
                    "INSERT INTO managed_source_retained_snapshot_pins "
                    + "(catalog_name,catalog_incarnation,tenant_id,table_id,published_version,fingerprint,"
                    + "owner_namespace,owner_generation,owner_attempt,released_at) "
                    + "VALUES (?,?,?,?,?,?,?,?,?,CURRENT_TIMESTAMP) "
                    + "ON CONFLICT DO NOTHING")) {
                bindRetention(statement, accepted, owner);
                statement.executeUpdate();
            }
            try (var statement = connection.prepareStatement(
                    "UPDATE managed_source_retained_snapshot_pins SET released_at=CURRENT_TIMESTAMP WHERE "
                    + predicate + " AND released_at IS NULL")) {
                bindRetention(statement, accepted, owner);
                statement.executeUpdate();
            }
        } else {
            try (var statement = connection.prepareStatement(
                    "SELECT 1 FROM managed_source_retained_snapshot_pins WHERE "
                    + predicate + " AND released_at IS NULL")) {
                bindRetention(statement, accepted, owner);
                try (var result = statement.executeQuery()) {
                    if (!result.next()) throw new IllegalStateException("Retained source owner has no active pin");
                }
            }
        }
    }

    private static void bindRetention(PreparedStatement statement, SourceSnapshot snapshot,
            SnapshotPinOwner owner) throws SQLException {
        statement.setString(1, snapshot.reference().deployment().catalog());
        statement.setString(2, snapshot.reference().deployment().incarnation());
        statement.setString(3, snapshot.table().key().tenant());
        statement.setString(4, snapshot.table().tableId());
        statement.setLong(5, snapshot.table().version());
        statement.setString(6, snapshot.reference().membershipId());
        statement.setString(7, owner.indexId());
        statement.setInt(8, owner.generation());
        statement.setString(9, owner.attemptId());
    }

}
