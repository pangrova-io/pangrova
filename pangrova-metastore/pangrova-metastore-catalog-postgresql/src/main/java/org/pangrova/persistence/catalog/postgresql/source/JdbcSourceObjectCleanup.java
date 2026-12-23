package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourceCleanupAbsenceProof;
import org.pangrova.connector.api.metadata.SourceCleanupBatch;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;

/** Fenced bounded cleanup of SDK objects, retaining every uncertain invocation and referenced object. */
final class JdbcSourceObjectCleanup {
    private JdbcSourceObjectCleanup() {}

    static Optional<SourceCleanupBatch> reserve(Connection connection, SourcePublicationReservation reservation,
        boolean accepted) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT state FROM managed_source_prepare_invocations "
            + "WHERE fingerprint=? ORDER BY invocation_id FOR UPDATE")) {
            statement.setString(1, reservation.fingerprint());
            try (var result = statement.executeQuery()) {
                while (result.next()) {
                    if (!result.getString(1).equals("DRAINED")) return Optional.empty();
                }
            }
        }
        // An aborted partial/unknown inventory cannot prove ownership of every object; retain it.
        try (var statement = connection
            .prepareStatement("SELECT object_count,registered_count,exact_revision_scope_sha256,exact_receipt_protocol,"
            + "exact_objects_sha256,state FROM managed_source_publications WHERE fingerprint=?")) {
            statement.setString(1, reservation.fingerprint());
            try (var result = statement.executeQuery()) {
                if (!result.next() || result.getObject("object_count") == null
                    || result.getLong(1) != result.getLong(2)
                    || !(accepted ? "ACCEPTED" : "ABORTED").equals(result.getString("state"))) {
                    return Optional.empty();
                }
                var authority = JdbcSourceRevisionReceipts.Authority.persisted(
                        result.getString("exact_revision_scope_sha256"), result.getInt("exact_receipt_protocol"));
                if (authority.protocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3) {
                    if (result.getBytes("exact_objects_sha256") == null) return Optional.empty();
                    return JdbcSourceRevisionCleanup.reserve(connection,
                            reservation.withRevisionAuthority(authority.scope(), authority.protocol()));
                }
                // Historical version-only or V2 evidence has no complete original typed byte receipt.
                // Keep it available for reads and operator inventory; never issue or replay provider deletion.
                return Optional.empty();
            }
        }
    }

    static void complete(Connection connection, SourcePublicationReservation reservation,
        SourceCleanupBatch expected) throws SQLException {
        complete(connection, reservation, expected, Optional.empty());
    }

    static void complete(Connection connection, SourcePublicationReservation reservation,
            SourceCleanupBatch expected, Optional<SourceCleanupAbsenceProof> proof) throws SQLException {
        var authority = JdbcSourceRevisionReceipts.requireAuthority(connection, reservation.fingerprint());
        if (authority.protocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3) {
            JdbcSourceRevisionCleanup.complete(connection,
                    reservation.withRevisionAuthority(authority.scope(), authority.protocol()), expected, proof);
            return;
        }
        throw new IllegalStateException("Historical source cleanup requires its original typed provider evidence");
    }

    static void markDeleted(Connection connection, SourcePublicationReservation reservation,
            SourceCleanupBatch expected) throws SQLException {
        try (var statement = connection
            .prepareStatement("UPDATE managed_source_objects SET deleted_at=COALESCE(deleted_at,clock_timestamp()) "
            + "WHERE fingerprint=? AND cleanup_id=?")) {
            statement.setString(1, reservation.fingerprint());
            statement.setString(2, expected.cleanupId());
            if (statement.executeUpdate() != expected.objects().size()) {
                throw new IllegalStateException("Object deletion receipt lost its membership");
            }
        }
        try (var statement = connection.prepareStatement("UPDATE managed_source_cleanup_batches "
            + "SET state='DELETED',deleted_at=COALESCE(deleted_at,clock_timestamp()) WHERE cleanup_id=? "
            + "AND fingerprint=?")) {
            statement.setString(1, expected.cleanupId());
            statement.setString(2, reservation.fingerprint());
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Object deletion receipt lost its reserved batch");
            }
        }
    }

}
