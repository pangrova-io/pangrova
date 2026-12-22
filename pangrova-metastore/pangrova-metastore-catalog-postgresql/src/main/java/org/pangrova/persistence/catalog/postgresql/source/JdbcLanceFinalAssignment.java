package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionFinalAssignment;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;

/** No new execution identity: retains only the first original final role assignment. */
final class JdbcLanceFinalAssignment {
    private JdbcLanceFinalAssignment() {}

    static Optional<LanceCompactionFinalAssignment> access(Connection connection, UUID run,
            SourcePublicationReservation reservation, Optional<LanceCompactionFinalAssignment> proposal)
            throws SQLException {
        var existing = read(connection, run, reservation);
        if (existing.isPresent()) {
            if (proposal.filter(value -> !value.equals(existing.orElseThrow())).isPresent()) {
                throw new IllegalArgumentException("Cannot replace the original Lance final role assignment");
            }
            return existing;
        }
        if (proposal.isEmpty()) return Optional.empty();
        requireUnissued(connection, reservation);
        var assignment = proposal.orElseThrow();
        final String content;
        try {
            content = new String(CompactionStageFrames.write(assignment, LanceCompactionFinalCommand.MAX_BYTES),
                    StandardCharsets.UTF_8);
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Invalid original Lance final role assignment", invalid);
        }
        try (var statement = connection.prepareStatement("""
                UPDATE table_control_maintenance_run r SET details=jsonb_set(r.details,'{_worker_result}',
                    COALESCE(r.details->'_worker_result','{}'::jsonb)||jsonb_build_object(
                        'lance_fingerprint',CAST(? AS text), 'lance_roles',CAST(? AS jsonb)))
                WHERE r.run_id=? AND r.state='RUNNING'
                  AND r.details->'_worker_result'->'lance_roles' IS NULL
                """)) {
            statement.setString(1, reservation.fingerprint());
            statement.setString(2, content);
            statement.setObject(3, run);
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("Original Lance publication lost its unchanged role assignment");
            }
        }
        return Optional.of(assignment);
    }

    static Optional<LanceCompactionFinalAssignment> read(Connection connection, UUID run,
            SourcePublicationReservation reservation) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT details->'_worker_result'->>'lance_fingerprint', details->'_worker_result'->>'lance_roles'
                FROM table_control_maintenance_run WHERE run_id=? AND state='RUNNING'
                """)) {
            query.setObject(1, run);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original Lance maintenance run is not active");
                String fingerprint = row.getString(1);
                String encoded = row.getString(2);
                if (fingerprint == null && encoded == null) return Optional.empty();
                if (!reservation.fingerprint().equals(fingerprint) || encoded == null) {
                    throw new IllegalStateException("Lance roles do not belong to the original publication");
                }
                try {
                    byte[] bytes = encoded.getBytes(StandardCharsets.UTF_8);
                    return Optional.of(CompactionStageFrames.read(new ByteArrayInputStream(bytes),
                            LanceCompactionFinalCommand.MAX_BYTES, LanceCompactionFinalAssignment.class));
                } catch (IOException | IllegalArgumentException invalid) {
                    throw new IllegalStateException("Invalid durable original Lance role assignment", invalid);
                }
            }
        }
    }

    private static void requireUnissued(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM managed_source_prepare_invocations
                WHERE fingerprint=? AND (after_path=? OR after_path=?) LIMIT 1
                """)) {
            query.setString(1, reservation.fingerprint());
            query.setString(2, LanceCompactionFinalCommand.afterPath(LanceFinalizationRole.PRODUCER));
            query.setString(3, LanceCompactionFinalCommand.afterPath(LanceFinalizationRole.OBSERVER));
            try (var row = query.executeQuery()) {
                if (row.next()) {
                    throw new IllegalStateException("Cannot infer a new Lance role assignment for an issued finalizer");
                }
            }
        }
    }
}
