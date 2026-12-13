package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.catalog.LanceCompactionObservationProof;
import org.pangrova.protocol.v2.TaskReport;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Base64;
import java.util.Optional;
import java.util.UUID;

/** A bounded original observation, retained under the existing maintenance run without marking V51 joined. */
final class JdbcLanceObserverWitness {
    private JdbcLanceObserverWitness() {}

    record Retained(LanceCompactionObservationProof proof, TaskReport release) {}

    private static final int MAX_RELEASE_BYTES = 2048;

    static void retain(Connection connection, UUID run, SourcePrepareInvocation issued,
            LanceCompactionObservationProof proof, TaskReport released) throws SQLException {
        byte[] bytes;
        try {
            var output = new ByteArrayOutputStream();
            proof.encode().writeTo(output);
            bytes = output.toByteArray();
        } catch (IOException failed) {
            throw new IllegalArgumentException("Invalid original Lance observer witness", failed);
        }
        String encoded = new String(bytes, StandardCharsets.UTF_8);
        byte[] release = released.toByteArray();
        if (release.length == 0 || release.length > MAX_RELEASE_BYTES) {
            throw new IllegalArgumentException("Invalid bounded original Lance observer release");
        }
        String releaseBase64 = Base64.getEncoder().encodeToString(release);
        try (var write = connection.prepareStatement("""
                WITH original AS (SELECT jsonb_build_object(
                    'observer_invocation',CAST(? AS text), 'observer_proof',CAST(? AS jsonb),
                    'observer_release',CAST(? AS text)) AS witness)
                UPDATE table_control_maintenance_run r
                SET details=jsonb_set(r.details,'{_worker_result,observer}',original.witness)
                FROM original WHERE r.run_id=? AND r.state='RUNNING'
                  AND jsonb_typeof(r.details->'_worker_result')='object'
                  AND (r.details->'_worker_result'->'observer' IS NULL
                       OR r.details->'_worker_result'->'observer'=original.witness)
                """)) {
            write.setString(1, issued.invocationId());
            write.setString(2, encoded);
            write.setString(3, releaseBase64);
            write.setObject(4, run);
            if (write.executeUpdate() != 1) {
                throw new IllegalStateException("Lance observer witness differs from the original active invocation");
            }
        }
    }

    static Optional<Retained> reopen(
            Connection connection, UUID run, SourcePrepareInvocation issued) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT details->'_worker_result'->'observer'->>'observer_invocation',
                       details->'_worker_result'->'observer'->>'observer_proof',
                       details->'_worker_result'->'observer'->>'observer_release'
                FROM table_control_maintenance_run WHERE run_id=? AND state='RUNNING'
                """)) {
            query.setObject(1, run);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Original Lance maintenance run is not active");
                String invocation = row.getString(1);
                String encoded = row.getString(2);
                String release = row.getString(3);
                if (invocation == null && encoded == null && release == null) return Optional.empty();
                if (!issued.invocationId().equals(invocation) || encoded == null || release == null
                        || release.length() > ((MAX_RELEASE_BYTES + 2) / 3) * 4) {
                    throw new IllegalStateException("Lance observer witness belongs to another original invocation");
                }
                try {
                    var proof = LanceCompactionObservationProof.decode(
                            new ByteArrayInputStream(encoded.getBytes(StandardCharsets.UTF_8)));
                    var physical = Base64.getDecoder().decode(release);
                    if (physical.length == 0 || physical.length > MAX_RELEASE_BYTES) {
                        throw new IllegalArgumentException("Invalid durable Lance observer release length");
                    }
                    return Optional.of(new Retained(proof, TaskReport.parseFrom(physical)));
                } catch (IOException | IllegalArgumentException failed) {
                    throw new IllegalStateException("Invalid durable original Lance observer witness", failed);
                }
            }
        }
    }
}
