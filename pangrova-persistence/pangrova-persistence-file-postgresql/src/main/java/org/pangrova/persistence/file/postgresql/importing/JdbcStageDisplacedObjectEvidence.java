package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.persistence.file.api.importing.StageImportStore.DisplacedVersion;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Optional;
import java.util.UUID;

/** Reopens an original verified Stage candidate displaced by its immutable content winner. Evidence, not a permit. */
final class JdbcStageDisplacedObjectEvidence {
    private JdbcStageDisplacedObjectEvidence() {}

    static Optional<DisplacedVersion> find(Connection connection, String tenant, UUID importId, UUID candidate)
            throws SQLException {
        try (var statement = connection.prepareStatement("""
                SELECT witness.selected_publication_id, reserved.provider, reserved.scope_sha256,
                       reserved.object_key, ack.version_id, reserved.content_bytes, reserved.content_sha256
                FROM stage_import_exact_joined_selections witness
                JOIN stage_import_exact_publication_reservations reserved
                  ON reserved.publication_id=witness.candidate_publication_id
                JOIN stage_import_exact_publication_acks ack USING(publication_id)
                JOIN stage_import_copy_admissions original ON original.nonce_sha256=witness.nonce_sha256
                WHERE reserved.tenant_id=? AND reserved.import_id=? AND reserved.publication_id=?
                  AND reserved.transfer_kind='SINGLE' AND reserved.origin_nonce_sha256=original.nonce_sha256
                  AND witness.selected_publication_id<>reserved.publication_id
                  AND original.redeemed AND original.closed_kind='RESULT' AND original.closed_succeeded
                  AND original.closed_result_sha256=witness.closed_result_sha256
                  AND original.closed_result_sha256=encode(sha256(original.closed_result_bytes),'hex')
                  AND stage_exact_joined_selection_matches(witness.nonce_sha256, reserved.publication_id,
                                                           witness.selected_publication_id)
                  AND NOT EXISTS (
                      SELECT 1 FROM managed_file_exact_publication_selection retained
                      WHERE retained.publication_id=reserved.publication_id
                  )
                """)) {
            statement.setString(1, tenant);
            statement.setObject(2, importId);
            statement.setObject(3, candidate);
            try (var row = statement.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var revision = ExactObjectRevision.restore(row.getString(2), row.getString(3), row.getString(4),
                        row.getString(5), row.getLong(6)).orElseThrow();
                return Optional.of(new DisplacedVersion(candidate, row.getObject(1, UUID.class),
                        revision, row.getString(7)));
            }
        }
    }
}
