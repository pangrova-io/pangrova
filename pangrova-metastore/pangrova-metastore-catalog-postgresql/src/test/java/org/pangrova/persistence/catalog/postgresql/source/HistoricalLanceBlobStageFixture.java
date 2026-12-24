package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.StageGrant;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence.Expected;

import java.sql.Connection;
import java.sql.SQLException;

/** Fixture for a durably issued V1 stage from the pre-extent-only release; never a current production entry. */
final class HistoricalLanceBlobStageFixture {
    private HistoricalLanceBlobStageFixture() {}

    static StageGrant seed(Connection c, SourceCatalogDeployment deployment,
            SourcePublicationReservation reservation, ExecutionAnchor owner, Expected expected,
            String endpoint, byte[] requestDigest) throws SQLException {
        if (JdbcLanceBlobStages.reopenLegacyStage(c, reservation).isPresent()) {
            throw new IllegalStateException("Historical fixture already has the original stage");
        }
        if (reservation.base().version() > 0) {
            var intent = JdbcWriteCommitJournal.lockIntent(c, reservation.executionId());
            JdbcLanceBlobParents.original(c, reservation, intent.writeOutputBinding());
        }
        JdbcSourceExactClosures.enroll(c, deployment, reservation);
        var invocation = JdbcSourcePreparationInvocations.issue(c, reservation, owner, 0, "",
                endpoint, requestDigest);
        try (var insert = c.prepareStatement("""
                INSERT INTO managed_lance_blob_stages(fingerprint,invocation_id,transaction_uuid,timestamp_nanos,
                    stage_bytes,metadata_bytes) VALUES(?,?,?,?,?,?)
                """)) {
            insert.setString(1, reservation.fingerprint());
            insert.setString(2, invocation.invocationId());
            insert.setObject(3, expected.transaction());
            insert.setLong(4, expected.timestampNanos());
            insert.setLong(5, expected.stageBytes());
            insert.setLong(6, expected.metadataBytes());
            if (insert.executeUpdate() != 1) {
                throw new IllegalStateException("Historical fixture stage was not durably issued");
            }
        }
        return new StageGrant(invocation, expected, true);
    }
}
