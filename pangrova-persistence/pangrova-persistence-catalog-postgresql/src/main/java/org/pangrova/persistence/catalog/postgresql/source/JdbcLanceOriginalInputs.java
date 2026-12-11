package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort.InputRequest;

import java.sql.Connection;
import java.sql.SQLException;

/** Independently joins the canonical elected input cohort to its original durable Worker issuances. */
final class JdbcLanceOriginalInputs {
    private JdbcLanceOriginalInputs() {}

    static InputRequest reopen(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) throws SQLException {
        var elected = LanceOriginalInputCohort.reopen(intent.tenantId(), intent.queryId(),
                intent.catalogName() + "." + intent.tableName(), intent.writeOutputBinding(),
                intent.fragments(), reservation, grant,
                JdbcLanceBlobParents.original(c, reservation, intent.writeOutputBinding()));
        for (var winner : elected.issuances()) {
            JdbcOriginalWorkerIssuance.requireNativeInputEvent(c, winner);
        }
        return elected.request();
    }
}
