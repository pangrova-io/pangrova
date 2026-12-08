package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.StageGrant;
import org.pangrova.protocol.checksum.ProtocolChecksums;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.HexFormat;

/** Project the original retired and independently observed Blob candidate into the sole source ledger. */
final class JdbcLanceBlobPublication {
    private JdbcLanceBlobPublication() {}

    static PreparedSourcePublication prepare(Connection connection, SourceCatalogDeployment deployment,
            SourcePublicationReservation reservation, StageGrant stage) throws SQLException {
        var observed = JdbcLanceBlobStages.candidate(connection, reservation).orElseThrow(() ->
                new IllegalStateException("Blob publication requires the original independent candidate observation"));
        var receipts = JdbcLanceBlobStages.verified(connection, reservation);
        var retirement = JdbcLanceBlobStages.retirement(connection, reservation).orElseThrow();
        var inventory = observed.candidate().inventory();
        var base = reservation.base();
        // The existing managed catalog uses V2 with an intent-addressed
        // prepared manifest. The exact original SDK byte receipt is retained
        // separately, never reconstructed from the filename convention.
        var reference = new AcceptedSourceSnapshot(deployment, base.key().tenant(), base.tableId(),
                base.generation(), base.datasetUri(), inventory.getVersion(), reservation.manifestRelativePath(),
                HexFormat.of().parseHex(receipts.manifest().sha256()), base.schemaSha256(),
                receipts.manifest().revision().sizeBytes(), "V2", reservation.fingerprint(),
                deployment.revision(), reservation.exactRevisionScopeSha256());
        var objects = inventory.getMembersList().stream().map(member -> new SourceObjectPage.ObjectReference(
                member.getRelativePath(), member.getSizeBytes(), SourceObjectPurpose.SOURCE)).toList();
        // Maximum original stage has 258 members, which fits the existing
        // source object's 512-member page. No new or inherited object is inferred.
        byte[] objectDigest = SourceObjectPage.digest(objects);
        var prepared = new PreparedSourcePublication(reference, observed.observation().getRows(),
                objects.size(), objectDigest, "");
        JdbcSourceObjectRegistrar.register(connection, deployment, reservation, prepared,
                new SourceObjectPage(0, "", objects, objectDigest, true));
        JdbcSourceExactClosures.adoptBlobClosure(connection, reservation, prepared, stage.invocation(),
                ProtocolChecksums.sha256(retirement).getDigest().toByteArray(),
                ProtocolChecksums.sha256(observed.observation().toByteArray()).getDigest().toByteArray(), receipts);
        return prepared;
    }
}
