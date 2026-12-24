package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.StageGrant;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;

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
        var candidate = observed.candidate();
        var base = reservation.base();
        // The existing managed catalog uses V2 with an intent-addressed
        // prepared manifest. The exact original SDK byte receipt is retained
        // separately, never reconstructed from the filename convention.
        var reference = new AcceptedSourceSnapshot(deployment, base.key().tenant(), base.tableId(),
                base.generation(), base.datasetUri(), candidate.version(), reservation.manifestRelativePath(),
                HexFormat.of().parseHex(receipts.manifest().sha256()), base.schemaSha256(),
                receipts.manifest().revision().sizeBytes(), "V2", reservation.fingerprint(),
                deployment.revision(), reservation.exactRevisionScopeSha256());
        var objects = candidate.members().stream().map(member -> new SourceObjectPage.ObjectReference(
                member.relativePath(), member.sizeBytes(), SourceObjectPurpose.SOURCE)).toList();
        // Only actual newly written members are registered. The original
        // accepted DATA/MEDIA membership is independently reopened and later
        // inherited by its existing receipt references, never re-registered.
        var parent = reservation.base().version() == 0
                ? java.util.Optional.<org.pangrova.protocol.catalog.LanceBlobAppendParent>empty()
                : JdbcLanceBlobParents.original(connection, reservation,
                        JdbcWriteCommitJournal.lockIntent(connection, reservation.executionId()).writeOutputBinding());
        byte[] objectDigest = SourceObjectPage.digest(objects);
        var prepared = new PreparedSourcePublication(reference, observed.rows(),
                objects.size(), objectDigest, parent.map(value -> value.snapshot().membershipId()).orElse(""));
        JdbcSourceObjectRegistrar.register(connection, deployment, reservation, prepared,
                new SourceObjectPage(0, "", objects, objectDigest, true));
        JdbcSourceExactClosures.adoptBlobClosure(connection, reservation, prepared, stage.invocation(),
                Sha256Digests.sha256().digest(retirement),
                observed.observationSha256(), receipts, parent);
        return prepared;
    }
    static PreparedSourcePublication prepareExtent(Connection connection, SourceCatalogDeployment deployment,
            SourcePublicationReservation reservation, StageGrant stage,
            org.pangrova.protocol.catalog.LanceBlobStageAuthority.ExtentInput input) throws SQLException {
        var observed = JdbcLanceBlobStages.extentPublication(connection, reservation, input);
        var inventory = observed.inventory();
        var manifest = java.util.stream.IntStream.range(0, inventory.getMembersCount())
                .filter(i -> inventory.getMembers(i).getRole()
                        == org.pangrova.protocol.v2.LanceBlobStageInventory.Member.Role.MANIFEST)
                .mapToObj(observed.receipts()::get).findFirst().orElseThrow();
        var base = reservation.base();
        var reference = new AcceptedSourceSnapshot(deployment, base.key().tenant(), base.tableId(),
                base.generation(), base.datasetUri(), inventory.getVersion(), reservation.manifestRelativePath(),
                HexFormat.of().parseHex(manifest.sha256()), base.schemaSha256(), manifest.revision().sizeBytes(),
                "V2", reservation.fingerprint(), deployment.revision(), reservation.exactRevisionScopeSha256());
        var objects = inventory.getMembersList().stream().map(member -> new SourceObjectPage.ObjectReference(
                member.getRelativePath(), member.getSizeBytes(), SourceObjectPurpose.SOURCE))
                .sorted(java.util.Comparator.comparing(SourceObjectPage.ObjectReference::relativePath)).toList();
        byte[] digest = SourceObjectPage.digest(objects);
        var prepared = new PreparedSourcePublication(reference, observed.observation().getRows(), objects.size(),
                digest,
                reservation.baseSnapshot().map(AcceptedSourceSnapshot::membershipId).orElse(""));
        JdbcSourceObjectRegistrar.register(connection, deployment, reservation, prepared,
                new SourceObjectPage(0, "", objects, digest, true));
        JdbcSourceExactClosures.adoptExtentBlobClosure(connection, reservation, prepared, stage.invocation(), observed);
        return prepared;
    }

}
