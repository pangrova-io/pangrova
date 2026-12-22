package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.persistence.catalog.postgresql.enums.RetainedSourceSnapshotOperation;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.protocol.catalog.LanceOriginalInputCohort.RetainedMedia;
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
        var retained = LanceOriginalInputCohort.retainedFile(
                intent.writeOutputBinding(), intent.queryId(), intent.tenantId());
        for (var winner : elected.issuances()) {
            var issuance = JdbcOriginalWorkerIssuance.requireNativeInputEvent(c, winner);
            if (retained.isPresent()) {
                var file = retained.orElseThrow();
                var scope = DeferredAuthorizationScopeCodec.decode(intent.authorizationReceipt().authorizationScope());
                var reads = scope.permissions().stream().filter(p -> p.privilege() == Privilege.SELECT).toList();
                if (reservation.base().version() <= 0 || elected.issuances().size() != 1
                        || intent.authorizationReceipt().declaration().table().equals(file.source())
                        || reads.size() != 1 || !reads.get(0).table().equals(file.source())
                        || reads.get(0).readMode() != AuthorizedReadMode.RAW_READ
                        || !reads.get(0).columns().equals(java.util.Set.of(file.column()))) {
                    throw new SecurityException("Retained FILE differs from its original deferred SELECT");
                }
                JdbcRetainedStageFile.requireIssued(c, file, issuance);
            }
        }
        retainedMedia(c, intent, reservation, RetainedSourceSnapshotOperation.VALIDATE);
        return elected.request();
    }

    // The normal preparation transaction already enforces current deferred
    // authorization. Independently require the actual same-table RAW_READ
    // observation and original pin, rather than borrowing write permission.
    private static void requireSource(WriteCommitEntry intent, SourcePublicationReservation reservation,
            RetainedMedia media) {
        var scope = DeferredAuthorizationScopeCodec.decode(intent.authorizationReceipt().authorizationScope());
        var table = intent.authorizationReceipt().declaration().table();
        if (!intent.queryId().equals(media.executionId()) || !intent.tenantId().equals(media.source().tenant())
                || !SourceRetentionIdentity.from(media.source()).equals(
                        SourceRetentionIdentity.from(reservation.baseSnapshot().orElseThrow()))
                || !reservation.base().tableId().equals(media.source().tableId())
                || scope.permissions().stream().noneMatch(permission -> permission.table().equals(table)
                        && permission.readMode() == AuthorizedReadMode.RAW_READ
                        && permission.privilege() == Privilege.SELECT
                        && permission.columns().equals(java.util.Set.of(media.column())))) {
            throw new SecurityException("Original retained media differs from its deferred read and write source");
        }
    }

    /** The original abort barrier is already durable in this transaction. The selected media
     * source read completed before V156 allocation; absence of a V269 stage proves no later
     * private media producer (or candidate observer) was dispatched. An issued stage must
     * independently prove both the original producer retirement and the exact joined candidate reader. */
    static void releaseAfterUnissuedAbort(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation) throws SQLException {
        if (reservation.base().version() == 0) return;
        var retained = LanceOriginalInputCohort.retainedMedia(intent.writeOutputBinding());
        if (retained.isPresent() && (JdbcLanceBlobStages.reopen(c, reservation).isEmpty()
                || JdbcLanceBlobStages.originalReadersJoined(c, reservation))) {
            var media = retained.orElseThrow();
            requireSource(intent, reservation, media);
            JdbcRetainedSourceSnapshotAuthority.apply(c, new SourceSnapshot(reservation.base(),
                    reservation.baseSnapshot().orElseThrow()), media.owner(), RetainedSourceSnapshotOperation.RELEASE);
        }
    }

    static void retainedMedia(Connection c, WriteCommitEntry intent, SourcePublicationReservation reservation,
            RetainedSourceSnapshotOperation operation) throws SQLException {
        if (operation != RetainedSourceSnapshotOperation.VALIDATE
                && operation != RetainedSourceSnapshotOperation.RELEASE) {
            throw new IllegalArgumentException("Original input can only reopen or release its retained source");
        }
        var retained = LanceOriginalInputCohort.retainedMedia(intent.writeOutputBinding());
        if (retained.isPresent()) {
            var media = retained.orElseThrow();
            requireSource(intent, reservation, media);
            if (operation == RetainedSourceSnapshotOperation.RELEASE
                    && !JdbcLanceBlobStages.originalReadersJoined(c, reservation)) {
                return; // Historical or unconfirmed independent reader remains held.
            }
            JdbcRetainedSourceSnapshotAuthority.apply(c, new SourceSnapshot(reservation.base(),
                    reservation.baseSnapshot().orElseThrow()), media.owner(), operation);
        }
    }
}
