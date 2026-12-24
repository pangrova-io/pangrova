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
import org.pangrova.protocol.catalog.LanceBlobStageAuthority;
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
        return verifyElected(c, intent, reservation, elected);
    }

    /** Same original physical issuance and independent FILE source hold for both destination profiles. */
    private static InputRequest verifyElected(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceOriginalInputCohort.ElectedInputs elected)
            throws SQLException {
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

    /** First conversion extends the same independently elected bounded legacy cohort, never a different write owner. */
    static LanceBlobStageAuthority.ExtentInput reopenExtent(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) throws SQLException {
        boolean media = LanceOriginalInputCohort.retainedMedia(intent.writeOutputBinding()).isPresent();
        boolean file = LanceOriginalInputCohort.retainedFile(intent.writeOutputBinding(),
                intent.queryId(), intent.tenantId()).isPresent();
        if (reservation.base().version() == 0) {
            if (file || media) {
                throw new IllegalArgumentException("Extent CREATE cannot borrow a retained input");
            }
            return reopenExtentCreation(c, intent, reservation, grant);
        }
        if (JdbcLanceBlobExtentParents.originalIsExtent(c, reservation)) {
            return reopenExtentSuccessor(c, intent, reservation, grant);
        }
        if (file || media) {
            throw new IllegalArgumentException("Legacy retained input APPEND cannot silently convert its parent");
        }
        var original = reopen(c, intent, reservation, grant);
        var origins = JdbcLanceBlobExtentParents.originalLegacyOrigins(c, reservation);
        return LanceOriginalInputCohort.extentConversion(original, origins.closure(), origins.prior(),
                origins.members());
    }

    private static LanceBlobStageAuthority.ExtentInput reopenExtentCreation(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) throws SQLException {
        var genesis = LanceOriginalInputCohort.genesisRequest(intent.writeOutputBinding(), reservation);
        return genesis.complete(reopen(c, intent, reservation, grant));
    }

    private static LanceBlobStageAuthority.ExtentInput reopenExtentSuccessor(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceBlobStageEvidence.Expected grant) throws SQLException {
        var catalog = LanceOriginalInputCohort.successorCatalog(intent.writeOutputBinding());
        var parent = JdbcLanceBlobExtentParents.originalSuccessor(c, reservation, catalog);
        var elected = LanceOriginalInputCohort.reopenExtentSuccessor(intent.tenantId(), intent.queryId(),
                intent.catalogName() + "." + intent.tableName(), intent.writeOutputBinding(),
                intent.fragments(), reservation, grant, parent);
        var verified = verifyElected(c, intent, reservation, elected);
        var retainedMedia = verified.extentMediaReceipts();
        if (retainedMedia.isPresent()) {
            var reference = reservation.baseSnapshot().orElseThrow();
            var plan = retainedMedia.orElseThrow();
            var actual = JdbcLanceBlobExtentSelectedMembers.selected(c, reference, plan.proofs());
            plan.requireActual(reference, actual);
        }
        return new LanceBlobStageAuthority.ExtentInput(verified, parent.prior());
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
