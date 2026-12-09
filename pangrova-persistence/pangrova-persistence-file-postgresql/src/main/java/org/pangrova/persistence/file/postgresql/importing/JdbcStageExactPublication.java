package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.file.api.importing.enums.StageTransferKind;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.persistence.file.api.importing.StageImportStore;

/** Exact physical publication bound to the original Stage owner by its existing transaction fence. */
final class JdbcStageExactPublication implements StageExactPublication.Authority, StageExactPublication.ActiveReceiver {
    @FunctionalInterface
    interface Work<T> {
        T run(Connection connection, StageImportStore.State state, String nonceHash) throws SQLException;
    }

    /** Each operation rechecks the same live, redeemed Stage admission before executing its SQL. */
    interface Transactions {
        <T> T run(Work<T> work);
        Optional<StageImportAccess.OriginalIssuance> originalIssuance(Connection connection,
                StageImportStore.State state) throws SQLException;
        void retain(JdbcStageOriginalReceipts.Custody custody, JdbcStageOriginalReceipts.Observation observation);
    }

    private final ObjectLocation destination;
    private final StageImportAccess.Request request;
    private final Transactions transactions;
    private volatile JdbcStageOriginalReceipts.Custody receiptCustody;

    JdbcStageExactPublication(ObjectLocation destination, StageImportAccess.Request request,
            Transactions transactions) {
        this.destination = Objects.requireNonNull(destination);
        this.request = Objects.requireNonNull(request);
        this.transactions = Objects.requireNonNull(transactions);
    }

    @Override
    public StageExactPublication.Reservation reserve(StageExactPublication.ReservationCandidate candidate) {
        var admitted = reserve(candidate, false);
        // Only the same host authority that committed original issuance may retain its late response.
        receiptCustody = admitted.custody().orElse(null);
        return admitted.value();
    }

    @Override
    public StageExactPublication.Reservation reserveActive(StageExactPublication.ReservationCandidate candidate) {
        return reserve(candidate, true).value();
    }

    private JdbcStageOriginalReceipts.Enrolled<StageExactPublication.Reservation> reserve(
            StageExactPublication.ReservationCandidate candidate, boolean requireIssued) {
        var reservation = candidate.requireRoute(destination);
        var receipt = reservation.content();
        return transactions.run((connection, state, nonceHash) -> {
            var manifest = requireScope(receipt, state);
            var issued = transactions.originalIssuance(connection, state);
            if (requireIssued && issued.isEmpty()) throw JdbcStageImportStore.denied();
            ensurePrepared(connection, state, receipt, nonceHash);
            JdbcStageExactPublicationRows.reserve(connection, manifest, nonceHash, reservation, issued.isPresent());
            Optional<JdbcStageOriginalReceipts.Custody> custody = issued.isPresent()
                    ? Optional.of(JdbcStageOriginalReceipts.capture(connection, reservation, nonceHash,
                            issued.orElseThrow())) : Optional.empty();
            return new JdbcStageOriginalReceipts.Enrolled<>(reservation, custody);
        });
    }

    @Override
    public void acknowledge(StageExactPublication.OriginalAcknowledgement acknowledgement) {
        transactions.run((connection, state, nonceHash) -> {
            requireOwner(connection, state, nonceHash, acknowledgement.reservation());
            JdbcStageExactPublicationRows.acknowledge(connection, acknowledgement);
            return null;
        });
    }

    @Override
    public void retainLate(StageExactPublication.OriginalAcknowledgement acknowledgement) {
        var custody = receiptCustody;
        if (custody != null) {
            transactions.retain(custody, JdbcStageOriginalReceipts.Observation.single(acknowledgement));
        }
    }

    @Override
    public StageExactPublication.Selection select(StageExactPublication.VerifiedReadback verification) {
        return transactions.run((connection, state, nonceHash) -> {
            requireOwner(connection, state, nonceHash, verification.acknowledged().reservation());
            return JdbcStageExactPublicationRows.select(connection, state.manifest(), verification);
        });
    }

    @Override
    public void acknowledgeActive(StageExactPublication.ReservationCandidate candidate, ExactObjectRevision revision) {
        var reservation = candidate.requireRoute(destination);
        transactions.run((connection, state, nonceHash) -> {
            requireActiveOwner(connection, state, nonceHash, reservation);
            JdbcStageExactPublicationRows.acknowledge(connection, reservation, revision);
            return null;
        });
    }

    @Override
    public StageExactPublication.Selection selectActive(StageExactPublication.ReservationCandidate candidate,
            ExactObjectRevision revision, String verifiedSha256) {
        var reservation = candidate.requireRoute(destination);
        return transactions.run((connection, state, nonceHash) -> {
            requireActiveOwner(connection, state, nonceHash, reservation);
            return JdbcStageExactPublicationRows.select(connection, state.manifest(), reservation, revision,
                    verifiedSha256);
        });
    }

    private void requireActiveOwner(Connection connection, StageImportStore.State state, String nonceHash,
            StageExactPublication.Reservation reservation) throws SQLException {
        requireOwner(connection, state, nonceHash, reservation);
        var issued = transactions.originalIssuance(connection, state).orElseThrow(JdbcStageImportStore::denied);
        JdbcStageOriginalReceipts.requireActive(connection, reservation, nonceHash, issued);
    }

    private void requireOwner(Connection connection, StageImportStore.State state, String nonceHash,
            StageExactPublication.Reservation reservation) throws SQLException {
        var manifest = requireScope(reservation.content(), state);
        if (reservation.transferKind() != StageTransferKind.SINGLE
                || !JdbcStageCopyEvidence.prepared(state, request.sourceSha256())
                    .filter(reservation.content()::equals).isPresent()
                || !destination.exactTarget(reservation.relativePath(), reservation.content().object().size())
                        .equals(reservation.target())) {
            throw JdbcStageImportStore.denied();
        }
        JdbcStageExactPublicationRows.requireReservation(connection, manifest, nonceHash, reservation);
    }

    private StageImportManifest requireScope(StageImportManifest.CopyReceipt content, StageImportStore.State state) {
        var manifest = requirePreparedScope(destination, request, content, state);
        if (content.object().size() > StageExactPublication.MAX_SINGLE_OBJECT_BYTES) {
            throw JdbcStageImportStore.denied();
        }
        return manifest;
    }

    static StageImportManifest requirePreparedScope(ObjectLocation destination, StageImportAccess.Request request,
            StageImportManifest.CopyReceipt content, StageImportStore.State state) {
        var manifest = state.manifest();
        manifest.requireReceipt(content);
        if (request.attempt().cleanupOnly() || state.writeBinding().isPresent()
                || !request.sourceSha256().equals(content.sourceSha256())
                || !destination.revisionScopeSha256().equals(content.backendSha256())) {
            throw JdbcStageImportStore.denied();
        }
        return manifest;
    }

    static void ensurePrepared(Connection connection, StageImportStore.State state,
            StageImportManifest.CopyReceipt content, String nonceHash) throws SQLException {
        var existing = JdbcStageCopyEvidence.prepared(state, content.sourceSha256());
        if (existing.isEmpty()) {
            JdbcStageCopyEvidence.insertPrepared(connection, state.manifest(), content, nonceHash, true);
        } else if (!existing.orElseThrow().equals(content) || !JdbcStageExactPublicationRows.exactCohort(
                connection, state.manifest().importId(), content.sourceSha256())) {
            throw JdbcStageImportStore.denied();
        }
    }
}
