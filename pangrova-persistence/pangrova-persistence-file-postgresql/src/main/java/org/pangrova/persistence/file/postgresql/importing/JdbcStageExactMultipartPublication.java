package org.pangrova.persistence.file.postgresql.importing;

import org.pangrova.file.api.importing.enums.StageTransferKind;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.file.api.importing.StageExactMultipartPublication;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ReservedMultipartUpload;
import org.pangrova.filesystem.api.object.UploadedPart;
import org.pangrova.persistence.file.api.importing.StageImportStore;

/** Private original multipart custody, using the existing Stage prepared root and execution transaction fence. */
final class JdbcStageExactMultipartPublication implements StageExactMultipartPublication.Authority,
        StageExactMultipartPublication.ActiveReceiver {
    private final ObjectLocation destination;
    private final StageImportAccess.Request request;
    private final JdbcStageExactPublication.Transactions transactions;
    private final boolean activeTransport;
    private volatile JdbcStageOriginalReceipts.Custody receiptCustody;

    JdbcStageExactMultipartPublication(ObjectLocation destination, StageImportAccess.Request request,
            JdbcStageExactPublication.Transactions transactions, boolean activeTransport) {
        this.destination = Objects.requireNonNull(destination);
        this.request = Objects.requireNonNull(request);
        this.transactions = Objects.requireNonNull(transactions);
        this.activeTransport = activeTransport;
    }

    private record Proposed(StageExactMultipartPublication.State state, String predecessorNonce) {}

    @Override
    public StageExactMultipartPublication.OpenProposal proposeOpen(StageImportManifest.CopyReceipt content,
            UUID freshId) {
        return transactions.run((connection, state, nonce) -> {
            var manifest = requireScope(content, state);
            if (activeTransport) requireIssued(connection, state);
            JdbcStageExactMultipartRows.requireUnusedCustodian(connection, nonce);
            return new StageExactMultipartPublication.OpenProposal(
                    propose(connection, manifest, content, freshId).state());
        });
    }

    @Override
    public StageExactMultipartPublication.State admitOpen(StageExactMultipartPublication.OpenProposal proposal) {
        var prospective = proposal.state();
        var content = prospective.reservation().content();
        var admitted = transactions.run((connection, state, nonce) -> {
            var manifest = requireScope(content, state);
            JdbcStageExactMultipartRows.requireUnusedCustodian(connection, nonce);
            var issued = transactions.originalIssuance(connection, state);
            if (activeTransport && issued.isEmpty()) throw JdbcStageImportStore.denied();
            var actual = propose(connection, manifest, content, prospective.reservation().publicationId());
            if (!actual.state().equals(prospective)) throw JdbcStageImportStore.denied();
            var reservation = prospective.reservation();
            JdbcStageExactPublication.ensurePrepared(connection, state, content, nonce);
            boolean enrolled;
            if (actual.predecessorNonce() == null) {
                enrolled = issued.isPresent();
                JdbcStageExactMultipartRows.reserve(connection, manifest, nonce, reservation,
                        prospective.plan(), enrolled);
            } else {
                // Prior original cohort remains immutable; no retroactive enrollment.
                enrolled = issued.isPresent() && JdbcStageOriginalReceipts.enrolled(
                        connection, reservation.publicationId());
                if (activeTransport && !enrolled) throw JdbcStageImportStore.denied();
            }
            JdbcStageExactMultipartRows.custody(connection, reservation, nonce, actual.predecessorNonce());
            return new JdbcStageOriginalReceipts.Enrolled<>(prospective,
                    capture(connection, reservation, nonce, enrolled ? issued : Optional.empty()));
        });
        if (!activeTransport) receiptCustody = admitted.custody().orElse(null);
        return admitted.value();
    }

    private Proposed propose(Connection connection, StageImportManifest manifest,
            StageImportManifest.CopyReceipt content, UUID freshId) throws SQLException {
        var recovered = JdbcStageExactMultipartRows.resumable(connection, manifest, content, destination);
        if (recovered.isPresent()) {
            var previous = recovered.orElseThrow();
            if (activeTransport && !JdbcStageOriginalReceipts.enrolled(
                    connection, previous.state().reservation().publicationId())) {
                throw JdbcStageImportStore.denied();
            }
            return new Proposed(previous.state(), previous.predecessorNonce());
        }
        var plan = StageExactMultipartPublication.Plan.of(content.object().size());
        String path = StageExactPublication.publicationPath(freshId, content);
        var reservation = new StageExactPublication.Reservation(freshId, content, path,
                destination.exactTarget(path, plan.sizeBytes()), StageTransferKind.MULTIPART);
        return new Proposed(new StageExactMultipartPublication.State(reservation, plan, Optional.empty(), 0,
                Optional.empty()), null);
    }

    private StageImportAccess.OriginalIssuance requireIssued(Connection connection, StageImportStore.State state)
            throws SQLException {
        return transactions.originalIssuance(connection, state).orElseThrow(JdbcStageImportStore::denied);
    }

    private void requireActiveTransport() {
        if (!activeTransport) throw JdbcStageImportStore.denied();
    }

    private static Optional<JdbcStageOriginalReceipts.Custody> capture(Connection connection,
            StageExactPublication.Reservation reservation, String nonce,
            Optional<StageImportAccess.OriginalIssuance> issued) throws SQLException {
        return issued.isPresent() ? Optional.of(JdbcStageOriginalReceipts.capture(
                connection, reservation, nonce, issued.orElseThrow())) : Optional.empty();
    }

    @Override
    public void acknowledgeUpload(StageExactMultipartPublication.OriginalUpload original) {
        acknowledgeUpload(original.reservation(), original.upload());
    }

    @Override
    public void acknowledgeUploadActive(StageExactPublication.Reservation reservation, ReservedMultipartUpload upload) {
        requireActiveTransport();
        acknowledgeUpload(reservation, upload);
    }

    private void acknowledgeUpload(StageExactPublication.Reservation reservation, ReservedMultipartUpload upload) {
        transactions.run((connection, state, nonce) -> {
            requireOwner(connection, state, nonce, reservation);
            JdbcStageExactMultipartRows.acknowledgeUpload(connection, nonce, reservation, upload);
            return null;
        });
    }

    @Override
    public void issuePart(StageExactPublication.Reservation reservation, StageExactMultipartPublication.Part part) {
        transactions.run((connection, state, nonce) -> {
            requireOwner(connection, state, nonce, reservation);
            JdbcStageExactMultipartRows.issuePart(connection, nonce, reservation, part);
            return null;
        });
    }

    @Override
    public void acknowledgePart(StageExactMultipartPublication.OriginalPart original) {
        acknowledgePart(original.reservation(), original.upload(), original.part(), original.receipt());
    }

    @Override
    public void acknowledgePartActive(StageExactPublication.Reservation reservation, ReservedMultipartUpload upload,
            StageExactMultipartPublication.Part part, UploadedPart receipt) {
        requireActiveTransport();
        acknowledgePart(reservation, upload, part, receipt);
    }

    private void acknowledgePart(StageExactPublication.Reservation reservation, ReservedMultipartUpload upload,
            StageExactMultipartPublication.Part part, UploadedPart receipt) {
        transactions.run((connection, state, nonce) -> {
            requireOwner(connection, state, nonce, reservation);
            JdbcStageExactMultipartRows.acknowledgePart(connection, nonce, reservation, upload, part, receipt);
            return null;
        });
    }

    @Override
    public void freezeCompletion(StageExactPublication.Reservation reservation) {
        transactions.run((connection, state, nonce) -> {
            requireOwner(connection, state, nonce, reservation);
            JdbcStageExactMultipartRows.freezeCompletion(connection, nonce, reservation);
            return null;
        });
    }

    @Override
    public StageExactMultipartPublication.PartPage completionParts(StageExactPublication.Reservation reservation,
            int afterPart, int maxItems) {
        return transactions.run((connection, state, nonce) -> {
            requireOwner(connection, state, nonce, reservation);
            return JdbcStageExactMultipartRows.completionParts(connection, nonce, reservation, afterPart, maxItems);
        });
    }

    @Override
    public void acknowledgeCompletion(StageExactMultipartPublication.OriginalCompletion original) {
        acknowledgeCompletion(original.acknowledgement().reservation(), original.upload(),
                original.acknowledgement().revision());
    }

    @Override
    public void acknowledgeCompletionActive(StageExactPublication.Reservation reservation,
            ReservedMultipartUpload upload, ExactObjectRevision revision) {
        requireActiveTransport();
        acknowledgeCompletion(reservation, upload, revision);
    }

    private void acknowledgeCompletion(StageExactPublication.Reservation reservation, ReservedMultipartUpload upload,
            ExactObjectRevision revision) {
        transactions.run((connection, state, nonce) -> {
            requireOwner(connection, state, nonce, reservation);
            JdbcStageExactMultipartRows.requireUpload(connection, reservation, upload);
            JdbcStageExactPublicationRows.acknowledge(connection, reservation, revision);
            return null;
        });
    }

    @Override
    public void retainLateUpload(StageExactMultipartPublication.OriginalUpload original) {
        retain(JdbcStageOriginalReceipts.Observation.upload(original));
    }

    @Override
    public void retainLatePart(StageExactMultipartPublication.OriginalPart original) {
        retain(JdbcStageOriginalReceipts.Observation.part(original));
    }

    @Override
    public void retainLateCompletion(StageExactMultipartPublication.OriginalCompletion original) {
        retain(JdbcStageOriginalReceipts.Observation.complete(original));
    }

    private void retain(JdbcStageOriginalReceipts.Observation observation) {
        var custody = receiptCustody;
        if (custody != null) transactions.retain(custody, observation);
    }

    @Override
    public StageExactPublication.Selection select(StageExactPublication.VerifiedReadback verification) {
        return transactions.run((connection, state, nonce) -> {
            requireOwner(connection, state, nonce, verification.acknowledged().reservation());
            return JdbcStageExactPublicationRows.select(connection, state.manifest(), verification);
        });
    }

    @Override
    public StageExactPublication.Selection selectActive(StageExactPublication.Reservation reservation,
            ExactObjectRevision revision, String verifiedSha256) {
        requireActiveTransport();
        return transactions.run((connection, state, nonce) -> {
            requireOwner(connection, state, nonce, reservation);
            return JdbcStageExactPublicationRows.select(connection, state.manifest(), reservation, revision,
                    verifiedSha256);
        });
    }

    private void requireOwner(Connection connection, StageImportStore.State state, String nonce,
            StageExactPublication.Reservation reservation) throws SQLException {
        var manifest = requireScope(reservation.content(), state);
        if (reservation.transferKind() != StageTransferKind.MULTIPART
                || !reservation.relativePath().equals(StageExactPublication.publicationPath(
                        reservation.publicationId(), reservation.content()))
                || !JdbcStageCopyEvidence.prepared(state, request.sourceSha256())
                    .filter(reservation.content()::equals).isPresent()
                || !destination.exactTarget(reservation.relativePath(), reservation.content().object().size())
                    .equals(reservation.target())) {
            throw JdbcStageImportStore.denied();
        }
        JdbcStageExactMultipartRows.requireReservation(connection, manifest, nonce, reservation);
        if (activeTransport) {
            JdbcStageOriginalReceipts.requireActive(connection, reservation, nonce, requireIssued(connection, state));
        }
    }

    private StageImportManifest requireScope(StageImportManifest.CopyReceipt content, StageImportStore.State state) {
        StageExactMultipartPublication.Plan.of(content.object().size());
        return JdbcStageExactPublication.requirePreparedScope(destination, request, content, state);
    }
}
