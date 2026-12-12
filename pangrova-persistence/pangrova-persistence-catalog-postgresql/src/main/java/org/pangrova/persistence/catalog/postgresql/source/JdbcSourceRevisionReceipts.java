package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.enums.SourceObjectPurpose;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceWinnerReceipt;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;
import java.util.Objects;

/** Typed write-receipt proof derived only from frozen namespace and the original winning version. */
final class JdbcSourceRevisionReceipts {
    private JdbcSourceRevisionReceipts() {}

    record Authority(String scope, int protocol) {
        Authority {
            SourcePublicationReservation.requireReceiptProtocol(scope, protocol);
        }
        static Authority newReservation(String scope) {
            return new Authority(scope, scope.isEmpty() ? SourcePublicationReservation.LEGACY
                    : SourcePublicationReservation.WINNER_CHECKSUM_V3);
        }
        static Authority persisted(String scope, int protocol) {
            String actual = Objects.requireNonNullElse(scope, "");
            int original = protocol == 0 && !actual.isEmpty()
                    ? SourcePublicationReservation.EXACT_REVISION_V2 : protocol;
            return new Authority(actual, original);
        }
    }

    /** Caller holds the source owner/intent transaction. Missing rows and historical proof differ. */
    static Optional<Authority> findAuthority(Connection connection, String fingerprint) throws SQLException {
        try (var statement = connection.prepareStatement("SELECT exact_revision_scope_sha256,exact_receipt_protocol "
                + "FROM managed_source_publications WHERE fingerprint=? FOR UPDATE")) {
            statement.setString(1, fingerprint);
            try (var result = statement.executeQuery()) {
                return result.next() ? Optional.of(Authority.persisted(result.getString(1), result.getInt(2)))
                        : Optional.empty();
            }
        }
    }

    static Authority requireAuthority(Connection connection, String fingerprint) throws SQLException {
        return findAuthority(connection, fingerprint)
                .orElseThrow(() -> new IllegalStateException("Managed source reservation is absent"));
    }

    static Optional<ExactObjectRevision> derive(SourcePublicationReservation reservation,
            SourceObjectPage.ObjectReference object) {
        String scope = reservation.exactRevisionScopeSha256();
        boolean typedWinner = !scope.isEmpty() && !object.s3VersionId().isEmpty();
        boolean checksumRequired = typedWinner
                && reservation.receiptProtocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3;
        if (checksumRequired == object.winnerChecksumSha256().isEmpty()) {
            throw new IllegalArgumentException("Winner checksum differs from the frozen source receipt protocol");
        }
        if (scope.isEmpty() || object.s3VersionId().isEmpty()) return Optional.empty();
        // The Native SDK verified this exact winner's write acknowledgement and bytes.
        // Data files and aggregate/manifest objects have no proven write version.
        String root = URI.create(reservation.base().datasetUri()).getRawPath().substring(1)
                .replaceAll("/+$", "");
        var revision = new ExactObjectRevision(StorageType.S3, scope, root + "/" + object.relativePath(),
                object.s3VersionId(), object.sizeBytes());
        if (checksumRequired) {
            new SourceWinnerReceipt(object.relativePath(), revision, object.winnerChecksumSha256())
                    .requireOriginal(reservation.base().datasetUri(), scope);
        }
        return Optional.of(revision);
    }

    static Optional<ExactObjectRevision> restore(ResultSet result) throws SQLException {
        return ExactObjectRevision.restore(result.getString("exact_revision_provider"),
                result.getString("exact_revision_scope_sha256"), result.getString("exact_revision_key"),
                result.getString("exact_revision_version"), result.getLong("size_bytes"));
    }

    static SourceObjectPage.ObjectReference object(ResultSet result) throws SQLException {
        return new SourceObjectPage.ObjectReference(result.getString("relative_path"), result.getLong("size_bytes"),
                SourceObjectPurpose.valueOf(result.getString("purpose")),
                Objects.requireNonNullElse(result.getString("s3_version_id"), ""),
                Objects.requireNonNullElse(result.getString("winner_write_sha256"), ""));
    }

    /** Preserve the frozen proof protocol: V3 independently commits the original writer byte checksum. */
    static MessageDigest begin(SourcePublicationReservation reservation) {
        if (reservation.exactRevisionScopeSha256().isEmpty()) return null;
        var digest = Sha256Digests.sha256();
        field(digest, reservation.receiptProtocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3
                ? "pangrova-managed-source-receipts-v3" : "pangrova-managed-source-receipts-v2");
        field(digest, reservation.exactRevisionScopeSha256());
        return digest;
    }

    static byte[] page(SourcePublicationReservation reservation, SourceObjectPage page) {
        var digest = begin(reservation);
        if (digest == null) return null;
        for (var object : page.objects()) {
            update(digest, reservation, object, derive(reservation, object));
        }
        return digest.digest();
    }

    static void update(MessageDigest digest, SourcePublicationReservation reservation,
            SourceObjectPage.ObjectReference object,
            Optional<ExactObjectRevision> revision) {
        if (digest == null) return;
        digest.update(SourceObjectPage.proof(object));
        if (revision.isEmpty()) {
            field(digest, "");
        } else {
            var proof = revision.orElseThrow();
            field(digest, proof.provider().name());
            field(digest, proof.scopeSha256());
            field(digest, proof.objectKey());
            field(digest, proof.versionId());
            field(digest, Long.toString(proof.sizeBytes()));
        }
        if (reservation.receiptProtocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3) {
            field(digest, object.winnerChecksumSha256());
        }
    }

    private static void field(MessageDigest digest, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }
}
