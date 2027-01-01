package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.protocol.catalog.OriginalRetainedFile;

import java.util.Objects;

/** Private FILE row selected by the host. This is neither a read grant nor an HTTP request. */
@Internal
record TrustedRetainedFileInsertSource(QualifiedTableName table, long version, String membershipId,
        String field, ExactManagedFileReference file, String destinationColumn) {
    TrustedRetainedFileInsertSource {
        Objects.requireNonNull(table);
        if (version <= 0 || !Sha256Digests.isSha256Hex(membershipId) || field == null || field.isBlank()
                || destinationColumn == null || destinationColumn.isBlank()
                || file.object().size() <= 0 || file.object().size() > OriginalRetainedFile.MAX_BYTES) {
            throw new IllegalArgumentException("Retained FILE requires a bounded same-tenant managed FILE row");
        }
    }

    /** Bind the typed input omitted from SQL to the same request without storing the FILE locator in the journal. */
    org.pangrova.query.api.journal.QueryAcceptanceRequest bind(
            org.pangrova.security.api.authentication.ForegroundAuthenticationProof proof,
            org.pangrova.common.client.query.QueryOwnerEndpoint endpoint, String id, String tenant, String sql,
            QualifiedTableName target, org.pangrova.connector.api.metadata.table.NativeOriginalInputLimits limits) {
        var principal = proof.identity().principal();
        if (target.equals(table) || limits.maximumRows() != 1
                || !file.object().tenantScope().equals(Sha256Digests.sha256Hex(tenant))) {
            throw new SecurityException("Retained FILE requires a separate target and its original tenant");
        }
        var digest = Sha256Digests.sha256();
        digest.update((byte) 0xfe);
        for (var value : java.util.List.of("retained-file-insert-v1", tenant, principal, sql,
                target.catalog(), target.schema(), target.table(), destinationColumn,
                table.catalog(), table.schema(), table.table(), Long.toString(version), membershipId, field,
                Sha256Digests.sha256Hex(file.uri()), file.object().checksum(), Long.toString(file.object().size()),
                file.mimeType(), Long.toString(limits.maximumRows()), Long.toString(limits.maximumObjectBytes()),
                Long.toString(limits.maximumTotalBytes()), Integer.toString(limits.maximumObjects()))) {
            Sha256Digests.updateUtf8Frame(digest, value);
        }
        var fingerprint = java.util.HexFormat.of().formatHex(digest.digest());
        proof.bindRequest(new org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundQueryRequest(
                id, principal, java.util.Optional.empty(), fingerprint));
        digest.reset();
        digest.update((byte) 0xfe);
        Sha256Digests.updateUtf8Frame(digest, "retained-file-insert-execution-v1");
        Sha256Digests.updateUtf8Frame(digest, id);
        return new org.pangrova.query.api.journal.QueryAcceptanceRequest(principal,
                java.util.HexFormat.of().formatHex(digest.digest()), fingerprint, endpoint, false);
    }

    @Override public String toString() { return "TrustedRetainedFileInsertSource[identity=REDACTED]"; }
}
