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

    @Override public String toString() { return "TrustedRetainedFileInsertSource[identity=REDACTED]"; }
}
