package org.pangrova.coordinator.query.execution.dispatch;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.protocol.catalog.OriginalRetainedFile;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;
import org.pangrova.protocol.v2.CatalogExecutionBinding;

import java.util.Objects;

/** The original host supplies the selected source. Only the catalog can pin its physical version. */
@Internal
public record RetainedStageFileInsert(QualifiedTableName table, ConnectorReadSelection selection,
        StageFileSnapshotAuthority.Selection row, ExactManagedFileReference file, String destination,
        StageFileSnapshotAuthority authority) {
    public RetainedStageFileInsert {
        Objects.requireNonNull(table);
        Objects.requireNonNull(selection);
        Objects.requireNonNull(authority);
        if (!row.publicationId().equals(file.publicationId()) || !row.mimeType().equals(file.mimeType())
                || !row.contentSha256().equals(file.object().checksum()) || row.bytes() != file.object().size()
                || row.bytes() <= 0 || row.bytes() > OriginalRetainedFile.MAX_BYTES) {
            throw new IllegalArgumentException("Original FILE value differs from the selected row");
        }
    }

    /** Called only after the bound unmasked SELECT and ordinary INSERT have compiled. */
    public OriginalRetainedFile pin(CatalogExecutionBinding catalog) {
        var exact = authority.pinRetainedStageFile(row);
        return OriginalRetainedFile.freeze(row, catalog, exact, file.uri(), destination);
    }

    @Override public String toString() { return "RetainedStageFileInsert[identity=REDACTED]"; }
}
