package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.filesystem.api.blob.ExactManagedFileReference;
import org.pangrova.protocol.stage.RetainedStageFileWindow;

import java.util.Objects;

/** Trusted in-process result-column read. The selected row and opaque FILE value are not public HTTP parameters. */
@Internal
public record TrustedRetainedStageFileRequest(QualifiedTableName table, ConnectorReadSelection selection,
        AcceptedSourceSnapshot snapshot, String field, ExactManagedFileReference file, long offset, int bytes) {
    public TrustedRetainedStageFileRequest {
        Objects.requireNonNull(table);
        Objects.requireNonNull(selection);
        Objects.requireNonNull(snapshot);
        Objects.requireNonNull(file);
        if (!table.catalog().equals(snapshot.deployment().catalog()) || field == null || field.isBlank()
                || bytes <= 0 || bytes > RetainedStageFileWindow.MAX_BYTES
                || offset < 0 || offset > file.object().size() - bytes) {
            throw new IllegalArgumentException("Retained FILE request differs from the selected snapshot or row");
        }
    }

    @Override public String toString() { return "TrustedRetainedStageFileRequest[identity=REDACTED]"; }
}
