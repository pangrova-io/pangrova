package org.pangrova.coordinator.indexing.lifecycle;

import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;

/** Shared exact selected-source and persisted indexed-column evidence. */
final class IndexSourceSelection {
    private IndexSourceSelection() {}

    static boolean sameSelection(ConnectorReadSelection left, ConnectorReadSelection right) {
        return left.state() == right.state() && left.snapshotId().equals(right.snapshotId())
                && left.sourceIdentity().equals(right.sourceIdentity())
                && left.schemaIdentity().equals(right.schemaIdentity())
                && left.physicalOwner().equals(right.physicalOwner());
    }

    static boolean matchesDeclaration(IndexDescriptor descriptor, ConnectorReadSelection source) {
        return source.schemaIdentity().map(schema -> {
            try {
                return IndexSchemaFingerprint.of(descriptor.columnNames(), schema.fields())
                        .equals(descriptor.sourceSchemaFingerprint());
            } catch (IllegalArgumentException missingField) {
                return false;
            }
        }).orElse(false);
    }
}
