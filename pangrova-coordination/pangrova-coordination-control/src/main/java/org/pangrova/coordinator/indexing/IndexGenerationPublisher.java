package org.pangrova.coordinator.indexing;

import java.time.Instant;

import org.pangrova.persistence.indexing.api.metadata.IndexPublications;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.indexing.api.descriptor.IndexSchemaFingerprint;

/** Creates the canonical artifact identity and atomically publishes one index generation. */
public final class IndexGenerationPublisher {

    private IndexGenerationPublisher() {}

    /** Publishes a complete generation after all expected objects are durable. */
    public static IndexGenerationManifest publish(
            IndexPublications store,
            IndexDescriptor descriptor,
            ConnectorReadSelection source, long expectedObjects) {
        if (descriptor.indexType().requiresNativeArtifact()) {
            throw new IllegalArgumentException("Native artifacts require durable Native publication");
        }
        String snapshot = source.snapshotId().isPresent()
                ? Long.toString(source.snapshotId().orElseThrow()) : "";
        if ((source.state() != ReadSnapshotState.SNAPSHOT && source.state() != ReadSnapshotState.EMPTY)
                || (source.state() == ReadSnapshotState.EMPTY && expectedObjects != 0)
                || !snapshot.equals(descriptor.buildSnapshotId())
                || source.handle().incrementalRange().isPresent()
                || !source.declaration().metadata().table().schema().equals(descriptor.schemaName())
                || !source.declaration().metadata().table().table().equals(descriptor.tableName())
                || !source.schemaIdentity().map(schema -> IndexSchemaFingerprint.of(
                        descriptor.columnNames(), schema.fields()).equals(descriptor.sourceSchemaFingerprint()))
                        .orElse(false)) {
            throw new IllegalArgumentException("Scalar publication differs from its exact selected source");
        }
        return store.publishIndexGeneration(new IndexPublicationRequest(
                descriptor.indexId(), source.sourceIdentity(), descriptor.generation(),
                descriptor.buildSnapshotId(), descriptor.indexType().name(),
                IndexGenerationFormat.currentScalar(), expectedObjects, descriptor.updatedAt(), Instant.now()));
    }
}
