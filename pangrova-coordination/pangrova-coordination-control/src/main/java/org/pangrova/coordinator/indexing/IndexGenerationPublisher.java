package org.pangrova.coordinator.indexing;

import java.time.Instant;

import org.pangrova.persistence.indexing.api.metadata.IndexPublications;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationFormat;
import org.pangrova.persistence.indexing.api.metadata.IndexGenerationManifest;
import org.pangrova.persistence.indexing.api.metadata.IndexPublicationRequest;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.coordinator.indexing.connector.ConnectorAccessorResolver;
import org.pangrova.connector.api.enums.ReadSnapshotState;

/** Creates the canonical artifact identity and atomically publishes one index generation. */
public final class IndexGenerationPublisher {

    private IndexGenerationPublisher() {}

    /** Publishes a complete generation after all expected objects are durable. */
    public static IndexGenerationManifest publish(
            IndexPublications store, IndexDescriptor descriptor, ScalarSelectedSource source,
            ConnectorAccessorResolver accessors, long expectedObjects) {
        source.requireCurrent(descriptor, accessors);
        if (source.selection().state() == ReadSnapshotState.EMPTY && expectedObjects != 0) {
            throw new IllegalArgumentException("A logical empty scalar publication cannot contain physical objects");
        }
        return store.publishIndexGeneration(new IndexPublicationRequest(
                descriptor.indexId(), source.selection().sourceIdentity(), source.physicalOwner().identity(),
                descriptor.generation(), descriptor.buildSnapshotId(), descriptor.indexType().name(),
                IndexGenerationFormat.currentScalar(), expectedObjects, descriptor.updatedAt(), Instant.now()));
    }
}
