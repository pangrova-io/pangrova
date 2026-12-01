package org.pangrova.coordinator.indexing;

import java.time.Instant;

import org.pangrova.common.crypto.Sha256Digests;

import org.pangrova.indexing.codec.data.IndexSerializer;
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

    private static final IndexGenerationFormat FORMAT = new IndexGenerationFormat(
            IndexSerializer.ARTIFACT_FORMAT_ID,
            IndexSerializer.ARTIFACT_FORMAT_MAJOR_VERSION,
            IndexSerializer.ARTIFACT_FORMAT_MINOR_VERSION,
            IndexSerializer.ARTIFACT_FORMAT_SCHEMA_SHA256,
            IndexGenerationFormat.EXACT_SCALAR_SELECTED_SOURCE_WRITER);

    /** Tests the canonical current scalar artifact and semantic writer identity. */
    public static boolean hasExactFormat(IndexDescriptor descriptor, IndexGenerationManifest manifest) {
        var format = manifest.format();
        return !descriptor.indexType().requiresNativeArtifact()
                && descriptor.indexType().name().equals(manifest.artifactType())
                && FORMAT.formatId().equals(format.formatId())
                && FORMAT.majorVersion() == format.majorVersion()
                && FORMAT.minorVersion() == format.minorVersion()
                && FORMAT.writerBuildId().equals(format.writerBuildId())
                && Sha256Digests.equalSha256(FORMAT.schemaSha256(), format.schemaSha256());
    }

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
                FORMAT, expectedObjects, descriptor.updatedAt(), Instant.now()));
    }
}
