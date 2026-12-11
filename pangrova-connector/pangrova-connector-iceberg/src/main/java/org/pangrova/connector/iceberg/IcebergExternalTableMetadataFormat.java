package org.pangrova.connector.iceberg;

import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

/** Observe an explicit immutable Iceberg metadata object using the connector's official bounded decoder. */
public final class IcebergExternalTableMetadataFormat implements ExternalTableMetadataFormat {
    @Override
    public Observation observe(Selection selection, MetadataReader reader) throws IOException {
        var object = selection.read(reader, selection.metadataUri(), selection.maxBytes());
        var metadata = IcebergPublicationMetadata.read(new InMemoryInputFile(object.receipt().uri(), object.bytes()));
        var snapshot = metadata.snapshot(selection.version());
        if (snapshot == null || snapshot.schemaId() == null || metadata.uuid() == null) {
            throw new IllegalArgumentException("The selected Iceberg metadata does not contain the fixed snapshot");
        }
        var schema = metadata.schemasById().get(snapshot.schemaId());
        if (schema == null) {
            throw new IllegalArgumentException("The selected Iceberg snapshot has no captured schema");
        }
        return selection.observed(metadata.location(), Sha256Digests.sha256Hex(SchemaParser.toJson(schema)),
                Optional.of(metadata.uuid()), Long.toString(snapshot.snapshotId()), List.of(object.receipt()));
    }
}
