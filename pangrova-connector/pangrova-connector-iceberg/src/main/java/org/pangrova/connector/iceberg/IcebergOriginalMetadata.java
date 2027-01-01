package org.pangrova.connector.iceberg;

import java.util.UUID;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;

/** Single SDK identity check shared by managed reads and metadata-only reference changes. */
final class IcebergOriginalMetadata {
    private IcebergOriginalMetadata() {}
    static TableMetadata read(UUID uuid, String root, MetadataObject object) {
        var receipt = object.receipt();
        var provider = StorageObjectScope.requireRemoteProvider(root);
        StorageObjectScope.object(provider.name().toLowerCase(java.util.Locale.ROOT),
                root + "/metadata", receipt.uri());
        var value = IcebergPublicationMetadata.read(new InMemoryInputFile(receipt.uri(), object.bytes()));
        if (uuid.equals(new UUID(0, 0)) || receipt.revision().provider() != provider
                || value.formatVersion() != 2 || !uuid.toString().equals(value.uuid())
                || !root.equals(value.location()) || value.schema().columns().size() > 1024) {
            throw new IllegalArgumentException("Original metadata differs from the managed Iceberg table");
        }
        return value;
    }

}
