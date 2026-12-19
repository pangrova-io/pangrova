package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalIcebergReadSnapshot;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/** Host-owned exact planning session; no provider or credentials leave it. */
final class ExternalIcebergPlanningLease implements AutoCloseable {
    private final ObjectStoreAccessorProvider owner;
    private final ObjectStoreAccessor accessor;
    private final ObjectLocation location;
    private final Map<String, MetadataReceipt> members;
    private final MetadataReceipt primaryMetadata;
    private final Runnable requireCurrent;
    private long remaining;
    private boolean closed;

    ExternalIcebergPlanningLease(ExternalIcebergReadSnapshot selected, String root, ObjectLocation location,
            ObjectStoreAccessorProvider owner, long budget, Runnable requireCurrent) {
        this.requireCurrent = Objects.requireNonNull(requireCurrent);
        this.location = Objects.requireNonNull(location);
        this.owner = Objects.requireNonNull(owner);
        requireCurrent.run();
        if (budget <= 0 || owner.storageType() != StorageType.OSS || location.profile().type() != StorageType.OSS
                || !Sha256Digests.equalSha256(selected.storageScopeSha256(), location.revisionScopeSha256())) {
            throw new IllegalArgumentException("External Iceberg planning lacks its original OSS route or budget");
        }
        String externalDirectory = StorageObjectScope.directory("oss", root, root);
        Map<String, MetadataReceipt> exact = new HashMap<>();
        for (var member : selected.members()) {
            StorageObjectScope.object("oss", selected.tableRoot(), member.uri());
            var path = StorageObjectScope.object("oss", root, member.uri()).substring(externalDirectory.length());
            if (!path.equals(location.requireRevisionPath(StorageType.OSS, member.revision()))
                    || exact.putIfAbsent(member.uri(), member) != null) {
                throw new IllegalArgumentException("External planning requires a unique matching provider receipt");
            }
        }
        members = Map.copyOf(exact);
        primaryMetadata = Objects.requireNonNull(members.get(selected.metadataUri()));
        this.accessor = owner.accessor(location.profile());
        if (accessor.storageType() != StorageType.OSS || !accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("External Iceberg planning requires versioned OSS reads");
        }
        remaining = budget;
    }

    /** One complete exact original metadata object, never any other object or a second attempt. */
    synchronized MetadataObject readDeclaration(String uri, long limit) throws IOException {
        if (closed) throw new IOException("External Iceberg declaration lease is closed");
        requireCurrent.run();
        long length = primaryMetadata.revision().sizeBytes();
        if (!primaryMetadata.uri().equals(uri) || limit != length || length > remaining) {
            throw new IOException("External Iceberg declaration differs from its original metadata budget");
        }
        // Consume the stage reservation before opening the only authorized object, including on failure.
        remaining = 0;
        try (var input = accessor.openRevisionRange(location, primaryMetadata.revision(), 0, length)) {
            var bytes = input.readNBytes(Math.toIntExact(length));
            var result = new MetadataObject(primaryMetadata, bytes);
            requireCurrent.run();
            return result;
        }
    }

    synchronized byte[] read(MetadataReceipt original, long offset, int length) throws IOException {
        if (closed) throw new IOException("External Iceberg planning lease is closed");
        requireCurrent.run();
        var receipt = members.get(original.uri());
        if (!original.equals(receipt) || offset < 0 || length <= 0
                || length > ExactObjectRangeTransfer.MAX_RANGE_BYTES || length > remaining
                || offset > receipt.revision().sizeBytes() - length) {
            throw new IOException("External Iceberg planning read exceeds its original receipt or budget");
        }
        remaining -= length;
        try (var input = accessor.openRevisionRange(location, receipt.revision(), offset, length)) {
            var bytes = input.readNBytes(length);
            if (bytes.length != length) throw new IOException("Truncated external Iceberg planning range");
            requireCurrent.run();
            return bytes;
        }
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        owner.close();
    }
}
