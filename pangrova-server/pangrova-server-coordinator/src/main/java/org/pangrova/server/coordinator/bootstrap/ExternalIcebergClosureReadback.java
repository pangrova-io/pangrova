package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ExternalIcebergReadClosure;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import java.io.IOException;
import java.util.Locale;

/** Independently reopens a host-verified immutable inventory. No HTTP binding is permitted here. */
final class ExternalIcebergClosureReadback {
    private ExternalIcebergClosureReadback() {}

    /**
     * Invoked only after the trusted owner authenticates the inventory and admits this one read
     * budget. A decoded checksum is not an independently verified inventory or permission.
     */
    static long verify(ExternalIcebergReadClosure.Body admitted, ObjectLocation location,
            ObjectStoreAccessor accessor, long admittedReadBytes, Runnable requireCurrent) throws IOException {
        requireCurrent.run();
        var id = admitted.identity();
        var provider = accessor.storageType();
        if (admittedReadBytes <= 0 || !accessor.supportsExactVersionReads() || provider != location.profile().type()
                || !Sha256Digests.equalSha256(id.scopeSha256(), location.revisionScopeSha256())) {
            throw new IOException("External Iceberg readback lacks its original exact route or read budget");
        }

        // Validate all paths and reserve the entire pass before opening any object. Subtraction
        // never overflows on a wide or very large inventory. No fallback to the latest version.
        long remaining = admittedReadBytes;
        var scheme = provider.name().toLowerCase(Locale.ROOT);
        for (var member : admitted.members()) {
            var revision = member.revision();
            StorageObjectScope.object(scheme, id.root(), member.uri());
            location.requireRevisionPath(provider, revision);
            if (revision.sizeBytes() > remaining) {
                throw new IOException("External Iceberg readback exceeds its admitted I/O budget");
            }
            remaining -= revision.sizeBytes();
        }
        for (var member : admitted.members()) {
            ExternalMetadataReads.verifyExactBody(location, accessor, member, requireCurrent);
        }
        requireCurrent.run();
        return remaining;
    }
}
