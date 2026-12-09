package org.pangrova.shuffle.server;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import org.pangrova.filesystem.api.object.enums.ObjectNamespaceCreateOutcome;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.filesystem.api.object.VersionedObjectNamespace;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.shuffle.server.enums.FailureKind;
import org.pangrova.shuffle.server.enums.PutResult;
import org.pangrova.shuffle.server.exception.RejectedPutException;
import org.pangrova.shuffle.server.exception.ShuffleServiceException;

/** Owns shuffle replay and reservation semantics; providers own physical object I/O. */
final class FilesystemShuffleStorage implements ShuffleObjectStorage {
    private static final String MANIFEST_RESERVATION = "pangrova-manifest-reservation";
    private final VersionedObjectNamespace namespace;
    private final Runnable releaseProviders;

    FilesystemShuffleStorage(VersionedObjectNamespace namespace, Runnable releaseProviders) {
        this.namespace = java.util.Objects.requireNonNull(namespace);
        this.releaseProviders = java.util.Objects.requireNonNull(releaseProviders);
    }

    static FilesystemShuffleStorage create(ShuffleServiceConfig.ObjectStorage config) {
        // PG persists the deployed S3 physical namespace. Never silently route it to another cloud.
        var profile = new StorageProfile("shuffle", StorageType.S3, config.bucket(), config.prefix(),
                config.endpoint() == null ? "" : config.endpoint().toString(), config.region(), Map.of(),
                Map.of("path-style-access", Boolean.toString(config.pathStyleAccess())));
        var location = new ObjectLocation(profile, config.prefix());
        var limits = new VersionedObjectNamespace.Timeouts(config.apiCallTimeout(), config.apiCallAttemptTimeout());
        var providers = ObjectStoreProviders.open(profile.type(), FilesystemShuffleStorage.class.getClassLoader());
        try {
            return new FilesystemShuffleStorage(providers.openVersionedNamespace(location, limits), providers::close);
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, providers);
            throw failure;
        }
    }

    @Override
    public PutResult putImmutable(String key, Supplier<InputStream> bytes, long size, byte[] sha256) {
        return outcome(namespace.create(key, bytes, size, sha256, Map.of()));
    }

    @Override
    public PutResult putManifestNode(String key, byte[] bytes, byte[] sha256, UUID reservationId) {
        return outcome(namespace.create(key, () -> new ByteArrayInputStream(bytes), bytes.length,
                sha256, Map.of(MANIFEST_RESERVATION, reservationId.toString())));
    }

    private static PutResult outcome(ObjectNamespaceCreateOutcome result) {
        return switch (result) {
            case CREATED -> PutResult.CONFIRMED;
            case CONFLICT -> PutResult.CONDITIONAL_WRITE_REJECTED;
            case NAMESPACE_MISSING -> throw new RejectedPutException("Shuffle object bucket does not exist", null);
        };
    }

    @Override
    public Optional<ManifestWriteReceipt> manifestWriteReceipt(VersionedObjectNamespace.Version version) {
        return namespace.metadata(version).flatMap(tags -> {
            String value = tags.get(MANIFEST_RESERVATION);
            if (value == null) return Optional.empty();
            try {
                UUID id = UUID.fromString(value);
                return id.toString().equals(value) ? Optional.of(new ManifestWriteReceipt(version.key(), id))
                        : Optional.empty();
            } catch (IllegalArgumentException invalid) {
                return Optional.empty();
            }
        });
    }

    @Override
    public byte[] get(String key, long sizeBytes) {
        int size = Math.toIntExact(sizeBytes);
        if (size <= 0) throw new IllegalArgumentException("Shuffle object size must be positive");
        try (var stream = namespace.open(key, size)) {
            var bytes = new byte[size];
            if (stream.readNBytes(bytes, 0, size) != size || stream.read() != -1) {
                throw new ShuffleServiceException(FailureKind.CORRUPT,
                        "Stored shuffle object has an unexpected length");
            }
            return bytes;
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException("Unable to read shuffle batch", failure);
        } catch (PangrovaException failure) {
            if (failure.getErrorCode() != PangrovaErrorCode.FILE_OBJECT_PRECONDITION_FAILED) throw failure;
            throw new ShuffleServiceException(FailureKind.CORRUPT,
                        "Stored shuffle object has an unexpected length");
        }
    }

    @Override
    public void verifyStored(String key, long sizeBytes, byte[] sha256) {
        if (!namespace.matches(key, sizeBytes, sha256)) {
            throw new IllegalStateException("Durable shuffle object metadata does not match accepted batch");
        }
    }

    @Override
    public void deleteVersions(String retiredDirectory, List<VersionedObjectNamespace.Version> versions) {
        namespace.deleteRetiredVersions(retiredDirectory, versions);
    }

    @Override
    public VersionedObjectNamespace.Page listVersions(String directory, int limit) {
        return namespace.firstPage(directory, limit);
    }

    @Override
    public void close() {
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null, namespace::close, releaseProviders);
    }
}
