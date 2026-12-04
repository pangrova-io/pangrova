package org.pangrova.filesystem.api.object;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.Locale;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Joins one already authorized immutable metadata object transfer against a
 * literal provider root. Reuses the original reservation lifecycle and exact
 * range transfer; it allocates no slots and owns no durable authority.
 */
@Internal
public final class ExactMetadataObjectTransfer {
    private final String provider;
    private final String root;
    private final ObjectLocation location;
    private final Supplier<ObjectStoreAccessorProvider> providers;

    /**
     * Creates a transfer for the nonempty immutable metadata directory at the exact storage location.
     *
     * @param root original provider directory URI
     * @param location original scoped object location for the directory
     * @param providers factory of closeable provider owners for individual joined transfers
     */
    public ExactMetadataObjectTransfer(String root, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> providers) {
        this.location = Objects.requireNonNull(location);
        this.providers = Objects.requireNonNull(providers);
        this.provider = location.profile().type().name().toLowerCase(Locale.ROOT);
        this.root = StorageObjectScope.directory(provider, root, root);
        var uri = StorageObjectScope.canonical(provider, this.root);
        // The existing exact ObjectLocation.forRoot contract requires a
        // nonempty scoped directory; this helper never owns a whole bucket.
        if (location.baseKey().isEmpty() || !location.profile().bucket().equals(uri.getAuthority())
                || !("/" + location.baseKey() + "/").equals(uri.getPath())) {
            throw new IllegalArgumentException("Immutable metadata root differs from its original storage route");
        }
    }

    /** Pure original target comparison before any new provider owner is opened. */
    public void requireTarget(String uri, ExactObjectRevision.Target expected) throws IOException {
        requireRelativeTarget(uri, expected);
    }

    private String requireRelativeTarget(String uri, ExactObjectRevision.Target expected) throws IOException {
        String path = relative(uri);
        if (!location.exactTarget(path, expected.sizeBytes()).equals(expected)) {
            throw new IOException("Immutable metadata differs from its original storage scope");
        }
        return path;
    }

    /** Reads the exact original bounded object and joins its actual provider owner on return. */
    public byte[] read(String uri, ExactObjectRevision revision, String digest, long maximumBytes,
            Runnable active) throws IOException {
        requireTarget(uri, new ExactObjectRevision.Target(revision.provider(), revision.scopeSha256(),
                revision.objectKey(), revision.sizeBytes()));
        Objects.requireNonNull(active).run();
        try (var owner = providers.get()) {
            return ExactObjectRangeTransfer.readVerified(owner.accessor(location.profile()), location,
                    revision, digest, maximumBytes, active);
        }
    }

    /** One original write; the caller's existing durable port fences and records all transitions. */
    public ReservedObjectTransfer.Verified submit(String uri, byte[] wire,
            ReservedObjectTransfer.OriginalReservation original) throws IOException {
        var intent = original.intent();
        String path = requireRelativeTarget(uri, intent.target());
        if (wire.length <= 0 || wire.length > ExactObjectRangeTransfer.MAX_RANGE_BYTES
                || wire.length != intent.target().sizeBytes()
                || !Sha256Digests.matchesSha256(wire, intent.sha256())) {
            throw new IOException("Immutable metadata differs from its bounded original bytes");
        }
        original.requireCurrent();
        try (var owner = providers.get()) {
            return ReservedObjectTransfer.submit(owner.accessor(location.profile()), location, path,
                    original, new ByteArrayInputStream(wire), "application/octet-stream");
        }
    }

    /** Original durable ACK recovery only. It cannot start or write another object. */
    public ReservedObjectTransfer.Verified recoverAcknowledged(String uri,
            ReservedObjectTransfer.OriginalReservation original) throws IOException {
        var target = original.intent().target();
        String path = requireRelativeTarget(uri, target);
        if (target.sizeBytes() <= 0 || target.sizeBytes() > ExactObjectRangeTransfer.MAX_RANGE_BYTES) {
            throw new IOException("Immutable metadata exceeds its admitted recovery bound");
        }
        original.requireCurrent();
        try (var owner = providers.get()) {
            return ReservedObjectTransfer.recoverAcknowledged(owner.accessor(location.profile()), location,
                    path, original);
        }
    }

    private String relative(String uri) {
        return StorageObjectScope.object(provider, root, uri).substring(root.length());
    }
}
