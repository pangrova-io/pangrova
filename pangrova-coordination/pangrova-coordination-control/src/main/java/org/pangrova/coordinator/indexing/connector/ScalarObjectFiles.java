package org.pangrova.coordinator.indexing.connector;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectReceipt;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents.ObjectScope;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.security.DigestInputStream;
import java.security.DigestOutputStream;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;

/** Durable reserved writes and exact reads for the scalar index artifact namespace. */
final class ScalarObjectFiles implements FileSystemAccessor {
    private final ScalarArtifactIntents receipts;
    private final ObjectScope scope;
    private final String root;
    private final ObjectLocation location;

    private final java.util.function.Supplier<java.time.Duration> remaining;

    ScalarObjectFiles(ScalarArtifactIntents receipts, ObjectScope scope, String root, ObjectLocation location) {
        this(receipts, scope, root, location, null);
    }

    ScalarObjectFiles(
            ScalarArtifactIntents receipts,
            ObjectScope scope,
            String root,
            ObjectLocation location,
            java.util.function.Supplier<java.time.Duration> remaining) {
        this.remaining = remaining;
        this.receipts = receipts;
        this.scope = scope;
        this.root = root;
        this.location = location;
    }

    private String relative(String path) {
        String scheme = location.profile().type().name().toLowerCase(Locale.ROOT);
        return StorageObjectScope.object(scheme, root, path).substring(root.length() + 1);
    }

    private ObjectReceipt original(String path, boolean reclaim) {
        String key = relative(path);
        var receipt = receipts.requireScalarObject(scope, path, reclaim);
        if (!location.requireRevisionPath(location.profile().type(), receipt.object()).equals(key)) {
            throw new SecurityException("Scalar object differs from its original artifact path");
        }
        return receipt;
    }

    @Override
    public void writeArtifact(String path, long size, ArtifactWriter writer) throws IOException {
        String key = relative(path);
        var staged = Files.createTempFile("pangrova-index-", ".idx");
        try {
            var digest = Sha256Digests.sha256();
            try (var stream = new DigestOutputStream(Files.newOutputStream(staged), digest)) {
                writer.writeTo(stream);
            }
            if (size <= 0 || Files.size(staged) != size) {
                throw new IOException("Scalar artifact length differs from its prepared size");
            }
            String sha = HexFormat.of().formatHex(digest.digest());
            try (var owner = ObjectStoreProviders.openExplicit(location.profile());
                    var bytes = Files.newInputStream(staged)) {
                var accessor = owner.accessor(location.profile());
                var target = accessor.requireReservedPutTarget(location, key, size);
                if (!location.exactTarget(key, size).equals(target)) {
                    throw new SecurityException("Scalar artifact reservation differs from its original route");
                }
                receipts.claimScalarObject(scope, path, target, sha);
                var version =
                        remaining == null
                                ? accessor.putReservedRevision(
                                        location, key, bytes, size, "application/octet-stream")
                                : accessor.putReservedRevision(
                                        location,
                                        key,
                                        bytes,
                                        size,
                                        "application/octet-stream",
                                        remaining.get());
                if (!target.acknowledged(version.versionId()).equals(version)) {
                    throw new IOException("Scalar index PUT acknowledged a different target");
                }
                var receipt = new ObjectReceipt(version, sha);
                receipts.recordScalarObject(scope, path, receipt);
                verify(accessor, receipt);
            }
        } finally {
            Files.deleteIfExists(staged);
        }
    }

    private void verify(ObjectStoreAccessor accessor, ObjectReceipt receipt) throws IOException {
        var version = receipt.object();
        if (remaining != null) {
            var cancellation =
                    org.pangrova.common.concurrency.ManagedExecutorFactory
                            .newSingleThreadScheduledExecutor("scalar-object-readback");
            try {
                org.pangrova.filesystem.api.object.ExactObjectRangeTransfer
                        .readVerifiedReservedWhole(
                                accessor,
                                location,
                                version,
                                receipt.sha256(),
                                50L * 1024 * 1024,
                                size -> remaining.get(),
                                remaining,
                                cancellation,
                                () -> remaining.get());
            } finally {
                cancellation.shutdownNow();
            }
            return;
        }
        accessor.statReservedRevision(location, version);
        var digest = Sha256Digests.sha256();
        try (var bytes = new DigestInputStream(
                accessor.openRevisionRange(location, version, 0, version.sizeBytes()), digest)) {
            if (bytes.transferTo(OutputStream.nullOutputStream()) != version.sizeBytes()
                    || !Sha256Digests.equalSha256(receipt.sha256(), HexFormat.of().formatHex(digest.digest()))) {
                throw new IOException("Original scalar object readback differs from the prepared index");
            }
        }
    }

    @Override public InputStream openInputStream(String path) throws IOException {
        var version = original(path, false).object();
        var owner = ObjectStoreProviders.openExplicit(location.profile());
        try {
            var bytes = owner.accessor(location.profile()).openRevisionRange(location, version, 0, version.sizeBytes());
            return new FilterInputStream(bytes) {
                @Override public void close() throws IOException {
                    try (owner) {
                        super.close();
                    }
                }
            };
        } catch (IOException | RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    @Override public boolean exists(String path) {
        var version = original(path, false).object();
        try (var owner = ObjectStoreProviders.openExplicit(location.profile())) {
            owner.accessor(location.profile()).statReservedRevision(location, version);
            return true;
        }
    }

    @Override public long fileSize(String path) {
        return original(path, false).object().sizeBytes();
    }

    @Override public void reclaimArtifact(String path, Runnable requireCurrent) throws IOException {
        requireCurrent.run();
        var receipt = original(path, true);
        receipts.reserveScalarObjectReclaim(scope, path, receipt);
        try (var owner = ObjectStoreProviders.openExplicit(location.profile())) {
            var evidence = owner.accessor(location.profile()).reclaimRevisionWithEvidence(
                    location, receipt.object(), receipt.sha256(), requireCurrent);
            if (!receipt.object().equals(evidence.revision())
                    || !Sha256Digests.equalSha256(receipt.sha256(), evidence.checksumSha256())) {
                throw new IOException("Reclamation evidence differs from the retired scalar artifact");
            }
        }
    }

    @Override public OutputStream openOutputStream(String path) {
        throw new UnsupportedOperationException("Remote indexes require a sized reserved artifact");
    }

    @Override public void deleteFile(String path) {
        throw new UnsupportedOperationException("Remote indexes require fenced exact reclamation");
    }

    @Override public List<String> listFiles(String directoryPath) {
        throw new UnsupportedOperationException("Remote index membership comes from the artifact registry");
    }

    @Override public void close() {
        // Each operation owns its provider. An input stream retains its owner until the caller closes the stream.
    }
}
