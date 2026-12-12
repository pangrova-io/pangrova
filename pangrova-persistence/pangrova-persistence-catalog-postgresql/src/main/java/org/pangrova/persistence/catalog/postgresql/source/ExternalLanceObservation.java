package org.pangrova.persistence.catalog.postgresql.source;

import java.io.IOException;
import java.net.URI;
import java.security.DigestInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Receipt;
import org.pangrova.common.file.StorageObjectScope;

/** Original externally owned version receipts for one registration. The list makes no claim of SDK closure. */
@Internal
public record ExternalLanceObservation(SourceCatalogDeployment deployment, ExternalSourceRegistration registration,
        String manifestUri, List<Receipt> objects) {
    public static final String PROFILE = "lance-external-observation-v1";
    private static final int MAX_OBJECTS = 4096;
    private static final int MODERN_MANIFEST_DIGITS = 20;

    public ExternalLanceObservation {
        Objects.requireNonNull(deployment);
        Objects.requireNonNull(registration);
        objects = List.copyOf(objects);
        if (objects.isEmpty() || objects.size() > MAX_OBJECTS
                || deployment.revision() != registration.originRevision()) {
            throw new IllegalArgumentException("External Lance observation exceeds its bounds or deployment");
        }
        String root = registration.datasetUri();
        StorageType provider = provider(root);
        String scheme = provider.name().toLowerCase(java.util.Locale.ROOT);
        var manifest = root + "/_versions/";
        long version = registration.version();
        String inverted = Long.toUnsignedString(~version);
        String modern = manifest + "0".repeat(MODERN_MANIFEST_DIGITS - inverted.length()) + inverted + ".manifest";
        if (!manifestUri.equals(manifest + version + ".manifest")
                && !manifestUri.equals(modern)) {
            throw new IllegalArgumentException("External Lance manifest path differs from its selected version");
        }
        boolean selected = false;
        String prior = "";
        var scope = objects.get(0).namespaceId();
        if (!Sha256Digests.isSha256Hex(scope)) throw new IllegalArgumentException("Invalid external storage scope");
        for (var object : objects) {
            String uri = StorageObjectScope.object(scheme, root, object.uri());
            if (Utf8Order.compareUnsigned(prior, uri) >= 0 || !scope.equals(object.namespaceId())) {
                throw new IllegalArgumentException("External Lance objects require one scope and unique sorted paths");
            }
            revision(provider, object);
            prior = uri;
            if (manifestUri.equals(uri)) {
                selected = HexFormat.of().formatHex(registration.manifestSha256()).equals(object.sha256());
            }
        }
        if (!selected) throw new IllegalArgumentException("External Lance manifest lacks its original digest");
    }

    /** Returns the immutable original object inventory. */
    @Override
    public List<Receipt> objects() {
        return List.copyOf(objects);
    }

    /** Derived from the original URI, without adding a field to the immutable evidence encoding. */
    StorageType storageType() {
        return provider(registration.datasetUri());
    }

    private static StorageType provider(String root) {
        String scheme = URI.create(root).getScheme();
        if ("s3".equals(scheme)) return StorageType.S3;
        if ("oss".equals(scheme)) return StorageType.OSS;
        throw new IllegalArgumentException("External Lance observation requires an exact S3 or OSS URI");
    }

    private static ExactObjectRevision revision(StorageType provider, Receipt object) {
        return new ExactObjectRevision(provider, object.namespaceId(),
                URI.create(object.uri()).getRawPath().substring(1), object.version(), object.bytes());
    }

    /** Reads the exact provider versions and hashes their bodies, with a caller-supplied total byte budget. */
    void verify(ObjectLocation location, ObjectStoreAccessor source, long maxBytes) throws IOException {
        verify(location, source, maxBytes, () -> {});
    }

    void verify(ObjectLocation location, ObjectStoreAccessor source, long maxBytes, Runnable requireCurrent)
            throws IOException {
        long remaining = maxBytes;
        StorageType provider = storageType();
        for (var object : objects) {
            var revision = revision(provider, object);
            location.requireRevisionPath(source.storageType(), revision);
            if (remaining < revision.sizeBytes()) {
                throw new IllegalArgumentException("External observation exceeds budget");
            }
            remaining -= revision.sizeBytes();
        }
        for (var object : objects) {
            requireCurrent.run();
            var revision = revision(provider, object);
            source.statRevision(location, revision);
            var digest = sha256();
            if (revision.sizeBytes() > 0) {
                try (var bytes = source.openRevisionRange(location, revision, 0, revision.sizeBytes());
                     var hashing = new DigestInputStream(bytes, digest)) {
                    long left = revision.sizeBytes();
                    byte[] page = new byte[64 * 1024];
                    while (left > 0) {
                        requireCurrent.run();
                        int count = hashing.read(page, 0, (int) Math.min(left, page.length));
                        if (count <= 0) throw new IOException("External Lance object differs from its admitted length");
                        left -= count;
                    }
                    if (hashing.read() != -1) {
                        throw new IOException("External Lance object exceeded its admitted length");
                    }
                }
            }
            requireCurrent.run();
            if (!Sha256Digests.equalSha256(object.sha256(), HexFormat.of().formatHex(digest.digest()))) {
                throw new IOException("External Lance object differs from its admitted digest");
            }
        }
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new AssertionError(impossible);
        }
    }
}
