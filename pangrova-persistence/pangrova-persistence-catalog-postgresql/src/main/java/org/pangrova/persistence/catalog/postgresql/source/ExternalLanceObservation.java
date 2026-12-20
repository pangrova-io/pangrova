package org.pangrova.persistence.catalog.postgresql.source;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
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
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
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

    static void requireExactReads(ObjectStoreAccessor source) {
        if (!source.supportsExactVersionReads()) {
            throw new IllegalStateException("External observation requires exact provider version reads");
        }
    }

    /** Reads the exact provider versions and hashes their bodies, with a caller-supplied total byte budget. */
    void verify(ObjectLocation location, ObjectStoreAccessor source, long maxBytes) throws IOException {
        verify(location, source, maxBytes, () -> {});
    }

    void verify(ObjectLocation location, ObjectStoreAccessor source, long maxBytes, Runnable requireCurrent)
            throws IOException {
        // Independent readback opens a new provider, even when the original observation was qualified.
        requireExactReads(source);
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
            String digest = hashExact(location, source, revision(provider, object), requireCurrent);
            if (!Sha256Digests.equalSha256(object.sha256(), digest)) {
                throw new IOException("External Lance object differs from its admitted digest");
            }
        }
    }

    static void verifyRevision(ObjectLocation location, ObjectStoreAccessor source, ExactObjectRevision revision,
            Runnable requireCurrent) throws IOException {
        String path = location.requireRevisionPath(source.storageType(), revision);
        requireCurrent.run();
        var stat = source.statRevision(location, revision);
        requireCurrent.run();
        if (!path.equals(stat.path()) || stat.size() != revision.sizeBytes()
                || !revision.versionId().equals(stat.immutableVersionId())) {
            throw new IOException("External Lance object differs from its admitted revision");
        }
    }

    /** Both observations precharge the entire object before opening the first bounded response. */
    static String hashExact(ObjectLocation location, ObjectStoreAccessor source, ExactObjectRevision revision,
            Runnable requireCurrent) throws IOException {
        verifyRevision(location, source, revision, requireCurrent);
        return ExactObjectRangeTransfer.streamRevisionTo(source, location, revision,
                ExactObjectRangeTransfer.MAX_RANGE_BYTES, OutputStream.nullOutputStream(),
                ignored -> {}, ignored -> {}, requireCurrent::run);
    }
}
