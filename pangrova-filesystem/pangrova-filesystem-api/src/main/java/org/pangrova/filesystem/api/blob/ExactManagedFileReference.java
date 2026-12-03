package org.pangrova.filesystem.api.blob;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.util.Objects;
import java.util.UUID;

/** Opaque logical managed FILE identity. No provider routing, version, source URI or read authority is exposed. */
@Internal
public record ExactManagedFileReference(UUID publicationId, UUID keyGeneration, BlobObjectId object, String mimeType,
                                        String capability) {
    private static final String PREFIX = "pangrova-blob://exact/";
    private static final int MAX_LOCATOR_CHARS = 512;

    public ExactManagedFileReference {
        Objects.requireNonNull(publicationId);
        Objects.requireNonNull(keyGeneration);
        Objects.requireNonNull(object);
        ManagedFileRevision.requireMimeType(mimeType);
        if (!Sha256Digests.isSha256Hex(capability)) throw invalid();
    }

    /** Encodes the logical selected publication, not its physical route or immutable provider version. */
    public String uri() {
        return PREFIX + object.tenantScope() + "/" + publicationId + "/" + keyGeneration + "/"
                + capability + "/" + object.checksum();
    }

    /** Decodes only the exact canonical opaque identity. Authorization and signature validation are separate. */
    public static ExactManagedFileReference parse(String uri, String mimeType, long sizeBytes, String checksum) {
        if (uri == null || uri.length() > MAX_LOCATOR_CHARS || !uri.startsWith(PREFIX)) throw invalid();
        String[] parts = uri.substring(PREFIX.length()).split("/", -1);
        if (parts.length != 5 || !Sha256Digests.equalSha256(parts[4], checksum)) throw invalid();
        try {
            var reference = new ExactManagedFileReference(UUID.fromString(parts[1]), UUID.fromString(parts[2]),
                    new BlobObjectId(parts[0], checksum, sizeBytes), mimeType, parts[3]);
            if (!reference.uri().equals(uri)) throw invalid();
            return reference;
        } catch (IllegalArgumentException malformed) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Managed FILE exact locator is not canonical");
    }

    @Override public String toString() {
        return "ExactManagedFileReference[size=" + object.size() + ", identity=REDACTED]";
    }
}
