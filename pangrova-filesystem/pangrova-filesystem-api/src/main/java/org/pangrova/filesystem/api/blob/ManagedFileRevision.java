package org.pangrova.filesystem.api.blob;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.file.ExactObjectRevision;

import java.util.Objects;
import java.util.UUID;
import java.util.regex.Pattern;

/** A selected immutable managed FILE revision; this value alone is not a read or retention grant. */
@Internal
public record ManagedFileRevision(UUID publicationId, BlobObjectId object, String mimeType,
                                  ExactObjectRevision revision) {
    private static final int MAX_MIME_CHARS = 255;
    private static final Pattern MIME = Pattern.compile(
            "[a-z0-9][a-z0-9!#$&^_.+-]*/[a-z0-9][a-z0-9!#$&^_.+-]*");

    public ManagedFileRevision {
        Objects.requireNonNull(publicationId);
        Objects.requireNonNull(object);
        Objects.requireNonNull(revision);
        requireMimeType(mimeType);
        if (revision.sizeBytes() != object.size()) {
            throw new IllegalArgumentException("Managed FILE revision differs from its immutable content size");
        }
    }

    static void requireMimeType(String mimeType) {
        if (mimeType == null || mimeType.length() > MAX_MIME_CHARS || !MIME.matcher(mimeType).matches()) {
            throw new IllegalArgumentException("Managed FILE requires a canonical MIME type");
        }
    }

    @Override public String toString() {
        return "ManagedFileRevision[size=" + object.size() + ", identity=REDACTED]";
    }
}
