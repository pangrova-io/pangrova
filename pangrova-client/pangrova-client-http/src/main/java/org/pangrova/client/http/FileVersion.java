package org.pangrova.client.http;

import org.pangrova.filesystem.api.object.FileStat;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/** Observed current-object precondition, not a historical-read capability or retention promise. */
public record FileVersion(FileLocation location, String version, long size, String etag, String contentType) {
    private static final int MAX_IDENTITY_BYTES = 4096;

    public FileVersion {
        Objects.requireNonNull(location, "FILE location");
        if (!validIdentity(version) || version.equals("null") || size < 0
                || (etag != null && !validIdentity(etag))
                || (contentType != null && !validIdentity(contentType))) {
            throw new IllegalArgumentException("FILE requires an observed current object version");
        }
    }

    static FileVersion fromStat(FileLocation location, FileStat stat) {
        Objects.requireNonNull(stat, "FILE metadata");
        if (!location.path().equals(stat.path())) throw new IllegalArgumentException("FILE metadata path differs");
        return new FileVersion(location, stat.providerVersion(), stat.size(), stat.etag(), stat.contentType());
    }

    private static boolean validIdentity(String value) {
        return value != null && !value.isBlank() && value.getBytes(StandardCharsets.UTF_8).length <= MAX_IDENTITY_BYTES
                && value.codePoints().noneMatch(point -> Character.isISOControl(point)
                        || (point >= Character.MIN_SURROGATE && point <= Character.MAX_SURROGATE));
    }

    String strongEtag() {
        if (etag == null || etag.startsWith("W/\"")) return null;
        return etag.startsWith("\"") ? etag : "\"" + etag + "\"";
    }
}
