package org.pangrova.client.http.file;

import com.fasterxml.jackson.annotation.JsonValue;
import org.pangrova.filesystem.api.object.FileStat;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;

/** Observed current-object precondition, not a historical-read capability or retention promise. */
public record FileVersion(FileLocation location, String version, long size, String etag, String contentType) {
    public static final int MAX_JSON_BYTES = 64 * 1024;
    private static final int MAX_IDENTITY_BYTES = 4096;

    public FileVersion {
        Objects.requireNonNull(location, "FILE location");
        if (!validIdentity(version) || version.equals("null") || size < 0
                || (etag != null && !validIdentity(etag))
                || (contentType != null && !validIdentity(contentType))) {
            throw new IllegalArgumentException("FILE requires an observed current object version");
        }
    }

    /** The canonical observed identity used by both Java and Python FILE receipts and checkpoints. */
    @JsonValue
    Map<String, Object> receipt() {
        return FileReceiptJson.version(this);
    }

    /** Serialize one bounded observed identity, without any grant, endpoint or credential. */
    public String toJson() {
        return FileReceiptJson.encode(receipt(), MAX_JSON_BYTES);
    }

    /** Restore the exact canonical observed identity; this does not acquire a grant. */
    public static FileVersion fromJson(String json) {
        return FileReceiptJson.version(FileReceiptJson.decode(json, MAX_JSON_BYTES));
    }

    public static FileVersion fromStat(FileLocation location, FileStat stat) {
        Objects.requireNonNull(stat, "FILE metadata");
        if (!location.path().equals(stat.path())) throw new IllegalArgumentException("FILE metadata path differs");
        return new FileVersion(location, stat.providerVersion(), stat.size(), stat.etag(), stat.contentType());
    }

    private static boolean validIdentity(String value) {
        return value != null && !value.isBlank() && value.getBytes(StandardCharsets.UTF_8).length <= MAX_IDENTITY_BYTES
                && value.codePoints().noneMatch(point -> Character.isISOControl(point)
                        || (point >= Character.MIN_SURROGATE && point <= Character.MAX_SURROGATE));
    }

    public String strongEtag() {
        if (etag == null || etag.startsWith("W/\"")) return null;
        return etag.startsWith("\"") ? etag : "\"" + etag + "\"";
    }
}
