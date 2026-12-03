package org.pangrova.filesystem.api.profile;

import java.net.URI;
import java.net.URISyntaxException;

/** Credential-free structural URI contract shared by declared storage locations and profile authority. */
public final class StorageLocationUri {
    private StorageLocationUri() {}

    /** Parses only an absolute hierarchical storage location, without retaining an invalid input in diagnostics. */
    public static URI parse(String value) {
        if (value == null || value.isBlank()) throw invalid();
        try {
            URI uri = new URI(value);
            if (!uri.isAbsolute() || uri.isOpaque() || uri.getRawUserInfo() != null || uri.getPort() != -1
                    || uri.getRawQuery() != null || uri.getRawFragment() != null) {
                throw invalid();
            }
            return uri;
        } catch (URISyntaxException | IllegalArgumentException malformed) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid storage location URI structure");
    }
}
