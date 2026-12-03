package org.pangrova.client.http.file;

import org.pangrova.client.http.enums.FileSpaceKind;
import org.pangrova.common.net.UriComponents;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/** One named authorized Stage or Volume, not a provider location. */
public record FileSpace(FileSpaceKind kind, String catalog, String schema, String name) {
    private static final int MAX_NAME_BYTES = 4096;


    public FileSpace {
        Objects.requireNonNull(kind, "FILE space kind");
        requireName(catalog);
        requireName(schema);
        requireName(name);
    }

    public String filesPath() {
        return "/v1/" + kind.wireName() + "/" + UriComponents.encode(catalog) + "/"
                + UriComponents.encode(schema) + "/" + UriComponents.encode(name) + "/files";
    }

    private static void requireName(String value) {
        if (value == null || value.isBlank() || value.equals(".") || value.equals("..")
                || value.getBytes(StandardCharsets.UTF_8).length > MAX_NAME_BYTES
                || value.indexOf('/') >= 0 || value.indexOf('\\') >= 0
                || value.indexOf('?') >= 0 || value.indexOf('#') >= 0
                || value.codePoints().anyMatch(FileSpace::invalidCodePoint)) {
            throw new IllegalArgumentException("FILE requires an exact bounded space name");
        }
    }

    private static boolean invalidCodePoint(int codePoint) {
        return Character.isISOControl(codePoint)
                || (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE);
    }
}
