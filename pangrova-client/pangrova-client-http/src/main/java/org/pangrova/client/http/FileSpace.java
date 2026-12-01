package org.pangrova.client.http;

import org.pangrova.common.net.UriComponents;

import java.nio.charset.StandardCharsets;
import java.util.Objects;

/** One named authorized Stage or Volume, not a provider location. */
public record FileSpace(Kind kind, String catalog, String schema, String name) {
    private static final int MAX_NAME_BYTES = 4096;

    public enum Kind {
        STAGE("stages"), VOLUME("volumes");

        private final String route;

        Kind(String route) {
            this.route = route;
        }

        String wireName() {
            return route;
        }

        static Kind fromWire(String name) {
            for (Kind kind : values()) {
                if (kind.wireName().equals(name)) return kind;
            }
            throw new IllegalArgumentException("Unknown FILE space kind");
        }
    }

    public FileSpace {
        Objects.requireNonNull(kind, "FILE space kind");
        requireName(catalog);
        requireName(schema);
        requireName(name);
    }

    String accessPath() {
        return "/v1/" + kind.wireName() + "/" + UriComponents.encode(catalog) + "/"
                + UriComponents.encode(schema) + "/" + UriComponents.encode(name) + "/files/access";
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
