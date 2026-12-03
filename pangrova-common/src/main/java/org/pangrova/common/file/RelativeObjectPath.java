package org.pangrova.common.file;

import java.nio.charset.StandardCharsets;

/** Exact normalized logical object identity shared by Stage and FILE clients. */
public final class RelativeObjectPath {
    private static final int MAX_TEXT_BYTES = 4096;

    private RelativeObjectPath() {}

    /** Requires a nonempty exact relative key without normalization or encoding loss. */
    public static String require(String path) {
        if (!validIdentityText(path) || !path.equals(path.trim()) || path.startsWith("/")
                || path.indexOf('%') >= 0 || path.indexOf('\\') >= 0
                || path.indexOf('?') >= 0 || path.indexOf('#') >= 0) {
            throw invalid();
        }
        for (String segment : path.split("/", -1)) {
            if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
                throw invalid();
            }
        }
        return path;
    }

    /** Empty is the explicit root-listing prefix; otherwise use the same object identity. */
    public static String requirePrefix(String prefix) {
        return "".equals(prefix) ? prefix : require(prefix);
    }

    static boolean validIdentityText(String value) {
        return value != null && !value.isBlank() && value.length() <= MAX_TEXT_BYTES
                && value.getBytes(StandardCharsets.UTF_8).length <= MAX_TEXT_BYTES
                && value.codePoints().noneMatch(RelativeObjectPath::invalidCodePoint);
    }

    private static boolean invalidCodePoint(int codePoint) {
        return Character.isISOControl(codePoint)
                || (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE);
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("FILE requires a bounded normalized relative object path");
    }
}
