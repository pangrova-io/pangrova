package org.pangrova.common.client.metadata;

import java.util.Objects;

/** Case-sensitive JDBC metadata name matching: percent, underscore and backslash escape. */
public final class MetadataNamePattern {
    private static final int MANY = -1;
    private static final int ONE = -2;
    private final int[] tokens;

    private MetadataNamePattern(int[] tokens) {
        this.tokens = tokens;
    }

    /** Compiles once for a streaming metadata scan. A null pattern selects all names. */
    public static MetadataNamePattern compile(String pattern) {
        if (pattern == null) return new MetadataNamePattern(new int[]{MANY});
        int[] points = pattern.codePoints().toArray();
        int[] tokens = new int[points.length];
        boolean escaped = false;
        int count = 0;
        for (int point : points) {
            if (escaped) {
                tokens[count++] = point;
                escaped = false;
            } else if (point == '\\') {
                escaped = true;
            } else if (point == '%') {
                if (count == 0 || tokens[count - 1] != MANY) tokens[count++] = MANY;
            } else if (point == '_') {
                tokens[count++] = ONE;
            } else {
                tokens[count++] = point;
            }
        }
        if (escaped) tokens[count++] = '\\';
        return new MetadataNamePattern(java.util.Arrays.copyOf(tokens, count));
    }

    /** Matches Unicode code points without constructing a regex or materializing result sets. */
    public boolean matches(String value) {
        int[] text = Objects.requireNonNull(value, "Metadata name").codePoints().toArray();
        int pattern = 0;
        int cursor = 0;
        int star = -1;
        int consumedByStar = 0;
        while (cursor < text.length) {
            if (pattern < tokens.length && (tokens[pattern] == ONE || tokens[pattern] == text[cursor])) {
                pattern++;
                cursor++;
            } else if (pattern < tokens.length && tokens[pattern] == MANY) {
                star = pattern++;
                consumedByStar = cursor;
            } else if (star >= 0) {
                pattern = star + 1;
                cursor = ++consumedByStar;
            } else {
                return false;
            }
        }
        while (pattern < tokens.length && tokens[pattern] == MANY) pattern++;
        return pattern == tokens.length;
    }
}
