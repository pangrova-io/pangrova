package org.pangrova.common.client.metadata;

/** Exact logical Dataset version identifier, independent of its physical read strategy. */
public record DatasetVersionId(String catalog, String schema, String name, long version) {
    private static final int ASCII_DELETE = 127;
    private static final int ASCII_FIRST_PRINTABLE = 32;

    public DatasetVersionId {
        requireComponent(catalog);
        requireComponent(schema);
        requireComponent(name);
        if (version <= 0) {
            throw new IllegalArgumentException("Dataset version must be positive");
        }
    }

    private static void requireComponent(String value) {
        if (value == null || value.isBlank() || ".".equals(value) || "..".equals(value)
                || value.codePoints().anyMatch(DatasetVersionId::invalidComponentCodePoint)) {
            throw new IllegalArgumentException("Dataset identifier must be one nonempty path component");
        }
    }

    private static boolean invalidComponentCodePoint(int value) {
        return value < ASCII_FIRST_PRINTABLE || value == ASCII_DELETE || value == '/'
                || value == '\\' || value == '?' || value == '#'
                || (value >= Character.MIN_SURROGATE && value <= Character.MAX_SURROGATE);
    }
}
