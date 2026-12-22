package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Experimental;

import java.nio.charset.StandardCharsets;

/** Actual top-level field ID of the format's verified stored manifest, not a declaration ordinal. */
@Experimental
public record NativeDatasetOriginalField(int fieldId, String name) {
    private static final int ASCII_DELETE = 127;

    public NativeDatasetOriginalField {
        if (fieldId < 0 || name == null || name.isBlank()
                || name.getBytes(StandardCharsets.UTF_8).length > 1024
                || name.chars().anyMatch(value -> value < 32 || value == ASCII_DELETE)) {
            throw new IllegalArgumentException("Invalid original dataset field identity");
        }
    }
}
