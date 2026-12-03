package org.pangrova.table.api.enums;

import java.util.Locale;
import java.util.Optional;

/** Kinds of governance policy assignments supported by a controlled table. */
public enum TablePolicyAssignmentType {
    COLUMN_TAG,
    COLUMN_MASK,
    ROW_FILTER,
    QUALITY_RULE,
    LINEAGE;

    /** Parses a case-insensitive assignment type token; unknown tokens return empty. */
    public static Optional<TablePolicyAssignmentType> parse(String token) {
        if (token == null || token.isBlank()) {
            return Optional.empty();
        }
        try {
            return Optional.of(valueOf(token.trim().toUpperCase(Locale.ROOT)));
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }
}
