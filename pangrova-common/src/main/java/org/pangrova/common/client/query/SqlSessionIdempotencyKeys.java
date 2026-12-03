package org.pangrova.common.client.query;

/** Shared wire validation for an explicit SQL session open or query idempotency key. */
public final class SqlSessionIdempotencyKeys {
    private static final int MAX_CHARS = 256;

    private SqlSessionIdempotencyKeys() {}

    /** Returns one explicit ASCII key, or rejects an absent or ambiguous value. */
    public static String requireValid(String key) {
        if (key == null || key.isEmpty() || key.length() > MAX_CHARS
                || !key.chars().allMatch(c -> c >= '!' && c <= '~' && c != ',')) {
            throw new IllegalArgumentException("SQL session requires one bounded Idempotency-Key");
        }
        return key;
    }
}
