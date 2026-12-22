package org.pangrova.worker.enums;

/**
 * Semantic DML operation for native write operations.
 *
 * <p>This enum models the DML operation intent as seen by the native
 * execution engine; the storage-layer append/upsert/overwrite choice is
 * encoded by the connector write task that owns the target table.</p>
 */
public enum DmlOperation {
    /** Insert new rows into the target table. */
    INSERT,
    /** Overwrite existing rows (used by UPDATE and full-table MERGE). */
    OVERWRITE,
    /** Delete rows matching a predicate. */
    DELETE,
    /** Ordinary SQL mutations with a separate action channel. */
    MERGE;

    /** Decodes the operation selected by the native write executor. */
    public static DmlOperation fromNativeCode(int code) {
        return switch (code) {
            case 0 -> INSERT;
            case 1 -> OVERWRITE;
            case 2 -> DELETE;
            case 3 -> MERGE;
            default -> throw new IllegalArgumentException("Unknown native DML operation: " + code);
        };
    }
}
