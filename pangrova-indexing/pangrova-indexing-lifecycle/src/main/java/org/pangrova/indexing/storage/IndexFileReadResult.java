package org.pangrova.indexing.storage;

import org.pangrova.indexing.enums.IndexFileReadStatus;

import java.util.Objects;

/**
 * Result of attempting to read an index file from storage.
 *
 * <p>Distinguishes three states so that callers can tell whether a {@code null}-ish
 * outcome is a normal "no index built yet" condition or a real "could not read"
 * failure. Conflating the two has caused circuit breakers to trip during normal
 * operation when newly-written data files have no indexes yet
 * (finding {@code F-INDEX-03}).</p>
 *
 * <ul>
 *   <li>{@link Status#PRESENT} — file existed and bytes were successfully read.</li>
 *   <li>{@link Status#MISSING} — file does not exist. Treat as "no index for this file";
 *       does <strong>not</strong> indicate a failure. Common during the window between
 *       a write commit and the asynchronous index build.</li>
 *   <li>{@link Status#ERROR} — file exists (or its existence cannot be determined) but
 *       reading it failed: I/O error, file exceeded the configured size cap, or
 *       similar. This <strong>is</strong> a failure and should be counted toward the
 *       per-index circuit breaker.</li>
 * </ul>
 */
public final class IndexFileReadResult {

    private static final IndexFileReadResult MISSING_INSTANCE =
            new IndexFileReadResult(IndexFileReadStatus.MISSING, null);
    private static final IndexFileReadResult ERROR_INSTANCE =
            new IndexFileReadResult(IndexFileReadStatus.ERROR, null);

    private final IndexFileReadStatus status;
    private final byte[] bytes;

    private IndexFileReadResult(IndexFileReadStatus status, byte[] bytes) {
        this.status = status;
        this.bytes = bytes;
    }

    /** Creates a {@link Status#PRESENT} result wrapping the read bytes. */
    public static IndexFileReadResult present(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        return fromOwnedBytes(bytes.clone());
    }

    /** Transfers a fresh, private storage buffer without a redundant defensive copy. */
    static IndexFileReadResult fromOwnedBytes(byte[] bytes) {
        return new IndexFileReadResult(IndexFileReadStatus.PRESENT, Objects.requireNonNull(bytes, "bytes"));
    }

    /** Returns the canonical {@link Status#MISSING} result. */
    public static IndexFileReadResult missing() {
        return MISSING_INSTANCE;
    }

    /** Returns the canonical {@link Status#ERROR} result. */
    public static IndexFileReadResult error() {
        return ERROR_INSTANCE;
    }

    public IndexFileReadStatus status() {
        return status;
    }

    /**
     * Returns the raw bytes read from storage.
     *
     * @throws IllegalStateException if {@link #status()} is not {@link Status#PRESENT}
     */
    public byte[] bytes() {
        if (status != IndexFileReadStatus.PRESENT) {
            throw new IllegalStateException("bytes() requires PRESENT status, got " + status);
        }
        return bytes.clone();
    }

    public boolean isPresent() {
        return status == IndexFileReadStatus.PRESENT;
    }

    public boolean isMissing() {
        return status == IndexFileReadStatus.MISSING;
    }

    public boolean isError() {
        return status == IndexFileReadStatus.ERROR;
    }
}
