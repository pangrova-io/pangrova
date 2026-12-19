package org.pangrova.common.client.dataset;

/** Logical coordinates of one bounded cell window; the source version is selected separately. */
public record DatasetBlobWindow(String column, long rowId, long offset, int length) {
    public static final int MAX_BYTES = 64 * 1024;

    public DatasetBlobWindow {
        if (column == null || column.isBlank() || column.length() > 256 || rowId < 0 || offset < 0
                || length < 0 || length > MAX_BYTES || offset > Long.MAX_VALUE - length) {
            throw new IllegalArgumentException("Invalid bounded Dataset Blob window");
        }
    }

    /** Whether these exact coordinates fit a non-NULL cell of the given size. */
    public boolean fits(long size) {
        return size >= 0 && offset <= size && length <= size - offset;
    }
}
