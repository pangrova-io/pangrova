package org.pangrova.filesystem.oss.blob;

import java.io.IOException;

/** Official OSS multipart size ceiling with bounded normal parts; no whole-object heap buffer. */
record OssBlobPartPlan(long length, long partSize, int partCount) {
    private static final long NORMAL_PART_BYTES = 16L * 1024 * 1024;
    private static final long MAX_PART_BYTES = 5L * 1024 * 1024 * 1024;
    private static final int MAX_PARTS = 10_000;
    private static final long MAX_OBJECT_BYTES = MAX_PARTS * MAX_PART_BYTES;

    static OssBlobPartPlan forLength(long length) throws IOException {
        if (length < 0 || length > MAX_OBJECT_BYTES) {
            throw new IOException("OSS object exceeds the multipart size ceiling");
        }
        long partSize = Math.max(NORMAL_PART_BYTES, ceilingDivide(length, MAX_PARTS));
        int count = (int) Math.max(1, ceilingDivide(length, partSize));
        return new OssBlobPartPlan(length, partSize, count);
    }

    private static long ceilingDivide(long value, long divisor) {
        return value == 0 ? 0 : (value - 1) / divisor + 1;
    }

    long partLength(int index) {
        if (index < 0 || index >= partCount) throw new IndexOutOfBoundsException(index);
        return Math.min(partSize, length - index * partSize);
    }

    boolean multipart() { return partCount > 1; }
}
