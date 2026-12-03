package org.pangrova.client.http.file;

import java.nio.charset.StandardCharsets;

/** Current public multipart session capacity and exact bounded receipt field rules. */
public final class MultipartLimits {
    public static final long MAX_PART_BYTES = 64L * 1024 * 1024;
    static final int MAX_PARTS = 10_000;
    public static final long MAX_TOTAL_BYTES = MAX_PART_BYTES * MAX_PARTS;
    static final int MAX_TOKEN_BYTES = 8192;
    static final int MAX_ETAG_BYTES = 1024;
    static final int MAX_CONTENT_TYPE_BYTES = 255;

    private MultipartLimits() {}

    public static void requirePlan(long total, String contentType) {
        if (total < 1 || total > MAX_TOTAL_BYTES || !boundedText(contentType, MAX_CONTENT_TYPE_BYTES)) {
            throw new IllegalArgumentException("Invalid multipart upload plan");
        }
    }

    /** Computes the bounded number of parts for an exact upload extent. */
    public static int partCount(long total, long partSize) {
        if (partSize < 1 || partSize > MAX_PART_BYTES || total < 1 || total > partSize * MAX_PARTS) {
            throw new IllegalArgumentException("Invalid multipart extent");
        }
        return Math.toIntExact(1 + (total - 1) / partSize);
    }

    static boolean boundedText(String value, int maxBytes) {
        return value != null && !value.isBlank() && value.getBytes(StandardCharsets.UTF_8).length <= maxBytes
                && value.codePoints().noneMatch(point -> Character.isISOControl(point)
                        || (point >= Character.MIN_SURROGATE && point <= Character.MAX_SURROGATE));
    }
}
