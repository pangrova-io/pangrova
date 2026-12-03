package org.pangrova.common.client.metadata;

import java.util.Objects;

/** One bounded immutable prefix and full referenced object accounting, never an admitted read. */
public record DatasetPage(DatasetRangeRequest request, long fullObjectBytes, int objectCount) {
    public static final long MAX_FULL_OBJECT_BYTES = 64L * 1024 * 1024;
    public static final int MAX_OBJECT_COUNT = 256;

    public DatasetPage {
        Objects.requireNonNull(request, "Dataset page range");
        if (fullObjectBytes <= 0 || fullObjectBytes > MAX_FULL_OBJECT_BYTES
                || objectCount <= 0 || objectCount > MAX_OBJECT_COUNT) {
            throw new IllegalArgumentException("Dataset page exceeds immutable storage metadata bounds");
        }
    }
}
