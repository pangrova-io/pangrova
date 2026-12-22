package org.pangrova.common.client.dataset;

import com.fasterxml.jackson.annotation.JsonInclude;

/** Qualified source-occurrence page supply; null plan digest means an explicit first preparation is required. */
public record DatasetPhysicalRead(String contractVersion,
        @JsonInclude(JsonInclude.Include.ALWAYS) String planSha256, int maxPageRows) {
    public static final String CONTRACT_VERSION = "source-occurrence-locator-v1";
    public static final int MAX_PAGE_ROWS = 4096;

    public DatasetPhysicalRead {
        if (!CONTRACT_VERSION.equals(contractVersion)
                || (planSha256 != null && !planSha256.matches("[0-9a-f]{64}"))
                || maxPageRows <= 0 || maxPageRows > MAX_PAGE_ROWS) {
            throw new IllegalArgumentException("Invalid qualified Dataset physical read contract");
        }
    }
}
